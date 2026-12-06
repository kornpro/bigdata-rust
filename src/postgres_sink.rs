//! Synchronous PostgreSQL COPY with one bounded transaction per input batch.
use crate::error_sink::{ErrorSink, Rejection};
use crate::parallel::Pipeline;
use crate::streaming::{Format, HEADER, InputRecord, Record, invalid};
use clap::ValueEnum;
use postgres::{Client, Config, Transaction};
use postgres_native_tls::MakeTlsConnector;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::io::{self, Read, Write};
use std::thread;
use std::time::Duration;

const COPY: &str =
    "COPY pg_temp.event_stage (ordinal, id, event_key, amount_minor, partition_id) FROM STDIN";
const MERGE: &str = "
    INSERT INTO events (id, event_key, amount_minor, partition_id)
    SELECT DISTINCT ON (id) id, event_key, amount_minor, partition_id
    FROM pg_temp.event_stage ORDER BY id, ordinal
    ON CONFLICT (id) DO NOTHING";

#[derive(Clone, Copy, ValueEnum)]
pub enum InputSchema {
    Rust,
    Java,
}

#[derive(Clone, Copy)]
pub struct LoadOptions {
    pub schema: InputSchema,
    pub partitions: i32,
    pub lock_timeout_ms: u32,
    pub retry_attempts: u8,
}

#[derive(Default, Serialize)]
pub struct LoadCounts {
    pub total: u64,
    pub succeeded: u64,
    pub duplicates: u64,
    pub rejected: u64,
    pub retries: u64,
    pub chunks: u64,
}

struct Event {
    id: String,
    key: String,
    amount: i64,
}

pub fn load<R: Read + Send, W: Write>(
    pipeline: &Pipeline,
    source: R,
    format: Format,
    errors: &mut ErrorSink<W>,
    dsn: &str,
    options: LoadOptions,
) -> io::Result<LoadCounts> {
    let mut store = EventStore::connect(dsn, options)?;
    let mut counts = LoadCounts::default();
    let header = match options.schema {
        InputSchema::Rust => HEADER,
        InputSchema::Java => ["id", "key", "amount"],
    };
    pipeline.batches(
        source,
        format,
        header,
        |input| decode(input, options.schema),
        |batch| {
            let mut events = Vec::with_capacity(batch.len());
            let mut rejected = Vec::new();
            for row in batch {
                match row {
                    Ok(event) => events.push(event),
                    Err(error) => rejected.push(error),
                }
            }
            let inserted = store
                .insert(&events, &mut counts.retries)
                .map_err(|failure| {
                    io::Error::other(format!(
                        "chunk {} failed after {} committed inserts: {failure}",
                        counts.chunks + 1,
                        counts.succeeded
                    ))
                })?;
            for row in &rejected {
                errors.write(row)?;
            }
            errors.flush()?;
            counts.total += (events.len() + rejected.len()) as u64;
            counts.succeeded += inserted;
            counts.duplicates += events.len() as u64 - inserted;
            counts.rejected += rejected.len() as u64;
            counts.chunks += 1;
            Ok(())
        },
    )?;
    Ok(counts)
}

fn decode(input: InputRecord, schema: InputSchema) -> Result<Event, Rejection> {
    match schema {
        InputSchema::Rust => input.decode_native(
            |Record {
                 id,
                 key,
                 amount_minor,
             }| {
                Ok(Event {
                    id: id.to_string(),
                    key,
                    amount: i64::try_from(amount_minor).map_err(|_| "INVALID_AMOUNT")?,
                })
            },
        ),
        InputSchema::Java => input.decode_with(
            |bytes| {
                let row: JavaRow<'_> = serde_json::from_slice(bytes).map_err(|_| "INVALID_JSON")?;
                let raw = row.amount.get();
                let amount = if raw.starts_with('"') {
                    decimal_minor(
                        &serde_json::from_str::<String>(raw).map_err(|_| "INVALID_AMOUNT")?,
                    )?
                } else {
                    decimal_minor(raw)?
                };
                Ok(Event {
                    id: token(&row.id, "INVALID_ID")?,
                    key: token(&row.key, "INVALID_KEY")?,
                    amount,
                })
            },
            |[id, key, amount]| {
                Ok(Event {
                    id: token(id, "INVALID_ID")?,
                    key: token(key, "INVALID_KEY")?,
                    amount: decimal_minor(amount)?,
                })
            },
            |mut row| {
                row.key.make_ascii_lowercase();
                Ok(row)
            },
        ),
    }
}

#[derive(Deserialize)]
struct JavaRow<'a> {
    #[serde(borrow)]
    id: std::borrow::Cow<'a, str>,
    #[serde(borrow)]
    key: std::borrow::Cow<'a, str>,
    #[serde(borrow)]
    amount: &'a RawValue,
}

fn token(value: &str, reason: &'static str) -> Result<String, &'static str> {
    let value = value.trim();
    if value.is_empty()
        || value.len() > 100
        || !value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"._:-".contains(&c))
    {
        return Err(reason);
    }
    Ok(value.to_owned())
}

fn decimal_minor(value: &str) -> Result<i64, &'static str> {
    let (whole, fraction) = match value.trim().split_once('.') {
        Some((whole, fraction)) if !fraction.is_empty() && fraction.len() <= 2 => (whole, fraction),
        Some(_) => return Err("INVALID_AMOUNT"),
        None => (value.trim(), ""),
    };
    if whole.is_empty()
        || whole.len() > 16
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|c| c.is_ascii_digit())
    {
        return Err("INVALID_AMOUNT");
    }
    let whole: i64 = whole.parse().map_err(|_| "INVALID_AMOUNT")?;
    let cents = fraction
        .bytes()
        .fold(0, |value, digit| value * 10 + i64::from(digit - b'0'));
    Ok(whole * 100
        + if fraction.len() == 1 {
            cents * 10
        } else {
            cents
        })
}

struct EventStore {
    client: Client,
    options: LoadOptions,
}

impl EventStore {
    fn connect(dsn: &str, options: LoadOptions) -> io::Result<Self> {
        if !(1..=65_536).contains(&options.partitions)
            || !(1..=10).contains(&options.retry_attempts)
            || !(1..=300_000).contains(&options.lock_timeout_ms)
        {
            return Err(invalid(
                "partitions 1–65536, retry attempts 1–10, lock timeout 1–300000 ms",
            ));
        }
        let mut config: Config = dsn.parse().map_err(|_| invalid("invalid BIGDATA_PG_DSN"))?;
        let tls = native_tls::TlsConnector::new().map_err(io::Error::other)?;
        let mut client = config
            .connect_timeout(Duration::from_secs(10))
            .connect(MakeTlsConnector::new(tls))
            .map_err(io::Error::other)?;
        let lock_timeout = format!("{}ms", options.lock_timeout_ms);
        client
            .query_one(
                "SELECT set_config('lock_timeout', $1, false)",
                &[&lock_timeout],
            )
            .map_err(io::Error::other)?;
        let mut setup = client.transaction().map_err(io::Error::other)?;
        setup
            .execute(
                "INSERT INTO event_load_settings VALUES (1, $1) ON CONFLICT (id) DO NOTHING",
                &[&options.partitions],
            )
            .map_err(io::Error::other)?;
        let stored: i32 = setup
            .query_one(
                "SELECT partition_count FROM event_load_settings WHERE id = 1",
                &[],
            )
            .map_err(io::Error::other)?
            .get(0);
        if stored != options.partitions {
            return Err(invalid(
                "existing database uses a different partition count",
            ));
        }
        setup
            .batch_execute(
                "CREATE TEMP TABLE event_stage (
            ordinal integer NOT NULL, id text NOT NULL, event_key text NOT NULL,
            amount_minor bigint NOT NULL, partition_id integer NOT NULL
        ) ON COMMIT DELETE ROWS",
            )
            .map_err(io::Error::other)?;
        setup.commit().map_err(io::Error::other)?;
        Ok(Self { client, options })
    }

    fn insert(&mut self, events: &[Event], retries: &mut u64) -> io::Result<u64> {
        if events.is_empty() {
            return Ok(0);
        }
        let mut payload = Vec::new();
        for (ordinal, event) in events.iter().enumerate() {
            // Validated IDs are ASCII tokens. Native keys allow a literal backslash.
            let key = if event.key.contains('\\') {
                std::borrow::Cow::Owned(event.key.replace('\\', "\\\\"))
            } else {
                std::borrow::Cow::Borrowed(event.key.as_str())
            };
            writeln!(
                payload,
                "{ordinal}\t{}\t{key}\t{}\t{}",
                event.id,
                event.amount,
                partition(&event.key, self.options.partitions)
            )?;
        }
        for attempt in 1..=self.options.retry_attempts {
            let mut tx = self.client.transaction().map_err(io::Error::other)?;
            match stage_and_merge(&mut tx, &payload) {
                Ok(inserted) => {
                    // A lost commit response can be ambiguous. Leave recovery to an idempotent replay.
                    tx.commit().map_err(io::Error::other)?;
                    return Ok(inserted);
                }
                Err(failure) => {
                    let retry = attempt < self.options.retry_attempts
                        && failure
                            .get_ref()
                            .and_then(|cause| cause.downcast_ref::<postgres::Error>())
                            .and_then(postgres::Error::code)
                            .is_some_and(|state| {
                                matches!(state.code(), "55P03" | "40P01" | "40001")
                            });
                    tx.rollback().map_err(|rollback| {
                        io::Error::other(format!("{failure}; rollback failed: {rollback}"))
                    })?;
                    if !retry {
                        return Err(failure);
                    }
                    *retries += 1;
                    thread::sleep(Duration::from_millis((25_u64 << (attempt - 1)).min(1000)));
                }
            }
        }
        unreachable!("positive retry count always returns on the final attempt")
    }
}

fn stage_and_merge(tx: &mut Transaction<'_>, payload: &[u8]) -> io::Result<u64> {
    let mut copy = tx.copy_in(COPY).map_err(io::Error::other)?;
    copy.write_all(payload)?;
    copy.finish().map_err(io::Error::other)?;
    tx.execute(MERGE, &[]).map_err(io::Error::other)
}

// Same signed, UTF-16 based hash and nonnegative modulus as Java's partitioner.
fn partition(key: &str, partitions: i32) -> i32 {
    key.encode_utf16()
        .fold(0_i32, |hash, unit| {
            hash.wrapping_mul(31).wrapping_add(i32::from(unit))
        })
        .rem_euclid(partitions)
}
