use postgres::{Client, NoTls};
use serde_json::Value;
use std::fs;
use std::path::Path;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static NEXT_SCHEMA: AtomicUsize = AtomicUsize::new(0);

struct Database {
    admin: Client,
    schema: String,
}

impl Database {
    fn new() -> Self {
        let dsn = std::env::var("BIGDATA_TEST_PG_DSN").expect("set BIGDATA_TEST_PG_DSN");
        let mut admin = Client::connect(&dsn, NoTls).unwrap();
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let sequence = NEXT_SCHEMA.fetch_add(1, Ordering::Relaxed);
        let schema = format!("test_copy_{}_{nonce}_{sequence}", std::process::id());
        admin
            .batch_execute(&format!(
                "CREATE SCHEMA {schema}; SET search_path TO {schema}; {}",
                include_str!("../db/schema.sql")
            ))
            .unwrap();
        Self { admin, schema }
    }

    fn run(&self, input: &Path, errors: &Path, format: &str, schema: &str) -> Output {
        // The test DSN is a libpq keyword string pointing at a disposable database.
        let base = std::env::var("BIGDATA_TEST_PG_DSN").unwrap();
        let dsn = format!("{base} options='-c search_path={}'", self.schema);
        Command::new(env!("CARGO_BIN_EXE_bigdata-rust"))
            .env("BIGDATA_PG_DSN", dsn)
            .args([
                "load-postgres",
                "--format",
                format,
                "--input-schema",
                schema,
                "--batch-size",
                "2",
                "--threads",
                "2",
                "--retry-attempts",
            ])
            .args(["1", "--input"])
            .arg(input)
            .arg("--errors")
            .arg(errors)
            .output()
            .unwrap()
    }

    fn rows(&mut self) -> Vec<(String, String, i64)> {
        self.admin
            .query(
                "SELECT id, event_key, amount_minor FROM events ORDER BY id",
                &[],
            )
            .unwrap()
            .into_iter()
            .map(|row| (row.get(0), row.get(1), row.get(2)))
            .collect()
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        self.admin
            .batch_execute(&format!("DROP SCHEMA {} CASCADE", self.schema))
            .unwrap();
    }
}

#[test]
#[ignore = "requires disposable PostgreSQL via BIGDATA_TEST_PG_DSN"]
fn actual_copy_keeps_first_id_within_and_between_chunks_and_on_replay() {
    let mut db = Database::new();
    let work = tempfile::tempdir().unwrap();
    let input = work.path().join("file.ndjson");
    fs::write(
        &input,
        concat!(
            "{\"id\":\"event-1\",\"key\":\"Team\",\"amount\":\"1.23\"}\n",
            "{\"id\":\"event-1\",\"key\":\"other\",\"amount\":99}\n",
            "{\"id\":\"event-2\",\"key\":\"Team\",\"amount\":9999999999999999.99}\n",
            "{\"id\":\"invalid\",\"key\":\"Team\",\"amount\":1.234}\n",
            "{\"id\":\"event-1\",\"key\":\"other\",\"amount\":\"98\"}\n",
        ),
    )
    .unwrap();
    let errors = work.path().join("errors");
    let first = db.run(&input, &errors, "ndjson", "java");
    assert_eq!(
        first.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    let counts: Value = serde_json::from_slice(&first.stdout).unwrap();
    assert_eq!(counts["counts"]["succeeded"], 2);
    assert_eq!(counts["counts"]["duplicates"], 2);
    assert_eq!(counts["counts"]["rejected"], 1);
    let rejection: Value = serde_json::from_slice(&fs::read(errors).unwrap()).unwrap();
    assert_eq!(rejection["line"], 4);
    assert_eq!(rejection["reason"], "INVALID_AMOUNT");
    assert_eq!(
        db.rows(),
        [
            ("event-1".into(), "team".into(), 123),
            ("event-2".into(), "team".into(), 999_999_999_999_999_999),
        ]
    );
    let next = db.run(&input, &work.path().join("replay"), "ndjson", "java");
    assert_eq!(next.status.code(), Some(2));
    let counts: Value = serde_json::from_slice(&next.stdout).unwrap();
    assert_eq!(counts["counts"]["succeeded"], 0);
    assert_eq!(counts["counts"]["duplicates"], 4);
    assert_eq!(db.rows().len(), 2);
}

#[test]
#[ignore = "requires disposable PostgreSQL via BIGDATA_TEST_PG_DSN"]
fn permanent_database_failure_rolls_back_later_chunk_and_full_replay_recovers() {
    let mut db = Database::new();
    let work = tempfile::tempdir().unwrap();
    let input = work.path().join("file.csv");
    fs::write(
        &input,
        "id,key,amount_minor\n1,A,11\n2,B,22\n3,\\N,33\n4,\"Team,North\",44\n",
    )
    .unwrap();
    db.admin
        .batch_execute("ALTER TABLE events ADD CONSTRAINT force_failure CHECK (id <> '4')")
        .unwrap();
    let failed = db.run(&input, &work.path().join("failed"), "csv", "rust");
    assert_eq!(failed.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&failed.stderr)
            .contains("chunk 2 failed after 2 committed inserts")
    );
    assert_eq!(
        db.rows(),
        [("1".into(), "a".into(), 11), ("2".into(), "b".into(), 22)]
    );
    db.admin
        .batch_execute("ALTER TABLE events DROP CONSTRAINT force_failure")
        .unwrap();
    let next = db.run(&input, &work.path().join("retry"), "csv", "rust");
    assert!(
        next.status.success(),
        "{}",
        String::from_utf8_lossy(&next.stderr)
    );
    let counts: Value = serde_json::from_slice(&next.stdout).unwrap();
    assert_eq!(counts["counts"]["succeeded"], 2);
    assert_eq!(counts["counts"]["duplicates"], 2);
    assert_eq!(
        db.rows()[2..],
        [
            ("3".into(), "\\n".into(), 33),
            ("4".into(), "team,north".into(), 44)
        ]
    );
}
