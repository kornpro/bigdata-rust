use crate::error_sink::{PREVIEW_BYTES, Rejection};
use crate::streaming::{Filter, Format, HEADER, Input, InputRecord, Record, invalid};
use rayon::prelude::*;
use serde::Serialize;
use std::io::{self, Read};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::thread;

#[derive(Clone, Copy, Debug)]
pub struct Options {
    pub threads: usize,
    pub batch_size: usize,
    pub queue_capacity: usize,
    pub max_record_bytes: usize,
}

impl Options {
    pub fn validate(self) -> io::Result<()> {
        if !(1..=256).contains(&self.threads)
            || !(1..=16_384).contains(&self.batch_size)
            || self.queue_capacity > 32
            || !(128..=1_048_576).contains(&self.max_record_bytes)
        {
            return Err(invalid(
                "threads 1–256, batch 1–16384, queue 0–32, max record 128–1048576",
            ));
        }
        let estimated_payload = self.batch_size as u64
            * (self.queue_capacity + 2) as u64
            * (self.max_record_bytes + PREVIEW_BYTES) as u64;
        if estimated_payload > 128 * 1024 * 1024 {
            return Err(invalid(
                "batch × (queue + 2) × (max record bytes + 1024) must be at most 128 MiB",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Default, Serialize)]
pub struct Counts {
    pub read: u64,
    pub written: u64,
    pub filtered: u64,
    pub rejected: u64,
}

/// One producer sends bounded batches. The caller serializes output in input order.
pub struct Pipeline {
    pool: rayon::ThreadPool,
    options: Options,
}

impl Pipeline {
    pub fn new(options: Options) -> io::Result<Self> {
        options.validate()?;
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(options.threads)
            .build()
            .map_err(io::Error::other)?;
        Ok(Self { pool, options })
    }

    pub fn run<R: Read + Send>(
        &self,
        source: R,
        format: Format,
        filter: &Filter,
        mut write: impl FnMut(&Record) -> io::Result<()>,
        mut reject: impl FnMut(&Rejection) -> io::Result<()>,
    ) -> io::Result<Counts> {
        let mut counts = Counts::default();
        self.batches(source, format, HEADER, InputRecord::decode, |outcomes| {
            counts.read += outcomes.len() as u64;
            for outcome in outcomes {
                match outcome {
                    Ok(record) if filter.matches(&record) => {
                        write(&record)?;
                        counts.written += 1;
                    }
                    Ok(_) => counts.filtered += 1,
                    Err(row) => {
                        reject(&row)?;
                        counts.rejected += 1;
                    }
                }
            }
            Ok(())
        })?;
        Ok(counts)
    }

    pub(crate) fn batches<R: Read + Send, T: Send>(
        &self,
        source: R,
        format: Format,
        header: [&str; 3],
        decode: impl Fn(InputRecord) -> T + Sync,
        mut write_batch: impl FnMut(Vec<T>) -> io::Result<()>,
    ) -> io::Result<()> {
        let input = Input::new(source, format, self.options.max_record_bytes, header)?;
        thread::scope(|scope| {
            let (send, receive): (SyncSender<_>, Receiver<_>) =
                sync_channel(self.options.queue_capacity);
            let reader = thread::Builder::new()
                .name("record-reader".into())
                .spawn_scoped(scope, move || produce(input, self.options.batch_size, send))?;
            let result = receive.into_iter().try_for_each(|batch| {
                let outcomes = self.pool.install(|| {
                    batch
                        .into_par_iter()
                        .with_min_len(64)
                        .map(&decode)
                        .collect()
                });
                write_batch(outcomes)
            });
            let read = reader
                .join()
                .map_err(|_| io::Error::other("record reader panicked"))?;
            result?;
            read
        })
    }
}

fn produce<R: Read>(
    mut input: Input<R>,
    batch_size: usize,
    send: SyncSender<Vec<InputRecord>>,
) -> io::Result<()> {
    loop {
        let mut batch = Vec::with_capacity(batch_size);
        for _ in 0..batch_size {
            match input.next()? {
                Some(record) => batch.push(record),
                None => break,
            }
        }
        if batch.is_empty() || send.send(batch).is_err() {
            return Ok(());
        }
    }
}
