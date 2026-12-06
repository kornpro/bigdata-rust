use crate::streaming::{Format, Record, RecordWriter, invalid};
use serde::Serialize;
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};

pub const MAX_SHARDS: usize = 256;

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "strategy", rename_all = "lowercase")]
pub enum Strategy {
    Hash { shards: NonZeroUsize },
    Range { boundaries: Vec<u64> },
}

impl Strategy {
    fn bucket_count(&self) -> io::Result<usize> {
        match self {
            Self::Hash { shards } if shards.get() <= MAX_SHARDS => Ok(shards.get()),
            Self::Range { boundaries }
                if !boundaries.is_empty()
                    && boundaries.len() < MAX_SHARDS
                    && boundaries[0] > 0
                    && boundaries.windows(2).all(|pair| pair[0] < pair[1]) =>
            {
                Ok(boundaries.len() + 1)
            }
            _ => Err(invalid(
                "use 1–256 hash shards or 1–255 strictly increasing positive ID boundaries",
            )),
        }
    }

    fn index(&self, record: &Record) -> usize {
        match self {
            Self::Hash { shards } => (fnv1a(record.key.as_bytes()) % shards.get() as u64) as usize,
            Self::Range { boundaries } => boundaries.partition_point(|&bound| bound <= record.id),
        }
    }
}

fn fnv1a(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf29ce484222325, |hash, &byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x100000001b3)
    })
}

struct Shard {
    writer: Option<RecordWriter<File>>,
    rows: u64,
    amount_minor_sum: u128,
}

#[derive(Serialize)]
pub struct ShardReport {
    pub bucket: usize,
    pub file: Option<String>,
    pub rows: u64,
    pub amount_minor_sum: String,
}

pub struct PartitionWriter {
    directory: PathBuf,
    format: Format,
    strategy: Strategy,
    shards: Vec<Shard>,
}

impl PartitionWriter {
    pub fn new(directory: &Path, format: Format, strategy: Strategy) -> io::Result<Self> {
        let slots = strategy.bucket_count()?;
        fs::create_dir(directory)?;
        Ok(Self {
            directory: directory.to_owned(),
            format,
            strategy,
            shards: (0..slots)
                .map(|_| Shard {
                    writer: None,
                    rows: 0,
                    amount_minor_sum: 0,
                })
                .collect(),
        })
    }

    pub fn write(&mut self, record: &Record) -> io::Result<()> {
        let bucket = self.strategy.index(record);
        let shard = &mut self.shards[bucket];
        if shard.writer.is_none() {
            let part = self.directory.join(part_name(bucket, self.format));
            shard.writer = Some(RecordWriter::new(File::create_new(part)?, self.format)?);
        }
        shard
            .writer
            .as_mut()
            .expect("shard writer was just initialized")
            .write(record)?;
        shard.rows += 1;
        shard.amount_minor_sum += u128::from(record.amount_minor);
        Ok(())
    }

    pub fn finish(mut self) -> io::Result<Vec<ShardReport>> {
        let mut reports = Vec::with_capacity(self.shards.len());
        for (bucket, shard) in self.shards.iter_mut().enumerate() {
            let file = match shard.writer.take() {
                Some(mut writer) => {
                    writer.flush()?;
                    Some(part_name(bucket, self.format))
                }
                None => None,
            };
            reports.push(ShardReport {
                bucket,
                file,
                rows: shard.rows,
                amount_minor_sum: shard.amount_minor_sum.to_string(),
            });
        }
        Ok(reports)
    }
}

fn part_name(bucket: usize, format: Format) -> String {
    format!("part-{bucket:03}.{}", format.extension())
}

pub fn write_manifest(path: &Path, report: &impl Serialize) -> io::Result<()> {
    let mut output = BufWriter::new(File::create_new(path)?);
    serde_json::to_writer_pretty(&mut output, report)?;
    output.write_all(b"\n")?;
    output.flush()
}
