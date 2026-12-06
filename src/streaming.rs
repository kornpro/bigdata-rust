use crate::error_sink::{PREVIEW_BYTES, Rejection};
use clap::ValueEnum;
use csv_core::{ReadRecordResult, Reader as CsvParser, ReaderBuilder, Terminator};
use memchr::{memchr, memchr_iter};
use serde::{Deserialize, Serialize};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};

const BUFFER_SIZE: usize = 64 * 1024;
pub(crate) const HEADER: [&str; 3] = ["id", "key", "amount_minor"];

#[derive(Clone, Copy, Debug, Serialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum Format {
    Csv,
    #[value(alias = "jsonl")]
    Ndjson,
}

impl Format {
    pub fn extension(self) -> &'static str {
        match self {
            Self::Csv => "csv",
            Self::Ndjson => "ndjson",
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct Record {
    pub id: u64,
    pub key: String,
    pub amount_minor: u64,
}

#[derive(Clone, Debug, Default)]
pub struct Filter {
    pub min_amount: u64,
    pub key_prefix: Option<String>,
}

impl Filter {
    pub fn matches(&self, record: &Record) -> bool {
        record.amount_minor >= self.min_amount
            && self
                .key_prefix
                .as_ref()
                .is_none_or(|prefix| record.key.starts_with(prefix))
    }
}

pub(crate) struct InputRecord {
    line: u64,
    preview: Vec<u8>,
    raw_len: usize,
    data: Payload,
}

enum Payload {
    Json,
    Csv { fields: Vec<u8>, ends: [usize; 3] },
    Rejected(&'static str),
}

impl InputRecord {
    pub(crate) fn decode(self) -> Result<Record, Rejection> {
        self.decode_native(Ok)
    }

    pub(crate) fn decode_native<T>(
        self,
        convert: impl FnOnce(Record) -> Result<T, &'static str>,
    ) -> Result<T, Rejection> {
        self.decode_with(
            |bytes| serde_json::from_slice(bytes).map_err(|_| "INVALID_JSON"),
            csv_record,
            |record| validate(record).and_then(convert),
        )
    }

    pub(crate) fn decode_with<T, U>(
        self,
        json: impl FnOnce(&[u8]) -> Result<T, &'static str>,
        csv: impl FnOnce([&str; 3]) -> Result<T, &'static str>,
        convert: impl FnOnce(T) -> Result<U, &'static str>,
    ) -> Result<U, Rejection> {
        let decoded = match &self.data {
            Payload::Json => json(&self.preview),
            Payload::Csv { fields, ends } => csv_fields(fields, ends).and_then(csv),
            Payload::Rejected(reason) => Err(*reason),
        };
        decoded.and_then(convert).map_err(|reason| {
            let bytes = &self.preview[..self.preview.len().min(PREVIEW_BYTES)];
            Rejection {
                line: self.line,
                reason,
                raw: String::from_utf8_lossy(bytes).into_owned(),
                truncated: self.raw_len > bytes.len(),
            }
        })
    }
}

fn csv_fields<'a>(fields: &'a [u8], ends: &[usize; 3]) -> Result<[&'a str; 3], &'static str> {
    let [id, key, amount] = [
        &fields[..ends[0]],
        &fields[ends[0]..ends[1]],
        &fields[ends[1]..ends[2]],
    ]
    .map(|value| str::from_utf8(value).map_err(|_| "INVALID_UTF8"));
    Ok([id?, key?, amount?])
}

fn csv_record([id, key, amount]: [&str; 3]) -> Result<Record, &'static str> {
    Ok(Record {
        id: id.trim().parse().map_err(|_| "INVALID_ID")?,
        key: key.to_owned(),
        amount_minor: amount.trim().parse().map_err(|_| "INVALID_AMOUNT")?,
    })
}

fn validate(mut record: Record) -> Result<Record, &'static str> {
    if record.id == 0 {
        return Err("INVALID_ID");
    }
    let key = record.key.trim();
    if key.is_empty() || key.len() > 128 || key.chars().any(char::is_control) {
        return Err("INVALID_KEY");
    }
    if key.len() != record.key.len() {
        record.key = key.to_owned();
    }
    record.key.make_ascii_lowercase();
    Ok(record)
}

/// Frames logical CSV rows and physical NDJSON lines without loading the file.
pub(crate) struct Input<R> {
    reader: BufReader<R>,
    csv: CsvParser,
    format: Format,
    line: u64,
    max_bytes: usize,
}

impl<R: Read> Input<R> {
    pub(crate) fn new(
        source: R,
        format: Format,
        max_bytes: usize,
        expected_header: [&str; 3],
    ) -> io::Result<Self> {
        let mut input = Self {
            reader: BufReader::with_capacity(BUFFER_SIZE, source),
            // Counting LF here keeps CRLF and newlines in quoted CSV fields consistent.
            csv: ReaderBuilder::new()
                .terminator(Terminator::Any(b'\n'))
                .build(),
            format,
            line: 1,
            max_bytes,
        };
        if matches!(format, Format::Csv) {
            let header = input.next()?.ok_or_else(|| invalid("missing CSV header"))?;
            let Payload::Csv { fields, ends } = header.data else {
                return Err(invalid("invalid CSV header"));
            };
            let mut values = csv_fields(&fields, &ends).map_err(invalid)?;
            values[2] = values[2].trim_end_matches('\r');
            if values != expected_header {
                return Err(invalid(format!(
                    "CSV header must be {}",
                    expected_header.join(",")
                )));
            }
        }
        Ok(input)
    }

    pub(crate) fn next(&mut self) -> io::Result<Option<InputRecord>> {
        match self.format {
            Format::Csv => self.read_csv(),
            Format::Ndjson => self.read_json(),
        }
    }

    fn read_json(&mut self) -> io::Result<Option<InputRecord>> {
        let line = self.line;
        let mut bytes = Vec::new();
        let mut len = 0usize;
        let mut seen = false;
        loop {
            let input = self.reader.fill_buf()?;
            if input.is_empty() {
                break;
            }
            seen = true;
            let newline = memchr(b'\n', input);
            let take = newline.unwrap_or(input.len());
            len = len.saturating_add(take);
            append_prefix(&mut bytes, &input[..take], self.max_bytes);
            self.reader.consume(take + usize::from(newline.is_some()));
            if newline.is_some() {
                self.line += 1;
                break;
            }
        }
        if !seen {
            return Ok(None);
        }
        let data = if len > self.max_bytes {
            bytes.truncate(PREVIEW_BYTES);
            Payload::Rejected("RECORD_TOO_LARGE")
        } else {
            Payload::Json
        };
        Ok(Some(InputRecord {
            line,
            preview: bytes,
            raw_len: len,
            data,
        }))
    }

    fn read_csv(&mut self) -> io::Result<Option<InputRecord>> {
        self.skip_csv_blank_lines()?;
        let line = self.line;
        let mut preview = Vec::new();
        let mut len = 0usize;
        let mut fields = Vec::new();
        let mut ends = [0; 3];
        let mut field_count = 0usize;
        let mut quotes = CsvQuotes::FieldStart;
        let mut scratch = [0; 4096];
        let mut offsets = [0; 64];

        loop {
            let input = self.reader.fill_buf()?;
            let (status, used, written, found) =
                self.csv.read_record(input, &mut scratch, &mut offsets);
            let consumed = &input[..used];
            let content = if status == ReadRecordResult::Record && consumed.last() == Some(&b'\n') {
                &consumed[..consumed.len() - 1]
            } else {
                consumed
            };
            let syntax = if line == 1 && len == 0 {
                content.strip_prefix(b"\xef\xbb\xbf").unwrap_or(content)
            } else {
                content
            };
            quotes.observe(syntax);
            len = len.saturating_add(content.len());
            append_prefix(&mut preview, content, PREVIEW_BYTES.min(self.max_bytes));
            self.line += memchr_iter(b'\n', consumed).count() as u64;
            self.reader.consume(used);
            if len <= self.max_bytes {
                fields.extend_from_slice(&scratch[..written]);
            }
            let stored = found.min(ends.len().saturating_sub(field_count));
            if stored > 0 {
                ends[field_count..field_count + stored].copy_from_slice(&offsets[..stored]);
            }
            field_count = field_count.saturating_add(found);

            match status {
                ReadRecordResult::End => return Ok(None),
                ReadRecordResult::Record => {
                    let data = if len > self.max_bytes {
                        Payload::Rejected("RECORD_TOO_LARGE")
                    } else if matches!(quotes, CsvQuotes::Quoted | CsvQuotes::Invalid) {
                        Payload::Rejected("INVALID_CSV")
                    } else if field_count != HEADER.len() {
                        Payload::Rejected("CSV_FIELD_COUNT")
                    } else {
                        Payload::Csv { fields, ends }
                    };
                    return Ok(Some(InputRecord {
                        line,
                        preview,
                        raw_len: len,
                        data,
                    }));
                }
                _ => {}
            }
        }
    }

    fn skip_csv_blank_lines(&mut self) -> io::Result<()> {
        loop {
            let buf = self.reader.fill_buf()?;
            let blank = buf
                .iter()
                .take_while(|&&byte| matches!(byte, b'\r' | b'\n'))
                .count();
            if blank == 0 {
                return Ok(());
            }
            self.line += memchr_iter(b'\n', &buf[..blank]).count() as u64;
            self.reader.consume(blank);
        }
    }
}

// csv-core finds row boundaries. Check quote placement separately because its parser is permissive.
#[derive(Clone, Copy)]
enum CsvQuotes {
    FieldStart,
    Unquoted,
    Quoted,
    Closed,
    Trailer,
    Invalid,
}

impl CsvQuotes {
    fn observe(&mut self, bytes: &[u8]) {
        use CsvQuotes::*;
        if matches!(self, FieldStart | Unquoted) && memchr(b'"', bytes).is_none() {
            if let Some(last) = bytes.last() {
                *self = if *last == b',' { FieldStart } else { Unquoted };
            }
            return;
        }
        for &byte in bytes {
            *self = match (*self, byte) {
                (FieldStart | Closed, b'"') => Quoted,
                (Quoted, b'"') => Closed,
                (Quoted, _) => Quoted,
                (FieldStart | Unquoted | Closed, b',') => FieldStart,
                (Closed, b'\r') => Trailer,
                (Invalid | Closed | Trailer, _) | (Unquoted, b'"') => Invalid,
                (FieldStart | Unquoted, _) => Unquoted,
            };
        }
    }
}

fn append_prefix(target: &mut Vec<u8>, source: &[u8], limit: usize) {
    target.extend_from_slice(&source[..source.len().min(limit.saturating_sub(target.len()))]);
}

pub(crate) fn invalid(reason: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, reason.into())
}

/// Writes canonical CSV (with a header) or NDJSON (one object per line).
pub enum RecordWriter<W: Write> {
    Csv(Box<csv::Writer<BufWriter<W>>>),
    Ndjson(BufWriter<W>),
}

impl<W: Write> RecordWriter<W> {
    pub fn new(destination: W, format: Format) -> io::Result<Self> {
        let output = BufWriter::with_capacity(BUFFER_SIZE, destination);
        match format {
            Format::Csv => {
                let mut writer = csv::WriterBuilder::new()
                    .has_headers(false)
                    .from_writer(output);
                writer.write_record(HEADER)?;
                Ok(Self::Csv(Box::new(writer)))
            }
            Format::Ndjson => Ok(Self::Ndjson(output)),
        }
    }

    pub fn write(&mut self, record: &Record) -> io::Result<()> {
        match self {
            Self::Csv(writer) => writer.serialize(record).map_err(Into::into),
            Self::Ndjson(writer) => {
                serde_json::to_writer(&mut *writer, record)?;
                writer.write_all(b"\n")
            }
        }
    }

    pub fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Csv(writer) => writer.flush(),
            Self::Ndjson(writer) => writer.flush(),
        }
    }
}

pub fn generate<W: Write>(destination: W, format: Format, count: u64) -> io::Result<()> {
    let mut writer = RecordWriter::new(destination, format)?;
    for index in 0..count {
        writer.write(&Record {
            id: index + 1,
            key: format!("customer-{:04}", index % 10_000),
            amount_minor: index % 100_000,
        })?;
    }
    writer.flush()
}
