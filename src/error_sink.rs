use serde::Serialize;
use std::io::{self, BufWriter, Write};

pub const PREVIEW_BYTES: usize = 1024;

#[derive(Debug, Serialize)]
pub struct Rejection {
    pub line: u64,
    pub reason: &'static str,
    pub raw: String,
    pub truncated: bool,
}

pub struct ErrorSink<W>(BufWriter<W>)
where
    W: Write;

impl<W: Write> ErrorSink<W> {
    pub fn new(destination: W) -> Self {
        Self(BufWriter::new(destination))
    }

    pub fn write(&mut self, row: &Rejection) -> io::Result<()> {
        serde_json::to_writer(&mut self.0, row)?;
        self.0.write_all(b"\n")
    }

    pub fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}
