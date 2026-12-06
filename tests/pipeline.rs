use bigdata_rust::parallel::{Options, Pipeline};
use bigdata_rust::streaming::{Filter, Format};
use std::io::{self, Cursor, Read};

fn options() -> Options {
    Options {
        threads: 3,
        batch_size: 3,
        queue_capacity: 1,
        max_record_bytes: 512,
    }
}

#[test]
fn csv_handles_crlf_quotes_and_multiline_records_with_physical_line_numbers() {
    let source = b"\r\nid,key,amount_minor\r\n1,\" Team,North \",1\r\n\r\n2,\"bad\r\nkey\",2\r\n3,Other,30\r\n4,wrong\r\n5,Team,50";
    let mut rows = Vec::new();
    let mut errors = Vec::new();
    let counts = Pipeline::new(options())
        .unwrap()
        .run(
            Cursor::new(source),
            Format::Csv,
            &Filter {
                min_amount: 10,
                key_prefix: None,
            },
            |record| {
                rows.push((record.id, record.key.clone()));
                Ok(())
            },
            |row| {
                errors.push((row.line, row.reason, row.raw.clone()));
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(rows, [(3, "other".into()), (5, "team".into())]);
    assert_eq!(counts.read, 5);
    assert_eq!(counts.rejected, 2);
    assert_eq!(counts.filtered, 1);
    assert_eq!(
        errors,
        [
            (5, "INVALID_KEY", "2,\"bad\r\nkey\",2\r".into()),
            (8, "CSV_FIELD_COUNT", "4,wrong\r".into()),
        ]
    );
}

#[test]
fn oversize_csv_drains_across_reader_buffers_and_recovers_at_the_next_record() {
    let padded = "x".repeat(150_000);
    let many_fields = "a,".repeat(500);
    let input =
        format!("id,key,amount_minor\n1,\"{padded}\n{padded}\",1\n{many_fields}a\n9,Team,10\n");
    let mut rows = Vec::new();
    let mut errors = Vec::new();
    Pipeline::new(options())
        .unwrap()
        .run(
            Cursor::new(input),
            Format::Csv,
            &Filter::default(),
            |row| {
                rows.push(row.id);
                Ok(())
            },
            |row| {
                errors.push((row.line, row.reason, row.truncated));
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(rows, [9]);
    assert_eq!(
        errors,
        [(2, "RECORD_TOO_LARGE", true), (4, "RECORD_TOO_LARGE", true)]
    );
}

#[test]
fn oversized_ndjson_and_bad_utf8_are_isolated_in_order() {
    let mut input = vec![b'x'; 250_000];
    input.extend_from_slice(b"\n\xff\n{\"id\":0,\"key\":\"x\",\"amount_minor\":10}\n{\"id\":3,\"key\":\"x\",\"amount_minor\":100}");
    let mut errors = Vec::new();
    let counts = Pipeline::new(options())
        .unwrap()
        .run(
            Cursor::new(input),
            Format::Ndjson,
            &Filter::default(),
            |_| Ok(()),
            |row| {
                errors.push((row.line, row.reason, row.truncated));
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(counts.written, 1);
    assert_eq!(
        errors,
        [
            (1, "RECORD_TOO_LARGE", true),
            (2, "INVALID_JSON", false),
            (3, "INVALID_ID", false),
        ]
    );
}

#[test]
fn parallel_batches_preserve_input_order() {
    let input: String = (1..=1024)
        .map(|id| format!("{{\"id\":{id},\"key\":\"Team\",\"amount_minor\":1}}\n"))
        .collect();
    let mut rows = Vec::new();
    Pipeline::new(Options {
        batch_size: 512,
        ..options()
    })
    .unwrap()
    .run(
        Cursor::new(input),
        Format::Ndjson,
        &Filter::default(),
        |row| {
            rows.push(row.id);
            Ok(())
        },
        |_| panic!("generated input must be valid"),
    )
    .unwrap();
    assert_eq!(rows, (1..=1024).collect::<Vec<_>>());
}

#[test]
fn writer_failure_unblocks_a_rendezvous_reader() {
    let input = "{\"id\":1,\"key\":\"team\",\"amount_minor\":100}\n".repeat(100);
    let error = Pipeline::new(Options {
        queue_capacity: 0,
        ..options()
    })
    .unwrap()
    .run(
        Cursor::new(input),
        Format::Ndjson,
        &Filter::default(),
        |_| {
            Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "test output failure",
            ))
        },
        |_| Ok(()),
    )
    .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
}

#[test]
fn input_io_failure_is_distinct_from_a_rejected_record() {
    struct FailingInput;
    impl Read for FailingInput {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::Error::other("test input failure"))
        }
    }
    let error = Pipeline::new(options())
        .unwrap()
        .run(
            FailingInput,
            Format::Ndjson,
            &Filter::default(),
            |_| panic!("I/O failure is fatal"),
            |_| panic!("I/O failure is fatal"),
        )
        .unwrap_err();
    assert_eq!(error.to_string(), "test input failure");
}

#[test]
fn validates_header_and_memory_budget() {
    assert!(
        Options {
            batch_size: 16_384,
            ..options()
        }
        .validate()
        .is_ok()
    );
    assert!(
        Options {
            batch_size: 16_384,
            max_record_bytes: 1_048_576,
            ..options()
        }
        .validate()
        .is_err()
    );
    let error = Pipeline::new(options())
        .unwrap()
        .run(
            Cursor::new(b"id,key,other\n"),
            Format::Csv,
            &Filter::default(),
            |_| unreachable!(),
            |_| unreachable!(),
        )
        .unwrap_err();
    assert!(error.to_string().contains("CSV header"));
}

#[test]
fn rejects_misplaced_and_unclosed_csv_quotes() {
    let mut rows = Vec::new();
    let mut errors = Vec::new();
    let input = b"id,key,amount_minor\n1,\"value\"extra,10\n2,\"valid\"\"quote\",42\n3,key,\"100";
    Pipeline::new(options())
        .unwrap()
        .run(
            Cursor::new(input),
            Format::Csv,
            &Filter::default(),
            |row| {
                rows.push((row.id, row.key.clone()));
                Ok(())
            },
            |row| {
                errors.push((row.line, row.reason));
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(rows, [(2, "valid\"quote".into())]);
    assert_eq!(errors, [(2, "INVALID_CSV"), (4, "INVALID_CSV")]);
}
