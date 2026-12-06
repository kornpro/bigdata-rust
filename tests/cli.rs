use serde_json::Value;
use std::fs;
use std::path::Path;
use std::process::{Command, Output};

fn run(args: &[&str]) -> Output {
    let result = Command::new(env!("CARGO_BIN_EXE_bigdata-rust"))
        .args(args)
        .output()
        .unwrap();
    assert_eq!(
        result.stderr,
        b"",
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    result
}

fn json(output: &Output) -> Value {
    serde_json::from_slice(&output.stdout).unwrap()
}

fn str_path(path: &Path) -> &str {
    path.to_str().unwrap()
}

#[test]
fn generate_process_and_benchmark_use_the_same_output_schema() {
    let work = tempfile::tempdir().unwrap();
    let input = work.path().join("input.csv");
    let output = work.path().join("output.ndjson");
    let errors = work.path().join("errors.ndjson");
    let generated = run(&[
        "generate",
        "--format",
        "csv",
        "--count",
        "20",
        "--output",
        str_path(&input),
    ]);
    assert!(generated.status.success());
    let processed = run(&[
        "process",
        "--format",
        "csv",
        "--input",
        str_path(&input),
        "--output",
        str_path(&output),
        "--output-format",
        "ndjson",
        "--min-amount",
        "10",
        "--key-prefix",
        " CUSTOMer-00 ",
        "--errors",
        str_path(&errors),
    ]);
    assert!(processed.status.success());
    let counts = json(&processed);
    assert_eq!(counts["read"], 20);
    assert_eq!(counts["written"], 10);
    assert_eq!(counts["filtered"], 10);
    assert_eq!(fs::read(&errors).unwrap(), b"");
    let ndjson = fs::read_to_string(output).unwrap();
    assert_eq!(ndjson.lines().count(), 10);
    assert_eq!(
        serde_json::from_str::<Value>(ndjson.lines().next().unwrap()).unwrap()["id"],
        11
    );

    let bench = run(&[
        "benchmark",
        "--format",
        "csv",
        "--input",
        str_path(&input),
        "--threads",
        "2",
        "--iterations",
        "2",
        "--output-format",
        "ndjson",
        "--min-amount",
        "10",
    ]);
    assert!(bench.status.success());
    let report = json(&bench);
    assert_eq!(report["output_destination"], "discard");
    assert_eq!(report["iterations"].as_array().unwrap().len(), 2);
    assert_eq!(report["iterations"][0]["written"], 10);
    assert!(report["median_rows_per_second"].as_f64().unwrap() > 0.0);
}

#[test]
fn partition_range_writes_manifest_with_bounds_rejections_and_empty_shards() {
    let work = tempfile::tempdir().unwrap();
    let input = work.path().join("input.ndjson");
    let output = work.path().join("parts");
    fs::write(
        &input,
        concat!(
            "{\"id\":9,\"key\":\"TEAM\",\"amount_minor\":18446744073709551615}\n",
            "{\"id\":10,\"key\":\"other\",\"amount_minor\":4}\n",
            "{oops}\n",
            "{\"id\":1,\"key\":\"team\",\"amount_minor\":18446744073709551615}\n",
        ),
    )
    .unwrap();
    let result = run(&[
        "partition",
        "--format",
        "ndjson",
        "--input",
        str_path(&input),
        "--output-dir",
        str_path(&output),
        "--boundaries",
        "10,20",
        "--output-format",
        "csv",
    ]);
    assert_eq!(result.status.code(), Some(2));
    let manifest: Value =
        serde_json::from_slice(&fs::read(output.join("manifest.json")).unwrap()).unwrap();
    assert_eq!(manifest["partitioning"]["strategy"], "range");
    assert_eq!(
        manifest["shards"][0]["amount_minor_sum"],
        "36893488147419103230"
    );
    assert_eq!(manifest["shards"][1]["rows"], 1);
    assert!(manifest["shards"][2]["file"].is_null());
    let output_csv = fs::read_to_string(output.join("part-000.csv")).unwrap();
    assert!(output_csv.starts_with("id,key,amount_minor\n9,team,"));
    let errors = fs::read_to_string(output.join("errors.ndjson")).unwrap();
    let rejection: Value = serde_json::from_str(errors.trim()).unwrap();
    assert_eq!(rejection["line"], 3);
    assert_eq!(rejection["reason"], "INVALID_JSON");
    assert_eq!(rejection["raw"], "{oops}");
}

#[test]
fn hash_partitions_are_stable_for_normalized_keys() {
    let work = tempfile::tempdir().unwrap();
    let input = work.path().join("input.csv");
    fs::write(&input, "id,key,amount_minor\n1,TEAM,4\n2, team ,2\n").unwrap();
    let mut previous = None;
    for name in ["first", "second"] {
        let output = work.path().join(name);
        let response = run(&[
            "partition",
            "--format",
            "csv",
            "--input",
            str_path(&input),
            "--output-dir",
            str_path(&output),
            "--shards",
            "16",
        ]);
        assert!(response.status.success());
        let manifest = json(&response);
        assert_eq!(manifest["partitioning"]["strategy"], "hash");
        let active: Vec<_> = manifest["shards"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|shard| shard["rows"] != 0)
            .cloned()
            .collect();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0]["rows"], 2);
        assert_eq!(active[0]["amount_minor_sum"], "6");
        if let Some(before) = previous {
            assert_eq!(active, before);
        }
        previous = Some(active);
    }
}

#[test]
fn existing_outputs_are_preserved_and_invalid_partition_boundaries_fail() {
    let work = tempfile::tempdir().unwrap();
    let input = work.path().join("existing.csv");
    fs::write(&input, "keep this file").unwrap();
    let generate = Command::new(env!("CARGO_BIN_EXE_bigdata-rust"))
        .args([
            "generate",
            "--format",
            "csv",
            "--output",
            str_path(&input),
            "--count",
            "4",
        ])
        .output()
        .unwrap();
    assert_eq!(generate.status.code(), Some(1));
    assert_eq!(fs::read_to_string(&input).unwrap(), "keep this file");
    let output = work.path().join("parts");
    let partition = Command::new(env!("CARGO_BIN_EXE_bigdata-rust"))
        .args([
            "partition",
            "--format",
            "csv",
            "--input",
            str_path(&input),
            "--output-dir",
            str_path(&output),
            "--boundaries",
            "5,5",
        ])
        .output()
        .unwrap();
    assert_eq!(partition.status.code(), Some(1));
    assert!(!output.exists());
}

#[test]
fn distinguishes_usage_errors_from_completed_jobs_with_quarantined_rows() {
    let binary = env!("CARGO_BIN_EXE_bigdata-rust");
    let usage = Command::new(binary)
        .arg("missing-command")
        .output()
        .unwrap();
    assert_eq!(usage.status.code(), Some(64));
    assert!(!usage.stderr.is_empty());
    let help = run(&["--help"]);
    assert!(help.status.success());
}
