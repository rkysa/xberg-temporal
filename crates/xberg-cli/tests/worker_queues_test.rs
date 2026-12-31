//! The worker's queue selection, observed through the real binary.
//!
//! Every run targets a closed loopback port, so the worker logs its queues and then fails to connect.

use std::process::{Command, Output};

fn xberg_worker(args: &[&str], environment: Option<&str>, dotenv: &str) -> Output {
    let dir = tempfile::tempdir().expect("create a working directory");
    std::fs::write(dir.path().join(".env"), dotenv).expect("write .env");
    let mut command = Command::new(env!("CARGO_BIN_EXE_xberg"));
    command
        .args(["--log-level", "info", "worker"])
        .args(args)
        .current_dir(dir.path())
        .env_clear()
        .env("NO_COLOR", "1")
        .env("TEMPORAL_ADDRESS", "http://127.0.0.1:1")
        .env("S3_ENDPOINT", "http://127.0.0.1:1")
        .env("S3_BUCKET", "unused")
        .env("S3_ACCESS_KEY_ID", "unused")
        .env("S3_SECRET_ACCESS_KEY", "unused");
    if let Some(value) = environment {
        command.env("XBERG_TEMPORAL_QUEUES", value);
    }
    command.output().expect("run the xberg binary")
}

fn assert_polls(args: &[&str], environment: Option<&str>, dotenv: &str, expected: &[&str]) {
    let output = xberg_worker(args, environment, dotenv);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "the worker must not connect: {stderr}");
    assert!(stderr.contains(&format!("queues={expected:?}")), "{stderr}");
}

#[test]
fn worker_without_the_flag_reads_the_environment() {
    assert_polls(&[], Some("ocr"), "XBERG_TEMPORAL_QUEUES=llm\n", &["xberg-ocr"]);
}

#[test]
fn worker_without_the_flag_reads_dotenv() {
    assert_polls(&[], None, "XBERG_TEMPORAL_QUEUES=llm\n", &["xberg-llm"]);
}

#[test]
fn worker_flag_beats_the_environment_and_dotenv() {
    assert_polls(
        &["--queues", "cpu"],
        Some("ocr"),
        "XBERG_TEMPORAL_QUEUES=llm\n",
        &["xberg-cpu"],
    );
}

#[test]
fn worker_polls_every_queue_by_default() {
    assert_polls(&[], None, "", &["xberg-cpu", "xberg-ocr", "xberg-llm", "xberg-embed"]);
}

#[test]
fn worker_help_names_the_variable_and_the_default() {
    let output = xberg_worker(&["--help"], None, "");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("XBERG_TEMPORAL_QUEUES"), "{stdout}");
    assert!(stdout.contains(r#""all" (default)"#), "{stdout}");
}
