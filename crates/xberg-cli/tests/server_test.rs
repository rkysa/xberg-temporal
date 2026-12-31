//! Integration tests for server commands (serve and mcp).

#![cfg(any(feature = "api", feature = "mcp"))]

mod cli;

use cli::xberg;

#[cfg(feature = "api")]
mod serve {
    use std::net::{Ipv4Addr, TcpListener};
    use std::process::{Child, Stdio};
    use std::time::{Duration, Instant};

    use super::cli::IsolatedCli;
    use super::xberg;

    const STARTUP_LIMIT: Duration = Duration::from_secs(30);
    const POLL_INTERVAL: Duration = Duration::from_millis(50);

    struct Server {
        child: Child,
        base_url: String,
        _cli: IsolatedCli,
    }

    impl Server {
        fn start(extra_args: &[&str]) -> Self {
            Self::start_with(xberg(), extra_args)
        }

        fn start_with(mut cli: IsolatedCli, extra_args: &[&str]) -> Self {
            let port = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
                .and_then(|listener| listener.local_addr())
                .expect("find a free port")
                .port();
            let child = cli
                .args(["serve", "-H", "127.0.0.1", "-p", &port.to_string()])
                .args(extra_args)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("start the server");
            let mut server = Self {
                child,
                base_url: format!("http://127.0.0.1:{port}"),
                _cli: cli,
            };
            server.wait_until_healthy();
            server
        }

        fn wait_until_healthy(&mut self) {
            let deadline = Instant::now() + STARTUP_LIMIT;
            while ureq::get(format!("{}/health", self.base_url)).call().is_err() {
                let exited = self.child.try_wait().expect("poll the server");
                assert!(exited.is_none(), "the server exited: {exited:?}");
                assert!(Instant::now() < deadline, "the server did not become healthy");
                std::thread::sleep(POLL_INTERVAL);
            }
        }

        fn get_json(&self, path: &str) -> serde_json::Value {
            ureq::get(format!("{}{path}", self.base_url))
                .call()
                .expect("call the server")
                .body_mut()
                .read_json()
                .expect("parse the response")
        }

        fn upload(&self, file_name: &str, mime_type: &str, content: &str) -> (u16, serde_json::Value) {
            let body = format!(
                "--boundary\r\nContent-Disposition: form-data; name=\"files\"; filename=\"{file_name}\"\r\n\
                 Content-Type: {mime_type}\r\n\r\n{content}\r\n--boundary--\r\n"
            );
            let mut response = ureq::post(format!("{}/extract", self.base_url))
                .config()
                .http_status_as_error(false)
                .build()
                .content_type("multipart/form-data; boundary=boundary")
                .send(body)
                .expect("call the server");
            let status = response.status().as_u16();
            (status, response.body_mut().read_json().expect("parse the response"))
        }
    }

    impl Drop for Server {
        fn drop(&mut self) {
            self.child.kill().ok();
            self.child.wait().ok();
        }
    }

    #[test]
    fn test_serve_command_starts() {
        let server = Server::start(&[]);

        let health = server.get_json("/health");
        assert_eq!(health["status"], "healthy");
        assert!(health["version"].is_string());
        assert_eq!(server.get_json("/info")["rust_backend"], true);
    }

    #[test]
    fn extracting_one_corrupt_file_succeeds_with_a_per_file_error() {
        let server = Server::start(&[]);

        let (status, body) = server.upload("corrupt.pdf", "application/pdf", "%PDF-1.7\nnot a document");

        assert_eq!(status, 200, "{body}");
        assert_eq!(body["results"], serde_json::json!([]));
        assert_eq!(body["summary"]["inputs"], 1);
        assert_eq!(body["summary"]["results"], 0);
        assert_eq!(body["summary"]["errors"], 1);
        assert_eq!(body["errors"].as_array().map(Vec::len), Some(1));
        let error = &body["errors"][0];
        assert_eq!(error["index"], 0);
        assert_eq!(error["code"], 1017);
        assert_eq!(error["error_type"], "workflow_error");
        assert_eq!(error["source"], "corrupt.pdf");
    }

    #[test]
    fn extracting_one_file_without_storage_fails_the_request() {
        let mut cli = xberg();
        cli.env("S3_BUCKET", "missing");
        let server = Server::start_with(cli, &[]);

        let (status, body) = server.upload("readable.txt", "text/plain", "readable");

        assert_eq!(status, 500, "{body}");
        assert!(body.get("errors").is_none(), "{body}");
    }

    #[test]
    fn test_serve_command_with_config() {
        let directory = tempfile::tempdir().expect("create a config directory");
        let config = directory.path().join("test_config.toml");
        std::fs::write(
            &config,
            r#"
use_cache = true
enable_quality_processing = true

[ocr]
backend = "tesseract"
language = "eng"
"#,
        )
        .expect("write the config");

        let server = Server::start(&["-c", &config.to_string_lossy()]);

        assert_eq!(server.get_json("/health")["status"], "healthy");
    }

    #[test]
    fn test_serve_command_help() {
        let output = xberg().args(["serve", "--help"]).output().expect("run xberg serve");

        assert!(output.status.success());
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(stdout.contains("Start the API server"));
        assert!(stdout.contains("--host"));
        assert!(stdout.contains("--port"));
        assert!(stdout.contains("--config"));
    }
}

#[cfg(feature = "mcp")]
#[test]
fn test_mcp_command_help() {
    let output = xberg().args(["mcp", "--help"]).output().expect("run xberg mcp");

    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Start the MCP (Model Context Protocol) server"));
    assert!(stdout.contains("--config"));
}
