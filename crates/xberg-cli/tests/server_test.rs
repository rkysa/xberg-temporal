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
            let port = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
                .and_then(|listener| listener.local_addr())
                .expect("find a free port")
                .port();
            let mut cli = xberg();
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
