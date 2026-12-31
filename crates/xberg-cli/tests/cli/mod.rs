use std::ops::{Deref, DerefMut};
use std::process::Command;
use std::sync::OnceLock;

use tempfile::TempDir;
use xberg_temporal_loopback::LoopbackServices;

/// The `xberg` binary with no inherited settings, in an empty directory, connected to loopback services.
pub struct IsolatedCli {
    command: Command,
    _directory: TempDir,
}

pub fn xberg() -> IsolatedCli {
    static SERVICES: OnceLock<LoopbackServices> = OnceLock::new();
    let directory = tempfile::tempdir().expect("create a working directory");
    let mut command = Command::new(env!("CARGO_BIN_EXE_xberg"));
    command
        .env_clear()
        .env("HOME", directory.path())
        .envs(SERVICES.get_or_init(LoopbackServices::start).environment())
        .current_dir(directory.path());
    IsolatedCli {
        command,
        _directory: directory,
    }
}

impl Deref for IsolatedCli {
    type Target = Command;

    fn deref(&self) -> &Command {
        &self.command
    }
}

impl DerefMut for IsolatedCli {
    fn deref_mut(&mut self) -> &mut Command {
        &mut self.command
    }
}
