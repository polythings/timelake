//! Runs the `timelake` binary.

use std::path::Path;
use std::process::Command;

/// Runs `timelake -w <warehouse> <args…>` and returns stdout and stderr; panics if it fails.
pub(crate) fn timelake(warehouse: &Path, args: &[&str]) -> (String, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_timelake"))
        .arg("--warehouse")
        .arg(warehouse)
        .args(args)
        .env_remove("TIMELAKE_WAREHOUSE")
        .output()
        .unwrap();
    let (stdout, stderr) = (String::from_utf8(out.stdout).unwrap(), String::from_utf8(out.stderr).unwrap());
    assert!(out.status.success(), "timelake {args:?} failed:\n{stderr}");
    (stdout, stderr)
}

/// Runs `timelake -w <warehouse> <args…>`, expecting it to fail; returns stdout and stderr.
pub(crate) fn failing(warehouse: &Path, args: &[&str]) -> (String, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_timelake")).arg("-w").arg(warehouse).args(args).output().unwrap();
    assert!(!out.status.success(), "{args:?} succeeded");
    (String::from_utf8(out.stdout).unwrap(), String::from_utf8(out.stderr).unwrap())
}
