//! Offline checkpoint inspection and CRC32C verification CLI for Raster.
//!
//! Usage: `raster-inspect [--json] <path>`

use std::env;
use std::io;
use std::process::ExitCode;

fn main() -> ExitCode {
    let mut stdout = io::stdout().lock();
    let mut stderr = io::stderr().lock();
    let code =
        raster::inspect::cli::run_with_args(env::args_os().skip(1), &mut stdout, &mut stderr);
    ExitCode::from(code as u8)
}
