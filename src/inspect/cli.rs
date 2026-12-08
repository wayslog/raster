//! Testable CLI driver for `raster-inspect`.

use super::format::{format_report_json, json_escape, write_human};
use super::inspect_path;
use std::ffi::OsString;
use std::io::Write;
use std::path::PathBuf;

const USAGE: &str = "Usage: raster-inspect [--json] <checkpoint-file-or-dir>";

fn emit_cli_error<W1: Write, W2: Write>(
    json: bool,
    msg: &str,
    stdout: &mut W1,
    stderr: &mut W2,
) -> i32 {
    if json {
        let _ = writeln!(stdout, "{{\"valid\":false,\"error\":{}}}", json_escape(msg));
    } else {
        let _ = writeln!(stderr, "error: {msg}");
        let _ = writeln!(stderr, "{USAGE}");
    }
    2
}

/// Runs the `raster-inspect` CLI over `args` (excluding `argv[0]`), writing
/// standard output and error messages to `stdout` and `stderr`, and returning
/// the process exit status (`0` valid/help, `1` invalid/IO error, `2` usage
/// error).
pub fn run_with_args<I, S, W1, W2>(args: I, stdout: &mut W1, stderr: &mut W2) -> i32
where
    I: IntoIterator<Item = S>,
    S: Into<OsString>,
    W1: Write,
    W2: Write,
{
    let args: Vec<OsString> = args.into_iter().map(Into::into).collect();
    let json = args.iter().any(|a| a == "--json");
    let mut target: Option<PathBuf> = None;
    let mut after_double_dash = false;

    for arg in args {
        if !after_double_dash && arg == "--" {
            after_double_dash = true;
        } else if !after_double_dash && arg == "--json" {
            continue;
        } else if !after_double_dash && (arg == "-h" || arg == "--help") {
            let _ = writeln!(stderr, "{USAGE}");
            return 0;
        } else if !after_double_dash
            && arg
                .to_str()
                .is_some_and(|s| s.starts_with('-') && s.len() > 1)
        {
            let msg = format!("unknown option: {}", arg.to_string_lossy());
            return emit_cli_error(json, &msg, stdout, stderr);
        } else if target.is_none() {
            target = Some(PathBuf::from(arg));
        } else {
            return emit_cli_error(json, "unexpected extra positional argument", stdout, stderr);
        }
    }

    let Some(path) = target else {
        return emit_cli_error(json, "missing checkpoint path", stdout, stderr);
    };

    match inspect_path(&path) {
        Ok(report) => {
            if json {
                let _ = writeln!(stdout, "{}", format_report_json(&report));
            } else {
                let _ = write_human(&report, stdout);
            }
            if report.valid { 0 } else { 1 }
        }
        Err(err) => {
            if json {
                let _ = writeln!(
                    stdout,
                    "{{\"target\":{},\"valid\":false,\"error\":{}}}",
                    json_escape(&path.to_string_lossy()),
                    json_escape(&err.to_string())
                );
            } else {
                let _ = writeln!(stderr, "error inspecting {}: {err}", path.display());
            }
            1
        }
    }
}
