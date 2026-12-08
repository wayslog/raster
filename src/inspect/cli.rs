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
            let write_res = if json {
                writeln!(stdout, "{}", format_report_json(&report))
            } else {
                write_human(&report, stdout)
            }
            .and_then(|()| stdout.flush());
            if let Err(err) = write_res {
                let _ = writeln!(stderr, "error writing report: {err}");
                return 1;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::guid::Guid;

    fn run(args: &[&str]) -> (i32, String, String) {
        let mut out = Vec::new();
        let mut err = Vec::new();
        let code = run_with_args(args, &mut out, &mut err);
        (
            code,
            String::from_utf8(out).unwrap(),
            String::from_utf8(err).unwrap(),
        )
    }

    #[test]
    fn cli_exit_codes_help_double_dash_errors_and_json_mode() {
        // --help / -h -> exit 0
        for flag in ["--help", "-h"] {
            let (code, out, err) = run(&[flag]);
            assert_eq!(code, 0);
            assert!(out.is_empty());
            assert!(err.contains("Usage:"));
        }

        // Missing path -> exit 2 (human & json)
        let (code, _, err) = run(&[]);
        assert_eq!(code, 2);
        assert!(err.contains("missing checkpoint path"));
        let (code, out, _) = run(&["--json"]);
        assert_eq!(code, 2);
        assert!(out.contains("\"valid\":false"));

        // Unknown option -> exit 2 (human & json)
        let (code, _, err) = run(&["--bogus", "/tmp"]);
        assert_eq!(code, 2);
        assert!(err.contains("unknown option"));
        let (code, out, _) = run(&["--json", "--bogus"]);
        assert_eq!(code, 2);
        assert!(out.contains("unknown option"));

        // Extra positional arg -> exit 2 (human & json)
        let (code, _, err) = run(&["/tmp/a", "/tmp/b"]);
        assert_eq!(code, 2);
        assert!(err.contains("extra positional"));
        let (code, out, _) = run(&["--json", "/tmp/a", "/tmp/b"]);
        assert_eq!(code, 2);
        assert!(out.contains("extra positional"));

        // `--` passes dash-prefixed path as positional target (missing -> exit 1).
        let (code, _, err) = run(&["--", "-nonexistent-raster-path"]);
        assert_eq!(code, 1);
        assert!(err.contains("error inspecting"));
        let (code, out, _) = run(&["--json", "--", "-nonexistent-raster-path"]);
        assert_eq!(code, 1);
        assert!(out.contains("\"valid\":false"));

        // Empty directory -> invalid report -> exit 1 (human & json).
        let empty = std::env::temp_dir().join(format!("raster-cli-empty-{}", Guid::new()));
        std::fs::create_dir(&empty).unwrap();
        let s = empty.to_string_lossy().to_string();
        let (code, out, _) = run(&[&s]);
        assert_eq!(code, 1);
        assert!(out.contains("[INVALID]"));
        let (code, out, _) = run(&["--json", &s]);
        assert_eq!(code, 1);
        assert!(out.contains("\"valid\":false"));
        std::fs::remove_dir_all(&empty).unwrap();

        // Broken stdout pipe on a valid checkpoint must return non-zero (1) in both modes.
        struct BrokenPipeWriter;
        impl Write for BrokenPipeWriter {
            fn write(&mut self, _buf: &[u8]) -> std::io::Result<usize> {
                Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "broken pipe",
                ))
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "broken pipe",
                ))
            }
        }
        let valid_dir = std::env::temp_dir().join(format!("raster-cli-valid-{}", Guid::new()));
        std::fs::create_dir_all(valid_dir.join("index-checkpoints")).unwrap();
        std::fs::create_dir_all(valid_dir.join("cpr-checkpoints")).unwrap();
        let vs = valid_dir.to_string_lossy().to_string();
        for args in [vec![vs.as_str()], vec!["--json", vs.as_str()]] {
            let mut err = Vec::new();
            let code = run_with_args(args, &mut BrokenPipeWriter, &mut err);
            assert_eq!(code, 1);
            assert!(
                String::from_utf8(err)
                    .unwrap()
                    .contains("error writing report")
            );
        }
        std::fs::remove_dir_all(&valid_dir).unwrap();
    }
}
