//! Offline checkpoint inspection and CRC32C verification CLI for Raster.
//!
//! Usage:
//!   raster-inspect [--json] <path>

use raster::core::checkpoint::{ArtifactReport, InspectReport, inspect_path};
use std::env;
use std::path::PathBuf;
use std::process::ExitCode;

fn json_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len() + 2);
    out.push('"');
    for ch in input.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{0008}' => out.push_str("\\b"),
            '\u{000C}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                use std::fmt::Write as _;
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn format_artifact_json(artifact: &ArtifactReport) -> String {
    let mut out = String::new();
    out.push('{');
    out.push_str("\"path\":");
    out.push_str(&json_escape(&artifact.path.to_string_lossy()));
    out.push_str(",\"kind\":");
    out.push_str(&json_escape(artifact.kind.as_str()));
    out.push_str(",\"valid\":");
    out.push_str(if artifact.valid { "true" } else { "false" });
    out.push_str(",\"summary\":");
    out.push_str(&json_escape(&artifact.summary));
    out.push_str(",\"error\":");
    match &artifact.error {
        Some(err) => out.push_str(&json_escape(err)),
        None => out.push_str("null"),
    }
    out.push_str(",\"details\":{");
    for (idx, (k, v)) in artifact.details.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str(&json_escape(k));
        out.push(':');
        out.push_str(&json_escape(v));
    }
    out.push_str("}}");
    out
}

fn format_report_json(report: &InspectReport) -> String {
    let mut out = String::new();
    out.push('{');
    out.push_str("\"target\":");
    out.push_str(&json_escape(&report.target.to_string_lossy()));
    out.push_str(",\"valid\":");
    out.push_str(if report.valid { "true" } else { "false" });
    out.push_str(",\"artifacts\":[");
    for (idx, artifact) in report.artifacts.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str(&format_artifact_json(artifact));
    }
    out.push_str("]}");
    out
}

fn print_human(report: &InspectReport) {
    println!(
        "Target: {} [{}]",
        report.target.display(),
        if report.valid { "VALID" } else { "INVALID" }
    );
    for artifact in &report.artifacts {
        println!(
            "  [{}] {} ({}): {}",
            if artifact.valid { "OK" } else { "ERR" },
            artifact.kind.as_str(),
            artifact.path.display(),
            artifact.summary
        );
        if let Some(err) = &artifact.error {
            println!("      error: {err}");
        }
        for (k, v) in &artifact.details {
            println!("      {k}: {v}");
        }
    }
}

fn print_usage() {
    eprintln!("Usage: raster-inspect [--json] <checkpoint-file-or-dir>");
}

fn main() -> ExitCode {
    let args: Vec<std::ffi::OsString> = env::args_os().skip(1).collect();
    let json = args.iter().any(|a| a == "--json");
    let mut target: Option<PathBuf> = None;
    let mut after_double_dash = false;

    for arg in args {
        if !after_double_dash && arg == "--" {
            after_double_dash = true;
        } else if !after_double_dash && arg == "--json" {
            continue;
        } else if !after_double_dash && (arg == "-h" || arg == "--help") {
            print_usage();
            return ExitCode::SUCCESS;
        } else if !after_double_dash
            && arg
                .to_str()
                .is_some_and(|s| s.starts_with('-') && s.len() > 1)
        {
            let msg = format!("unknown option: {}", arg.to_string_lossy());
            if json {
                println!("{{\"valid\":false,\"error\":{}}}", json_escape(&msg));
            } else {
                eprintln!("error: {msg}");
                print_usage();
            }
            return ExitCode::from(2);
        } else if target.is_none() {
            target = Some(PathBuf::from(arg));
        } else {
            let msg = "unexpected extra positional argument";
            if json {
                println!("{{\"valid\":false,\"error\":{}}}", json_escape(msg));
            } else {
                eprintln!("error: {msg}");
                print_usage();
            }
            return ExitCode::from(2);
        }
    }

    let Some(path) = target else {
        let msg = "missing checkpoint path";
        if json {
            println!("{{\"valid\":false,\"error\":{}}}", json_escape(msg));
        } else {
            eprintln!("error: {msg}");
            print_usage();
        }
        return ExitCode::from(2);
    };

    match inspect_path(&path) {
        Ok(report) => {
            if json {
                println!("{}", format_report_json(&report));
            } else {
                print_human(&report);
            }
            if report.valid {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(1)
            }
        }
        Err(err) => {
            if json {
                println!(
                    "{{\"target\":{},\"valid\":false,\"error\":{}}}",
                    json_escape(&path.to_string_lossy()),
                    json_escape(&err.to_string())
                );
            } else {
                eprintln!("error inspecting {}: {err}", path.display());
            }
            ExitCode::from(1)
        }
    }
}
