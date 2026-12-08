//! Human-readable and JSON formatting for [`InspectReport`] and
//! [`ArtifactReport`].

use super::{ArtifactReport, InspectReport};
use std::io::{self, Write};

/// Escapes `input` as a JSON string literal (including enclosing double quotes).
pub fn json_escape(input: &str) -> String {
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

/// Formats one [`ArtifactReport`] as a compact JSON object.
pub fn format_artifact_json(artifact: &ArtifactReport) -> String {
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

/// Formats an [`InspectReport`] as a compact JSON object.
pub fn format_report_json(report: &InspectReport) -> String {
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

/// Writes a human-readable summary of `report` to `out`.
pub fn write_human<W: Write>(report: &InspectReport, out: &mut W) -> io::Result<()> {
    writeln!(
        out,
        "Target: {} [{}]",
        report.target.display(),
        if report.valid { "VALID" } else { "INVALID" }
    )?;
    for artifact in &report.artifacts {
        writeln!(
            out,
            "  [{}] {} ({}): {}",
            if artifact.valid { "OK" } else { "ERR" },
            artifact.kind.as_str(),
            artifact.path.display(),
            artifact.summary
        )?;
        if let Some(err) = &artifact.error {
            writeln!(out, "      error: {err}")?;
        }
        for (k, v) in &artifact.details {
            writeln!(out, "      {k}: {v}")?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::inspect::ArtifactKind;
    use std::path::PathBuf;

    #[test]
    fn json_escape_covers_all_control_characters_and_formatters() {
        let escaped = json_escape("a\"b\\c\u{0008}\u{000C}\n\r\t\u{0000}\u{001F}z");
        assert_eq!(escaped, "\"a\\\"b\\\\c\\b\\f\\n\\r\\t\\u0000\\u001fz\"");

        let report = InspectReport {
            target: PathBuf::from("/tmp/ckpt"),
            valid: false,
            artifacts: vec![
                ArtifactReport {
                    path: PathBuf::from("/tmp/ckpt/a"),
                    kind: ArtifactKind::IndexMetadata,
                    valid: true,
                    summary: "ok".into(),
                    error: None,
                    details: vec![("k1".into(), "v1".into()), ("k2".into(), "v2".into())],
                },
                ArtifactReport {
                    path: PathBuf::from("/tmp/ckpt/b"),
                    kind: ArtifactKind::Unknown,
                    valid: false,
                    summary: "bad".into(),
                    error: Some("bad\nline".into()),
                    details: Vec::new(),
                },
            ],
        };
        let json = format_report_json(&report);
        assert!(json.contains("\"valid\":false"));
        assert!(json.contains("\"error\":null"));
        assert!(json.contains("\"error\":\"bad\\nline\""));
        assert!(json.contains("\"k1\":\"v1\",\"k2\":\"v2\""));

        let mut human = Vec::new();
        write_human(&report, &mut human).unwrap();
        let text = String::from_utf8(human).unwrap();
        assert!(text.contains("[INVALID]"));
        assert!(text.contains("[OK] index_metadata"));
        assert!(text.contains("[ERR] unknown"));
        assert!(text.contains("error: bad\nline"));
    }
}
