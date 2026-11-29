//! The poll log: one JSON line per usage-endpoint call, appended to a file on
//! the daemon's own disk.
//!
//! This is output, never input. The daemon does not read these files back, and
//! nothing it decides depends on them: deleting or moving them changes nothing
//! it does. Its bookkeeping stays on the broker.
//!
//! The line format is a contract for readers: one object per line, fields are
//! only ever added, and a reader ignores fields it does not know. `body` is the
//! response exactly as received, so whatever the endpoint reports that the
//! daemon does not parse is still kept.

use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use std::io::{self, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use crate::usage::{Fetched, UsageError, UsageSnapshot, Window};

/// How one call ended: success, or which `UsageError` it was.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PollOutcome {
    Ok,
    RateLimited,
    Auth,
    Api,
    Transport,
    Shape,
}

impl PollOutcome {
    pub fn of(result: &Result<UsageSnapshot, UsageError>) -> Self {
        match result {
            Ok(_) => PollOutcome::Ok,
            Err(UsageError::RateLimited) => PollOutcome::RateLimited,
            Err(UsageError::Auth(_)) => PollOutcome::Auth,
            Err(UsageError::Api { .. }) => PollOutcome::Api,
            Err(UsageError::Transport(_)) => PollOutcome::Transport,
            Err(UsageError::Shape(_)) => PollOutcome::Shape,
        }
    }
}

/// One line of the poll log.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PollRecord {
    pub profile: String,
    /// The daemon's clock immediately before the request was sent.
    pub requested_at: Timestamp,
    /// The daemon's clock when the body had been read in full, or when the
    /// failure was observed. The reading is valid somewhere between the two.
    pub responded_at: Timestamp,
    pub outcome: PollOutcome,
    /// The error's display string; absent on success.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Absent when no response arrived.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u16>,
    /// The response's `Date` header, verbatim. Absent when no response arrived
    /// or it carried none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_date: Option<String>,
    /// The response body as received, when it is valid UTF-8.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    /// The response body in lowercase hex, when it is not valid UTF-8.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_hex: Option<String>,
    /// The normalized windows, as the snapshot publishes them. Empty unless
    /// `outcome` is `ok`.
    #[serde(default)]
    pub windows: Vec<Window>,
}

impl PollRecord {
    pub fn new(profile: &str, fetched: &Fetched) -> Self {
        let (body, body_hex) = match &fetched.body {
            None => (None, None),
            Some(bytes) => match std::str::from_utf8(bytes) {
                Ok(s) => (Some(s.to_string()), None),
                Err(_) => (None, Some(hex(bytes))),
            },
        };
        let (error, windows) = match &fetched.result {
            Ok(snap) => (None, snap.windows.clone()),
            Err(e) => (Some(e.to_string()), Vec::new()),
        };
        Self {
            profile: profile.to_string(),
            requested_at: fetched.requested_at,
            responded_at: fetched.responded_at,
            outcome: PollOutcome::of(&fetched.result),
            error,
            http_status: fetched.http_status,
            server_date: fetched.server_date.clone(),
            body,
            body_hex,
            windows,
        }
    }
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(s, "{b:02x}");
    }
    s
}

/// The day file a call belongs in: the UTC date of its `requested_at`.
pub fn day_file_name(requested_at: Timestamp) -> String {
    requested_at.strftime("%Y-%m-%d.jsonl").to_string()
}

/// The full path of the file `record` is appended to under `dir`.
pub fn day_file(dir: &Path, record: &PollRecord) -> PathBuf {
    dir.join(day_file_name(record.requested_at))
}

/// Append `record` as one line to its day file under `dir`.
///
/// Creates `dir` (mode 0700) and the file (mode 0600) when missing. The line
/// and its newline go out in one `write_all`, then `sync_data`; no descriptor
/// is kept, so a removed directory is recreated on the next call. An error
/// means no line: a write or sync that fails partway is cut back off the file.
pub fn append(dir: &Path, record: &PollRecord) -> io::Result<()> {
    let mut line = serde_json::to_vec(record).map_err(io::Error::other)?;
    line.push(b'\n');
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)?;
    let mut f = std::fs::OpenOptions::new()
        .append(true)
        .create(true)
        .mode(0o600)
        .open(day_file(dir, record))?;
    write_or_cut_back(&mut f, |f| {
        f.write_all(&line)?;
        f.sync_data()
    })
}

/// Run `write` on `f`; if it fails, truncate `f` to the length it had before,
/// so a short write (disk full, quota) leaves no fragment for the next line to
/// be glued onto. A failure of the truncation itself is ignored in favour of
/// the write's error.
fn write_or_cut_back(
    f: &mut std::fs::File,
    write: impl FnOnce(&mut std::fs::File) -> io::Result<()>,
) -> io::Result<()> {
    let len = f.metadata()?.len();
    write(f).inspect_err(|_| {
        let _ = f.set_len(len);
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn ts(s: &str) -> Timestamp {
        s.parse().unwrap()
    }

    fn fetched(body: Option<&[u8]>, result: Result<UsageSnapshot, UsageError>) -> Fetched {
        Fetched {
            requested_at: ts("2026-11-29T13:30:15.082Z"),
            responded_at: ts("2026-11-29T13:30:15.411Z"),
            http_status: body.map(|_| 200),
            server_date: body.map(|_| "Sun, 29 Nov 2026 13:30:15 GMT".to_string()),
            body: body.map(<[u8]>::to_vec),
            result,
        }
    }

    fn snap() -> UsageSnapshot {
        UsageSnapshot {
            windows: vec![Window {
                key: "five_hour".into(),
                label: "5-hour".into(),
                utilization: 48.0,
                resets_at: Some(ts("2026-11-29T15:00:00Z")),
            }],
        }
    }

    #[test]
    fn day_file_follows_the_utc_date_across_midnight() {
        assert_eq!(
            day_file_name(ts("2026-11-29T23:59:59.999Z")),
            "2026-11-29.jsonl"
        );
        assert_eq!(
            day_file_name(ts("2026-11-30T00:00:00Z")),
            "2026-11-30.jsonl"
        );
        // A local offset in the input does not move the file off UTC.
        assert_eq!(
            day_file_name(ts("2026-11-29T20:00:00-05:00")),
            "2026-11-30.jsonl"
        );
    }

    #[test]
    fn a_record_is_one_line_even_with_newlines_and_quotes_in_the_body() {
        let body = b"{\"five_hour\":\n {\"utilization\": 48.0}}\r\n\"quoted\"\n";
        let r = PollRecord::new("p", &fetched(Some(body), Ok(snap())));
        let line = serde_json::to_string(&r).unwrap();
        assert!(!line.contains('\n') && !line.contains('\r'), "{line}");
        let back: PollRecord = serde_json::from_str(&line).unwrap();
        assert_eq!(back, r);
        assert_eq!(back.body.as_deref().unwrap().as_bytes(), body);
    }

    #[test]
    fn success_carries_windows_and_no_error() {
        let r = PollRecord::new("p", &fetched(Some(b"{}"), Ok(snap())));
        assert_eq!(r.outcome, PollOutcome::Ok);
        assert_eq!(r.error, None);
        assert_eq!(r.windows, snap().windows);
        let v: serde_json::Value = serde_json::to_value(&r).unwrap();
        assert_eq!(v["outcome"], "ok");
        assert_eq!(v["windows"][0]["key"], "five_hour");
        assert_eq!(v["windows"][0]["resets_at"], "2026-11-29T15:00:00Z");
        assert_eq!(v["requested_at"], "2026-11-29T13:30:15.082Z");
        assert!(v.get("error").is_none());
    }

    #[test]
    fn optional_fields_are_omitted_when_absent() {
        let r = PollRecord::new(
            "p",
            &fetched(None, Err(UsageError::Transport("refused".into()))),
        );
        let v: serde_json::Value = serde_json::to_value(&r).unwrap();
        let obj = v.as_object().unwrap();
        for absent in ["http_status", "server_date", "body", "body_hex"] {
            assert!(!obj.contains_key(absent), "{absent} present in {v}");
        }
        assert_eq!(v["outcome"], "transport");
        assert_eq!(v["error"], "transport: refused");
        assert_eq!(v["windows"], serde_json::json!([]));
    }

    #[test]
    fn outcome_names_every_error_variant() {
        let name = |e: UsageError| {
            serde_json::to_value(PollOutcome::of(&Err(e)))
                .unwrap()
                .as_str()
                .unwrap()
                .to_string()
        };
        assert_eq!(name(UsageError::RateLimited), "rate_limited");
        assert_eq!(name(UsageError::Auth("x".into())), "auth");
        assert_eq!(
            name(UsageError::Api {
                kind: "k".into(),
                message: "m".into()
            }),
            "api"
        );
        assert_eq!(name(UsageError::Transport("x".into())), "transport");
        assert_eq!(name(UsageError::Shape("x".into())), "shape");
    }

    #[test]
    fn non_utf8_body_goes_to_body_hex_and_utf8_to_body() {
        let raw: &[u8] = &[0x7b, 0xff, 0x00, 0xfe, 0x7d];
        let r = PollRecord::new("p", &fetched(Some(raw), Err(UsageError::Shape("x".into()))));
        assert_eq!(r.body, None);
        assert_eq!(r.body_hex.as_deref(), Some("7bff00fe7d"));

        let text = "{\"π\":\"ünïcode\"}".as_bytes();
        let r = PollRecord::new(
            "p",
            &fetched(Some(text), Err(UsageError::Shape("x".into()))),
        );
        assert_eq!(r.body_hex, None);
        assert_eq!(r.body.as_deref().unwrap().as_bytes(), text);
    }

    #[test]
    fn append_creates_a_private_directory_and_file() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("state/polls");
        let r = PollRecord::new("p", &fetched(Some(b"{}"), Ok(snap())));
        append(&dir, &r).unwrap();

        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&dir), 0o700);
        let file = dir.join("2026-11-29.jsonl");
        assert_eq!(day_file(&dir, &r), file);
        assert_eq!(mode(&file), 0o600);
    }

    #[test]
    fn two_appends_are_two_lines_in_order() {
        let tmp = tempfile::tempdir().unwrap();
        let first = PollRecord::new("first", &fetched(Some(b"{}"), Ok(snap())));
        let second = PollRecord::new(
            "second",
            &fetched(Some(b"slow down"), Err(UsageError::RateLimited)),
        );
        append(tmp.path(), &first).unwrap();
        append(tmp.path(), &second).unwrap();

        let text = std::fs::read_to_string(tmp.path().join("2026-11-29.jsonl")).unwrap();
        let lines: Vec<PollRecord> = text
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines, vec![first, second]);
        assert!(text.ends_with('\n'));
    }

    #[test]
    fn a_write_that_fails_partway_leaves_no_fragment() {
        let tmp = tempfile::tempdir().unwrap();
        let first = PollRecord::new("first", &fetched(Some(b"{}"), Ok(snap())));
        let second = PollRecord::new("second", &fetched(Some(b"{}"), Ok(snap())));
        append(tmp.path(), &first).unwrap();
        let path = day_file(tmp.path(), &first);
        let before = std::fs::read(&path).unwrap();

        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        let err = write_or_cut_back(&mut f, |f| {
            f.write_all(br#"{"profile":"torn","reque"#)?;
            Err(io::Error::from_raw_os_error(28)) // ENOSPC
        })
        .unwrap_err();
        drop(f);
        assert_eq!(err.raw_os_error(), Some(28));
        assert_eq!(std::fs::read(&path).unwrap(), before);

        append(tmp.path(), &second).unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<PollRecord> = text
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines, vec![first, second]);
    }

    #[test]
    fn append_under_a_regular_file_is_an_error() {
        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("not-a-dir");
        std::fs::write(&file, b"x").unwrap();
        let r = PollRecord::new("p", &fetched(Some(b"{}"), Ok(snap())));
        assert!(append(&file.join("polls"), &r).is_err());
    }
}
