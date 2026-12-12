//! session.json, the default store (`[session] session_db = false`): one JSON file holding the
//! newest `max_captures` captures, rewritten whole on every change.
//!
//! **Format** (versioned JSON, [`SESSION_VERSION`]):
//!
//! ```text
//! { "format": "kat-session", "version": 1, "kat_version": "1.5.0",
//!   "saved_at": "2026-11-04T10:31:00Z", "next_capture_id": 42,
//!   "captures": [ <Capture exactly as its serde derive writes it>, ... ] }
//! ```
//!
//! A file that is not a KAT session at all is reported as unreadable and kept as
//! `session.json.bak`. **Writes** are atomic (temp file in the same directory, fsync, rename,
//! directory fsync) with owner-only permissions; an empty session removes the file instead of
//! writing an empty one, unless a session.db is there (see [`write_session_atomic`]).

use std::collections::HashSet;
use std::fs;
use std::io::{self, Write};
use std::path::Path;
use std::sync::mpsc::Sender;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::{
    db, fill_capture_defaults, finish_load, kept_as, remove_if_exists, remove_session_files, LoadedSession,
    Origin, ReadSession, SessionPaths, Startup, SESSION_BACKUP, SESSION_FORMAT,
};
use crate::capture::Capture;

/// Current format version. Older files load; newer files load leniently (unknown fields ignored).
pub const SESSION_VERSION: u32 = 1;

const KAT_VERSION: &str = env!("CARGO_PKG_VERSION");

// ─── Saving ──────────────────────────────────────────────────────────────────

/// One saved state of the session (what goes into the file).
#[derive(Debug, Clone, Serialize)]
pub struct SessionSnapshot {
    pub format: String,
    pub version: u32,
    pub kat_version: String,
    pub saved_at: DateTime<Utc>,
    pub next_capture_id: u32,
    pub captures: Vec<Capture>,
}

/// The newest `max_captures` captures (list order; 0 = no limit).
pub fn newest<T>(captures: &[T], max_captures: usize) -> &[T] {
    if max_captures == 0 || captures.len() <= max_captures {
        captures
    } else {
        &captures[captures.len() - max_captures..]
    }
}

impl SessionSnapshot {
    /// Snapshot of the newest `max_captures` captures (0 = all).
    /// The newest `max_captures` of `captures`, leaving out those `held` back (they wait for
    /// rtl_433: `[rtl433] one_per_device` does not save a device's second capture).
    pub fn new(captures: &[Capture], next_capture_id: u32, max_captures: usize, held: &HashSet<u32>) -> Self {
        let kept: Vec<&Capture> = captures.iter().filter(|c| !held.contains(&c.id)).collect();
        Self {
            format: SESSION_FORMAT.to_string(),
            version: SESSION_VERSION,
            kat_version: KAT_VERSION.to_string(),
            saved_at: Utc::now(),
            next_capture_id,
            captures: newest(&kept, max_captures).iter().map(|&c| c.clone()).collect(),
        }
    }
}

/// Create `path` for writing with owner-only permissions (0600 on Unix), replacing a stale file.
fn create_private(path: &Path) -> io::Result<fs::File> {
    remove_if_exists(path)?;
    let mut opts = fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let file = opts.open(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    Ok(file)
}

/// fsync a directory so a rename inside it is durable (best effort; a no-op off Unix).
fn sync_dir(dir: &Path) {
    #[cfg(unix)]
    if let Ok(d) = fs::File::open(dir) {
        let _ = d.sync_all();
    }
    #[cfg(not(unix))]
    let _ = dir;
}

/// Write the snapshot atomically: temp file (0600) in the same directory, fsync, rename over
/// session.json, fsync the directory. An empty snapshot removes session.json instead, unless a
/// session.db is there: without a session.json the start offers the database's captures (the
/// switch from `session_db = true`), so an empty one is written to say this session has none
/// (all deleted, or the restore declined).
pub fn write_session_atomic(paths: &SessionPaths, snapshot: &SessionSnapshot) -> io::Result<()> {
    if snapshot.captures.is_empty() && !paths.db.exists() {
        return remove_if_exists(&paths.json);
    }
    let dir = paths.json.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(dir)?;
    let file = create_private(&paths.json_tmp)?;
    let mut out = io::BufWriter::new(file);
    let written = serde_json::to_writer(&mut out, snapshot)
        .map_err(io::Error::other)
        .and_then(|()| out.flush())
        .and_then(|()| out.get_ref().sync_all());
    if let Err(e) = written {
        drop(out);
        let _ = fs::remove_file(&paths.json_tmp);
        return Err(e);
    }
    drop(out);
    if let Err(e) = fs::rename(&paths.json_tmp, &paths.json) {
        let _ = fs::remove_file(&paths.json_tmp);
        return Err(e);
    }
    sync_dir(dir);
    Ok(())
}

/// Move session.json to the backup name (replacing an older backup).
pub fn backup_session(paths: &SessionPaths) -> io::Result<()> {
    fs::rename(&paths.json, &paths.json_backup)
}

// ─── Loading ─────────────────────────────────────────────────────────────────

/// A loaded session with nothing to restore and nothing this version failed to read: no prompt,
/// and the file may be replaced. One whose captures this version could not read (a newer KAT's)
/// must be kept instead.
pub fn nothing_to_restore(s: &LoadedSession) -> bool {
    s.captures.is_empty() && s.skipped == 0 && s.version <= SESSION_VERSION
}

/// Result of [`load_session`].
#[derive(Debug)]
pub enum SessionLoad {
    /// No session file.
    Missing,
    Loaded(LoadedSession),
    /// The file exists but is not a readable KAT session (the message says why).
    Unreadable(String),
}

/// Fast path: a well-formed file (everything KAT itself writes) parses straight into captures.
#[derive(Deserialize)]
struct SessionFileTyped {
    format: String,
    #[serde(default)]
    version: Option<u32>,
    #[serde(default)]
    kat_version: Option<String>,
    #[serde(default)]
    saved_at: Option<DateTime<Utc>>,
    #[serde(default)]
    next_capture_id: Option<u32>,
    captures: Vec<Capture>,
}

/// Lenient path: every capture is checked on its own.
#[derive(Deserialize)]
struct SessionFileIn {
    #[serde(default)]
    format: Option<String>,
    #[serde(default)]
    version: Option<u32>,
    #[serde(default)]
    kat_version: Option<String>,
    #[serde(default)]
    saved_at: Option<serde_json::Value>,
    #[serde(default)]
    next_capture_id: Option<u32>,
    #[serde(default)]
    captures: Option<Vec<serde_json::Value>>,
}

/// Parse a session file's contents: the typed fast path first, then (for older, newer or damaged
/// files) the lenient path that fills defaults and skips captures that still do not parse.
pub fn parse_session(json: &str) -> Result<LoadedSession, String> {
    if let Ok(f) = serde_json::from_str::<SessionFileTyped>(json) {
        if f.format == SESSION_FORMAT {
            return Ok(finish_load(ReadSession {
                origin: Origin::JsonFile,
                version: f.version,
                kat_version: f.kat_version,
                saved_at: f.saved_at,
                next_capture_id: f.next_capture_id,
                captures: f.captures,
                skipped: 0,
            }));
        }
    }
    let file: SessionFileIn =
        serde_json::from_str(json).map_err(|e| format!("not a KAT session file ({})", e))?;
    if let Some(format) = &file.format {
        if format != SESSION_FORMAT {
            return Err(format!("format is {:?}, not {:?}", format, SESSION_FORMAT));
        }
    } else if file.captures.is_none() {
        return Err("no \"format\" and no \"captures\": not a KAT session".to_string());
    }
    let saved_at = file
        .saved_at
        .as_ref()
        .and_then(|v| v.as_str())
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.with_timezone(&Utc));
    let fallback_time = saved_at.unwrap_or_else(Utc::now);

    let mut captures = Vec::new();
    let mut skipped = 0usize;
    for value in file.captures.unwrap_or_default() {
        let serde_json::Value::Object(mut obj) = value else {
            skipped += 1;
            continue;
        };
        fill_capture_defaults(&mut obj, fallback_time);
        match serde_json::from_value::<Capture>(serde_json::Value::Object(obj)) {
            Ok(c) => captures.push(c),
            Err(e) => {
                tracing::warn!("Session: skipping unreadable capture: {}", e);
                skipped += 1;
            }
        }
    }
    Ok(finish_load(ReadSession {
        origin: Origin::JsonFile,
        version: file.version,
        kat_version: file.kat_version,
        saved_at,
        next_capture_id: file.next_capture_id,
        captures,
        skipped,
    }))
}

/// Read the session file at `path`.
pub fn load_session(path: &Path) -> SessionLoad {
    match fs::read_to_string(path) {
        Ok(text) => match parse_session(&text) {
            Ok(session) => SessionLoad::Loaded(session),
            Err(e) => SessionLoad::Unreadable(e),
        },
        Err(e) if e.kind() == io::ErrorKind::NotFound => SessionLoad::Missing,
        Err(e) => SessionLoad::Unreadable(e.to_string()),
    }
}

/// What to say about a session.json that holds no capture this KAT can read.
pub(super) fn unreadable_message(s: &LoadedSession) -> String {
    let what = match s.skipped {
        0 => "nothing this KAT can read".to_string(),
        n => format!("{n} capture(s) this KAT cannot read"),
    };
    format!(
        "The saved session holds {what} (written by KAT {}, format v{})",
        s.kat_version.as_deref().unwrap_or("?"),
        s.version
    )
}

// ─── Startup ─────────────────────────────────────────────────────────────────

/// Read session.json at startup. One this KAT cannot read is kept as session.json.bak (the next
/// save would replace it); one with captures it could not read is copied there before the first
/// save drops them. Without a session.json, the newest captures of a session.db are offered
/// ([`offer_database`]).
pub fn startup(paths: &SessionPaths, max_captures: usize) -> Startup {
    let mut out = Startup { writable: true, ..Startup::default() };
    match load_session(&paths.json) {
        SessionLoad::Missing => offer_database(paths, max_captures, &mut out),
        // Nothing this version could not read: nothing to restore.
        SessionLoad::Loaded(s) if nothing_to_restore(&s) => {}
        // Not one capture this version can read (a newer KAT's file): kept, or the save on exit
        // would replace it with an empty session.
        SessionLoad::Loaded(s) if s.captures.is_empty() => {
            tracing::warn!("Saved session v{}: none of its {} capture(s) readable here", s.version, s.skipped);
            let kept = kept_as(backup_session(paths), SESSION_BACKUP);
            out.report(format!("{}{kept}", unreadable_message(&s)));
        }
        SessionLoad::Loaded(s) => {
            tracing::info!(
                "Saved session: {} capture(s), format v{}, written by KAT {}",
                s.captures.len(),
                s.version,
                s.kat_version.as_deref().unwrap_or("?")
            );
            if s.skipped > 0 || s.version > SESSION_VERSION {
                // The next autosave rewrites the file without what this version could not read;
                // keep the original.
                tracing::warn!(
                    "Saved session v{}: {} unreadable capture(s); keeping a copy as {}",
                    s.version,
                    s.skipped,
                    SESSION_BACKUP
                );
                if let Err(e) = fs::copy(&paths.json, &paths.json_backup) {
                    out.report(format!(
                        "Could not copy the saved session to {SESSION_BACKUP} ({e}): its {} unreadable capture(s) are dropped by the next save",
                        s.skipped
                    ));
                }
            }
            out.restore = Some(s.newest(max_captures));
        }
        SessionLoad::Unreadable(why) => {
            let kept = kept_as(backup_session(paths), SESSION_BACKUP);
            out.report(format!("Saved session unreadable ({why}){kept}"));
        }
    }
    out
}

/// No session.json: the newest captures of a session.db (saved with `session_db = true`) are
/// offered, so switching back loses nothing. The database is only read. Once this run saves (an
/// empty session too, see [`write_session_atomic`]) there is a session.json, and they are not
/// offered again.
fn offer_database(paths: &SessionPaths, max_captures: usize, out: &mut Startup) {
    match db::newest(paths, max_captures) {
        Ok(Some(s)) => {
            out.info = Some("No session.json: offering the captures saved in session.db (left as it is)".to_string());
            out.restore = Some(s);
        }
        Ok(None) => {}
        Err(e) => out.report(format!("Could not read session.db ({e}); it is left as it is")),
    }
}

// ─── Background writer ───────────────────────────────────────────────────────

/// Work for the writer thread.
#[derive(Debug)]
pub enum Job {
    /// Write this snapshot (an empty one removes session.json).
    Save(SessionSnapshot),
    /// Delete every file that holds saved captures ([`remove_session_files`]).
    Clear,
}

/// Run the jobs queued since the last run, coalesced: the last `Clear` (a clear is never dropped),
/// then the newest `Save` after it.
pub(super) fn run_jobs(paths: &SessionPaths, jobs: Vec<Job>, errors: &Sender<String>) {
    let last_clear = jobs.iter().rposition(|j| matches!(j, Job::Clear));
    let last_save = jobs.iter().rposition(|j| matches!(j, Job::Save(_)));
    if last_clear.is_some() {
        if let Err(e) = remove_session_files(paths) {
            let _ = errors.send(format!("could not delete the saved session: {}", e));
        }
    }
    if let Some(i) = last_save.filter(|&i| last_clear.is_none_or(|c| i > c)) {
        if let Some(Job::Save(snapshot)) = jobs.into_iter().nth(i) {
            if let Err(e) = write_session_atomic(paths, &snapshot) {
                let _ = errors.send(format!("session autosave failed: {}", e));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::test_support::*;
    use super::super::{SessionWriter, Store};
    use super::*;
    use crate::capture::{CaptureStatus, RfModulation, StoredLevelDuration};
    use std::time::Instant;

    #[test]
    fn round_trip_preserves_every_field() {
        let dir = temp_dir("roundtrip");
        let paths = SessionPaths::in_dir(&dir);
        let mut unknown = Capture::from_pairs(9, 315_000_000, vec![StoredLevelDuration { level: true, duration_us: 1 }]);
        unknown.received_rf = Some(RfModulation::Both);
        unknown.rtl433 = Some(sensor_outcome());
        let mut decoded = full_capture(4);
        decoded.status = CaptureStatus::Decoded;
        decoded.received_rf = Some(RfModulation::AM);
        decoded.data_extra = None;
        let captures = vec![full_capture(3), decoded, unknown];
        let snap = SessionSnapshot::new(&captures, 17, 0, &HashSet::new());
        write_session_atomic(&paths, &snap).unwrap();
        assert!(!paths.json_tmp.exists(), "temp file must be renamed away");

        let SessionLoad::Loaded(loaded) = load_session(&paths.json) else { panic!("load") };
        assert_eq!(loaded.version, SESSION_VERSION);
        assert_eq!(loaded.origin, Origin::JsonFile);
        assert_eq!(loaded.kat_version.as_deref(), Some(KAT_VERSION));
        assert_eq!(loaded.next_capture_id, 17);
        assert_eq!(loaded.skipped, 0);
        assert!(loaded.saved_at.is_some());
        assert_eq!(loaded.captures.len(), 3);
        // Serde's own view of every field (including any field added to Capture later) is equal.
        for (a, b) in captures.iter().zip(&loaded.captures) {
            assert_eq!(as_json(a), as_json(b));
        }
        let c = &loaded.captures[0];
        assert_eq!(c.raw_pairs.len(), 50);
        assert_eq!(c.raw_pairs[49].duration_us, 250 + 49 * 7);
        assert_eq!(c.data_extra, Some(0xFEDC_BA98_7654_3210));
        assert_eq!(c.received_rf, Some(RfModulation::FM));
        assert_eq!(c.status, CaptureStatus::EncoderCapable);
        assert_eq!(c.timestamp, captures[0].timestamp);
        assert_eq!(c.command.as_deref(), Some("Lock"));
        assert_eq!(c.radio.as_deref(), Some("HackRF"));
        assert_eq!(c.measured, captures[0].measured);
        assert!(c.measured.is_some_and(|m| m.deviation_hz == Some(47_600.0) && m.both_paths));
        // A capture without a measurement (a file, a Flipper) does not grow the key.
        assert!(as_json(&captures[2]).get("measured").is_none());
        // rtl_433's outcome is kept, and a capture it never ran on has no key for it.
        assert_eq!(loaded.captures[2].rtl433, Some(sensor_outcome()));
        assert!(as_json(&captures[0]).get("rtl433").is_none());
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn session_file_is_owner_only_and_replaces_atomically() {
        use std::os::unix::fs::PermissionsExt;
        let dir = temp_dir("perms");
        let paths = SessionPaths::in_dir(&dir);
        // A pre-existing world-readable file and a stale temp file are both replaced.
        fs::write(&paths.json, "old").unwrap();
        fs::set_permissions(&paths.json, fs::Permissions::from_mode(0o644)).unwrap();
        fs::write(&paths.json_tmp, "stale").unwrap();
        write_session_atomic(&paths, &SessionSnapshot::new(&[full_capture(1)], 2, 0, &HashSet::new())).unwrap();
        let mode = fs::metadata(&paths.json).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        assert!(!paths.json_tmp.exists());
        assert!(matches!(load_session(&paths.json), SessionLoad::Loaded(s) if s.captures.len() == 1));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_empty_session_removes_the_file() {
        let dir = temp_dir("empty");
        let paths = SessionPaths::in_dir(&dir);
        write_session_atomic(&paths, &SessionSnapshot::new(&[full_capture(1)], 2, 0, &HashSet::new())).unwrap();
        assert!(paths.json.exists());
        write_session_atomic(&paths, &SessionSnapshot::new(&[], 2, 0, &HashSet::new())).unwrap();
        assert!(!paths.json.exists());
        assert!(matches!(load_session(&paths.json), SessionLoad::Missing));
        write_session_atomic(&paths, &SessionSnapshot::new(&[full_capture(1)], 2, 0, &HashSet::new())).unwrap();
        backup_session(&paths).unwrap();
        assert!(paths.json_backup.exists() && !paths.json.exists());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn old_versions_and_missing_fields_load() {
        // A version-0 style file: no format/version/next_capture_id, captures without any of the
        // optional fields, one without raw_pairs/crc_valid/status/id.
        let json = r#"{
            "captures": [
                {"id": 5, "timestamp": "2025-01-02T03:04:05Z", "frequency": 433920000,
                 "protocol": "Kia V1", "serial": 1234, "button": 1, "counter": 7, "crc_valid": true,
                 "data": 99, "data_count_bit": 57, "raw_pairs": [{"level": true, "duration_us": 800}],
                 "status": "EncoderCapable"},
                {"frequency": 315000000, "protocol": "PSA2", "data": 42, "data_count_bit": 80}
            ]
        }"#;
        let s = parse_session(json).unwrap();
        assert_eq!(s.version, 0);
        assert_eq!(s.skipped, 0);
        assert_eq!(s.captures.len(), 2);
        let a = &s.captures[0];
        assert_eq!((a.id, a.counter, a.status), (5, Some(7), CaptureStatus::EncoderCapable));
        assert!(a.data_extra.is_none() && a.received_rf.is_none() && a.year.is_none() && a.source_file.is_none());
        let b = &s.captures[1];
        assert_eq!(b.id, 6, "missing id renumbered after the highest");
        assert_eq!(b.status, CaptureStatus::Decoded);
        assert!(b.raw_pairs.is_empty() && !b.crc_valid && b.serial.is_none());
        assert_eq!(s.next_capture_id, 7);

        // A newer version with unknown fields still loads.
        let newer = r#"{"format": "kat-session", "version": 99, "next_capture_id": 3, "future": [1, 2],
            "captures": [{"id": 1, "timestamp": "2026-01-01T00:00:00Z", "frequency": 433920000,
            "protocol": null, "serial": null, "button": null, "counter": null, "crc_valid": false,
            "data": 0, "data_count_bit": 0, "raw_pairs": [], "status": "Unknown",
            "tx_profile": {"deviation_hz": 47600}}]}"#;
        let s = parse_session(newer).unwrap();
        assert_eq!((s.version, s.captures.len(), s.next_capture_id), (99, 1, 3));
        assert!(!nothing_to_restore(&s));

        // Nothing at all this version can read (a newer capture form): kept, not replaced by an
        // empty session (it used to count as "nothing to restore", and the exit save erased it).
        let unreadable = r#"{"format": "kat-session", "version": 2, "next_capture_id": 3,
            "captures": [{"id": 1, "status": {"Future": 1}}, {"id": 2, "timestamp": 7}]}"#;
        let s = parse_session(unreadable).unwrap();
        assert!(s.captures.is_empty() && s.skipped == 2, "{} parsed, {} skipped", s.captures.len(), s.skipped);
        assert!(!nothing_to_restore(&s));
        let empty = r#"{"format": "kat-session", "version": 1, "next_capture_id": 1, "captures": []}"#;
        assert!(nothing_to_restore(&parse_session(empty).unwrap()));
    }

    #[test]
    fn corrupt_files_are_reported_not_fatal() {
        let dir = temp_dir("corrupt");
        let paths = SessionPaths::in_dir(&dir);
        for bad in [
            "",
            "garbage \u{0}\u{1}",
            "{\"format\": \"kat-session\", \"captures\": [",
            "[1, 2, 3]",
            "{\"format\": \"kat-fob\", \"version\": \"2.0\"}",
            "{\"hello\": 1}",
        ] {
            fs::write(&paths.json, bad).unwrap();
            assert!(matches!(load_session(&paths.json), SessionLoad::Unreadable(_)), "{bad:?}");
        }
        // Bad bytes that are not UTF-8.
        fs::write(&paths.json, [0xFFu8, 0xFE, 0x00, 0x7B]).unwrap();
        assert!(matches!(load_session(&paths.json), SessionLoad::Unreadable(_)));
        // One broken capture among good ones: the rest load, the broken one is counted.
        let mut v: serde_json::Value = serde_json::from_str(&session_json(&[full_capture(1), full_capture(2)], 3)).unwrap();
        v["captures"].as_array_mut().unwrap().push(serde_json::json!({"id": 9, "status": "Bogus", "frequency": 1}));
        v["captures"].as_array_mut().unwrap().push(serde_json::json!("not an object"));
        v["captures"][0]["frequency"] = serde_json::Value::Null; // no frequency → skipped
        let s = parse_session(&v.to_string()).unwrap();
        assert_eq!((s.captures.len(), s.skipped), (1, 3));
        assert_eq!(s.captures[0].id, 2);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn duplicate_ids_are_renumbered() {
        let s = parse_session(&session_json(&[full_capture(4), full_capture(4), full_capture(2)], 1)).unwrap();
        assert_eq!(ids(&s.captures), vec![4, 5, 2]);
        assert_eq!(s.next_capture_id, 6);
    }

    /// A capture held back (it waits for rtl_433) is not written; the newest `max_captures` are
    /// counted without it.
    #[test]
    fn a_held_capture_is_left_out_of_the_file() {
        let captures: Vec<Capture> = (1..=5).map(full_capture).collect();
        assert_eq!(ids(&SessionSnapshot::new(&captures, 6, 3, &HashSet::from([5])).captures), vec![2, 3, 4]);
        assert_eq!(ids(&SessionSnapshot::new(&captures, 6, 0, &HashSet::from([2, 4])).captures), vec![1, 3, 5]);
    }

    #[test]
    fn max_captures_keeps_the_newest_on_save_and_restore() {
        let captures: Vec<Capture> = (1..=5).map(full_capture).collect();
        let snap = SessionSnapshot::new(&captures, 6, 3, &HashSet::new());
        assert_eq!(ids(&snap.captures), vec![3, 4, 5]);
        assert_eq!(SessionSnapshot::new(&captures, 6, 0, &HashSet::new()).captures.len(), 5);

        let dir = temp_dir("max");
        let paths = SessionPaths::in_dir(&dir);
        write_session_atomic(&paths, &SessionSnapshot::new(&captures, 6, 0, &HashSet::new())).unwrap();
        let loaded = startup(&paths, 2).restore.expect("offered");
        assert_eq!((ids(&loaded.captures), loaded.total), (vec![4, 5], 5));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn startup_keeps_what_it_cannot_read() {
        let dir = temp_dir("startbad");
        let paths = SessionPaths::in_dir(&dir);
        // Not a session at all: moved aside, nothing offered.
        fs::write(&paths.json, "garbage").unwrap();
        let start = startup(&paths, 100);
        assert!(start.restore.is_none() && start.writable);
        assert!(start.error.unwrap_or_default().contains("kept as session.json.bak"));
        assert!(paths.json_backup.exists() && !paths.json.exists());

        // One capture this KAT cannot read beside a good one: offered, and the file copied aside.
        let mut v: serde_json::Value = serde_json::from_str(&session_json(&[full_capture(1)], 2)).unwrap();
        v["captures"].as_array_mut().unwrap().push(serde_json::json!({"id": 9, "status": "Bogus", "frequency": 1}));
        fs::write(&paths.json, v.to_string()).unwrap();
        fs::remove_file(&paths.json_backup).unwrap();
        let start = startup(&paths, 100);
        assert_eq!(ids(&start.restore.expect("offered").captures), vec![1]);
        assert!(paths.json.exists() && paths.json_backup.exists());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_captures_of_session_db_are_offered_once_and_read_only() {
        let dir = temp_dir("offer");
        let paths = SessionPaths::in_dir(&dir);
        let mut w = SessionWriter::spawn(paths.clone(), &settings(Store::Sqlite));
        w.finish(Some((&[full_capture(1), full_capture(2)], 3)));
        let before = fs::read(&paths.db).unwrap();

        // No session.json: offered, and the database is not changed by reading it (SQLite may
        // leave its journal files beside it, owner-only like the database).
        let start = startup(&paths, 1);
        let loaded = start.restore.expect("offered from session.db");
        assert_eq!((ids(&loaded.captures), loaded.total, loaded.origin), (vec![2], 2, Origin::Database));
        assert!(before == fs::read(&paths.db).unwrap(), "session.db unchanged");
        #[cfg(unix)]
        for journal in db::with_journals(&paths.db).iter().filter(|p| p.exists()) {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(fs::metadata(journal).unwrap().permissions().mode() & 0o777, 0o600, "{journal:?}");
        }

        // Declined (or every capture deleted): the empty session is written, not removed, so the
        // next start does not offer them again.
        let mut w = SessionWriter::spawn(paths.clone(), &settings(Store::Json));
        w.finish(Some((&[], 3)));
        assert!(matches!(load_session(&paths.json), SessionLoad::Loaded(s) if s.captures.is_empty()));
        let again = startup(&paths, 100);
        assert!(again.restore.is_none() && again.info.is_none() && again.error.is_none());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn writer_thread_saves_coalesces_and_clears_in_order() {
        let dir = temp_dir("writer");
        let paths = SessionPaths::in_dir(&dir);
        let json = settings(Store::Json);
        let mut w = SessionWriter::spawn(paths.clone(), &json);
        for n in 1..=5 {
            let captures: Vec<Capture> = (1..=n).map(full_capture).collect();
            w.save(&captures, n + 1, &HashSet::new());
        }
        w.finish(None);
        let SessionLoad::Loaded(s) = load_session(&paths.json) else { panic!("saved") };
        assert_eq!(s.captures.len(), 5, "the newest snapshot wins");
        assert!(w.poll_errors().is_empty());

        // A clear queued after a save deletes everything; a save after the clear is written.
        fs::write(&paths.json_backup, "old").unwrap();
        let mut w = SessionWriter::spawn(paths.clone(), &json);
        w.save(&[full_capture(1)], 2, &HashSet::new());
        w.clear();
        w.finish(None);
        assert!(!super::super::session_files_exist(&paths));
        let mut w = SessionWriter::spawn(paths.clone(), &json);
        w.clear();
        w.finish(Some((&[full_capture(7)], 8)));
        assert!(matches!(load_session(&paths.json), SessionLoad::Loaded(s) if s.captures[0].id == 7));
        drop(w);

        // Write errors are reported, not fatal: session.json's path is a directory.
        fs::remove_file(&paths.json).unwrap();
        fs::create_dir_all(paths.json.join("inner")).unwrap();
        let mut w = SessionWriter::spawn(paths.clone(), &json);
        w.finish(Some((&[full_capture(1)], 2)));
        assert_eq!(w.poll_errors().len(), 1);
        let _ = fs::remove_dir_all(&dir);
    }

    /// Diagnostic: load time of a worst-case session (100 captures × 4096 pairs).
    /// `cargo test session_load_time -- --ignored --nocapture` (add `--release` for release numbers)
    #[test]
    #[ignore]
    fn session_load_time() {
        let captures: Vec<Capture> = (1..=100)
            .map(|id| {
                let mut c = full_capture(id);
                c.raw_pairs = (0..4096u32)
                    .map(|i| StoredLevelDuration { level: i % 2 == 0, duration_us: 200 + (i * 37) % 900 })
                    .collect();
                c
            })
            .collect();
        let dir = temp_dir("loadtime");
        let paths = SessionPaths::in_dir(&dir);
        let t = Instant::now();
        write_session_atomic(&paths, &SessionSnapshot::new(&captures, 101, 0, &HashSet::new())).unwrap();
        let write = t.elapsed();
        let size = fs::metadata(&paths.json).unwrap().len();
        let t = Instant::now();
        let SessionLoad::Loaded(s) = load_session(&paths.json) else { panic!() };
        let load = t.elapsed();
        eprintln!("size {size} bytes, write {write:?}, load {load:?}, {} captures", s.captures.len());
        let _ = fs::remove_dir_all(&dir);
    }
}
