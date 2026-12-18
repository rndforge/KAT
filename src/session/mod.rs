//! Saved session: every capture autosaved in KAT's config directory and offered for restore at the
//! next start, so quitting does not lose what was not exported.
//!
//! Two stores (config `[session] session_db`):
//!
//! - **session.json** ([`json`], the default): one JSON file holding the newest `max_captures`
//!   captures, rewritten whole on every change.
//! - **session.db** ([`db`], `session_db = true`): a SQLite database with one row per capture; a
//!   change writes only the captures that are new or changed. It keeps the newest `session_keep`
//!   captures, and the start offers the newest `max_captures` of them.
//!
//! Switching loses nothing: with session.db a session.json is moved in at the start (a capture
//! already in the database updates its row, [`db::SessionDb::import`]) and kept as
//! `session.json.migrated`; with session.json and no such file, the start offers the newest
//! captures of session.db (read, not changed) once.
//!
//! Both keep every field through `Capture`'s own serde derive, so a field added to `Capture` later is
//! saved without a second schema. Loading is lenient: unknown fields are ignored, missing optional
//! fields take their defaults, a few required fields get safe defaults ([`fill_capture_defaults`]),
//! and a capture that still fails to parse is skipped and counted. Both write on a background
//! thread ([`SessionWriter`]), owner-only (0600: captures hold rolling codes). [`Autosave`] +
//! [`fingerprint`] decide when a write is due (state changed, at most once per interval); the app
//! also saves once more on exit.

pub mod db;
pub mod json;

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};

use crate::capture::Capture;

/// session.json's file name inside the config directory.
pub const SESSION_FILE: &str = "session.json";
/// Where a declined or unreadable session.json is kept (one generation).
pub const SESSION_BACKUP: &str = "session.json.bak";
/// What session.json is renamed to once its captures are in session.db.
pub const SESSION_MIGRATED: &str = "session.json.migrated";
/// session.db's file name inside the config directory.
pub const SESSION_DB: &str = "session.db";
/// Where an unreadable session.db is kept (one generation).
pub const SESSION_DB_BACKUP: &str = "session.db.bak";
/// session.json's `format` field and session.db's `format` entry.
pub const SESSION_FORMAT: &str = "kat-session";
/// Minimum time between two autosaves.
pub const AUTOSAVE_INTERVAL: Duration = Duration::from_secs(1);

/// Where the session is saved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Store {
    /// session.json (`session_db = false`, the default).
    Json,
    /// session.db (`session_db = true`).
    Sqlite,
}

/// The session settings of config.ini.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionSettings {
    pub store: Store,
    /// session.json: the captures it keeps; session.db: the captures the start offers. 0 = all.
    pub max_captures: usize,
    /// session.db: the captures it keeps (0 = all).
    pub keep: usize,
    /// session.db: read rtl_433's messages of the captures the start does not offer
    /// ([LoadedSession::unrestored_rtl433]; for `[rtl433] one_per_device`).
    pub rtl433_devices: bool,
}

impl SessionSettings {
    /// How many captures the saved session keeps, and the config key that says so (0 = all).
    pub fn saved_limit(&self) -> (usize, &'static str) {
        match self.store {
            Store::Json => (self.max_captures, "max_captures"),
            Store::Sqlite => (self.keep, "session_keep"),
        }
    }
}

/// Paths of the session files inside `config_dir`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionPaths {
    pub json: PathBuf,
    /// This process's own temp file for writing session.json: with one fixed name, a second KAT (a
    /// TUI and a `kat --iq`) removed the first one's temp file mid-write, and a half-written file
    /// could become session.json.
    pub json_tmp: PathBuf,
    pub json_backup: PathBuf,
    pub json_migrated: PathBuf,
    pub db: PathBuf,
    pub db_backup: PathBuf,
}

impl SessionPaths {
    pub fn in_dir(config_dir: &Path) -> Self {
        Self {
            json: config_dir.join(SESSION_FILE),
            json_tmp: config_dir.join(format!("{}.tmp.{}", SESSION_FILE, std::process::id())),
            json_backup: config_dir.join(SESSION_BACKUP),
            json_migrated: config_dir.join(SESSION_MIGRATED),
            db: config_dir.join(SESSION_DB),
            db_backup: config_dir.join(SESSION_DB_BACKUP),
        }
    }
}

// ─── Files ───────────────────────────────────────────────────────────────────

fn remove_if_exists(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Delete every file that holds saved captures (`:clear`): session.json with its backup, the
/// moved-in copies (`session.json.migrated`, `.migrated.<n>`) and the temp files (this process's and
/// any other left beside it: `session.json.tmp` of an older KAT, `.tmp.<pid>` of one killed
/// mid-write), and session.db with its journals and its backup.
pub fn remove_session_files(paths: &SessionPaths) -> io::Result<()> {
    for path in [&paths.json, &paths.json_tmp, &paths.json_backup, &paths.json_migrated] {
        remove_if_exists(path)?;
    }
    for path in db::with_journals(&paths.db).iter().chain(&db::with_journals(&paths.db_backup)) {
        remove_if_exists(path)?;
    }
    if let Some(dir) = paths.json.parent() {
        let tmp = format!("{SESSION_FILE}.tmp");
        // `<base>` or `<base>.<digits>`.
        let numbered = |name: &str, base: &str| {
            name == base
                || name
                    .strip_prefix(base)
                    .and_then(|r| r.strip_prefix('.'))
                    .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
        };
        for entry in fs::read_dir(dir).into_iter().flatten().flatten() {
            let ours = entry
                .file_name()
                .to_str()
                .is_some_and(|name| numbered(name, &tmp) || numbered(name, SESSION_MIGRATED));
            if ours {
                remove_if_exists(&entry.path())?;
            }
        }
    }
    Ok(())
}

/// True if any file that holds saved captures exists (what `:clear` deletes).
pub fn session_files_exist(paths: &SessionPaths) -> bool {
    [&paths.json, &paths.json_backup, &paths.json_migrated, &paths.db, &paths.db_backup]
        .iter()
        .any(|p| p.exists())
}

// ─── Loading ─────────────────────────────────────────────────────────────────

/// Where a loaded session comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    JsonFile,
    Database,
}

/// A loaded capture's row in session.db.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoredRow {
    /// The row's key.
    pub key: i64,
    /// The capture's id as the row holds it (the loaded capture's may be renumbered).
    pub id: u32,
}

/// A session read from disk.
#[derive(Debug, Clone)]
pub struct LoadedSession {
    pub origin: Origin,
    /// Format version: session.json's `version` field (0 when absent), session.db's schema version.
    pub version: u32,
    pub kat_version: Option<String>,
    pub saved_at: Option<DateTime<Utc>>,
    /// At least one more than the highest capture id.
    pub next_capture_id: u32,
    /// The captures to restore, oldest first, ids unique and non-zero.
    pub captures: Vec<Capture>,
    /// Captures that could not be parsed and were skipped.
    pub skipped: usize,
    /// The rows of `captures` in session.db (same order); empty for a session.json.
    pub rows: Vec<StoredRow>,
    /// Captures saved in all, also those not to be restored (beyond `max_captures`).
    pub total: usize,
    /// rtl_433's messages of the session.db captures not offered (older than the newest
    /// `max_captures`): with `[rtl433] one_per_device` their devices have their capture there.
    /// Empty for a session.json, which offers all it holds.
    pub unrestored_rtl433: Vec<crate::classify::rtl433::Message>,
}

impl LoadedSession {
    /// Only the newest `max_captures` captures (0 = all) are restored; `total` keeps the count.
    fn newest(mut self, max_captures: usize) -> Self {
        self.total = self.total.max(self.captures.len());
        if max_captures > 0 && self.captures.len() > max_captures {
            let cut = self.captures.len() - max_captures;
            self.captures.drain(..cut);
            // INVARIANT: `rows` is empty or one per capture (see the field), so the same cut fits.
            if !self.rows.is_empty() {
                self.rows.drain(..cut.min(self.rows.len()));
            }
        }
        self
    }
}

/// Give a capture object safe defaults for fields older or hand-edited files may lack:
/// `raw_pairs` [], `crc_valid` false, `data` 0, `data_count_bit` 0, `status` (Decoded with a
/// protocol, else Unknown), `id` 0 (renumbered later), `timestamp` the session's save time.
/// `frequency` gets no default (a wrong one would transmit on the wrong band): without it the
/// capture is skipped.
pub fn fill_capture_defaults(obj: &mut serde_json::Map<String, serde_json::Value>, saved_at: DateTime<Utc>) {
    use serde_json::Value;
    let has_protocol = obj.get("protocol").is_some_and(|p| p.is_string());
    let defaults: [(&str, Value); 7] = [
        ("id", Value::from(0u32)),
        ("timestamp", Value::String(saved_at.to_rfc3339())),
        ("raw_pairs", Value::Array(Vec::new())),
        ("crc_valid", Value::Bool(false)),
        ("data", Value::from(0u64)),
        ("data_count_bit", Value::from(0u64)),
        ("status", Value::String(if has_protocol { "Decoded" } else { "Unknown" }.to_string())),
    ];
    for (key, value) in defaults {
        obj.entry(key.to_string()).or_insert(value);
    }
}

/// What a store read, before ids are checked.
struct ReadSession {
    origin: Origin,
    version: Option<u32>,
    kat_version: Option<String>,
    saved_at: Option<DateTime<Utc>>,
    next_capture_id: Option<u32>,
    captures: Vec<Capture>,
    skipped: usize,
}

/// Make ids unique and non-zero (the UI and every command address captures by id) and compute
/// the next free id.
fn finish_load(read: ReadSession) -> LoadedSession {
    let ReadSession { origin, version, kat_version, saved_at, next_capture_id, mut captures, skipped } = read;
    let mut next = captures.iter().map(|c| c.id).max().unwrap_or(0).saturating_add(1);
    next = next.max(next_capture_id.unwrap_or(1)).max(1);
    let mut seen = HashSet::new();
    for c in &mut captures {
        if c.id == 0 || !seen.insert(c.id) {
            c.id = next;
            seen.insert(next);
            next = next.saturating_add(1);
        }
    }
    let total = captures.len();
    LoadedSession {
        origin,
        version: version.unwrap_or(0),
        kat_version,
        saved_at,
        next_capture_id: next,
        captures,
        skipped,
        rows: Vec::new(),
        total,
        unrestored_rtl433: Vec::new(),
    }
}

// ─── Startup ─────────────────────────────────────────────────────────────────

/// What the saved session holds at startup, and what to tell the user about it ([`startup`]).
#[derive(Debug, Default)]
pub struct Startup {
    /// Captures to offer for restore: the newest `max_captures`.
    pub restore: Option<LoadedSession>,
    /// Whether this run may write the store (not a newer KAT's session.db, nor while a session.json
    /// could not be moved into it).
    pub writable: bool,
    /// Problems, for the status bar's error line ([`Startup::report`]).
    pub error: Option<String>,
    /// News, for the status line.
    pub info: Option<String>,
}

impl Startup {
    /// Add a problem to the error line (one start can meet several: a session.json kept aside and a
    /// database that could not be opened).
    pub fn report(&mut self, problem: String) {
        tracing::warn!("{problem}");
        self.error = Some(match self.error.take() {
            Some(earlier) => format!("{earlier} · {problem}"),
            None => problem,
        });
    }
}

/// What became of a file moved aside, for a message: "; kept as <name>", or why it could not be.
pub(crate) fn kept_as(moved: io::Result<()>, name: &str) -> String {
    match moved {
        Ok(()) => format!("; kept as {name}"),
        Err(e) => format!("; could not keep it as {name} ({e})"),
    }
}

/// Read the saved session at startup from the store the settings name.
pub fn startup(paths: &SessionPaths, settings: &SessionSettings) -> Startup {
    match settings.store {
        Store::Json => json::startup(paths, settings.max_captures),
        Store::Sqlite => db::startup(paths, settings.max_captures, settings.keep, settings.rtl433_devices),
    }
}

/// 'n' at the restore prompt: what happens to the offered session, as the status line says it. A
/// session.json in its own store is kept as session.json.bak (one generation; the next decline
/// replaces it), as KAT always did; captures in session.db stay where they are.
pub fn decline(paths: &SessionPaths, store: Store, origin: Origin) -> Result<&'static str, String> {
    if store == Store::Json && origin == Origin::JsonFile {
        json::backup_session(paths).map_err(|e| format!("Could not keep the old session: {e}"))?;
        return Ok("New session started (previous one kept as session.json.bak)");
    }
    Ok("New session started (the saved captures are kept)")
}

/// The restore prompt's hint for 'n' (see [`decline`]).
pub fn decline_hint(store: Store, origin: Origin) -> &'static str {
    if store == Store::Json && origin == Origin::JsonFile {
        "n starts fresh; the old session is kept as session.json.bak"
    } else {
        "n starts fresh; the saved captures are kept"
    }
}

/// Add a loaded session's captures to `captures`, renumbering any id that is already taken (and
/// the restored captures' references to it: rtl_433's [crate::classify::rules::Verdict::CopyOf]),
/// and move `next_capture_id` past every id. Returns how many captures were added (the last ones
/// of `captures`).
pub fn restore_into(captures: &mut Vec<Capture>, next_capture_id: &mut u32, session: LoadedSession) -> usize {
    // An id issued this run (below `next_capture_id`) is taken even when its capture is gone
    // (deleted, or dropped by rtl_433's one_per_device): rtl_433's job and the undo know captures by
    // id, so a restored capture under that id would be mistaken for it.
    let mut taken: HashSet<u32> = captures.iter().map(|c| c.id).chain(1..*next_capture_id).collect();
    let mut next = (*next_capture_id)
        .max(session.next_capture_id)
        .max(captures.iter().chain(&session.captures).map(|c| c.id).max().unwrap_or(0).saturating_add(1))
        .max(1);
    let mut added = 0;
    let mut renumbered = HashMap::new();
    for mut c in session.captures {
        if !taken.insert(c.id) {
            renumbered.insert(c.id, next);
            c.id = next;
            taken.insert(next);
            next = next.saturating_add(1);
        }
        captures.push(c);
        added += 1;
    }
    let first = captures.len() - added;
    for outcome in captures[first..].iter_mut().filter_map(|c| c.rtl433.as_mut()) {
        if let Some(crate::classify::rules::Verdict::CopyOf(id)) = &mut outcome.hidden {
            if let Some(&new) = renumbered.get(id) {
                *id = new;
            }
        }
    }
    *next_capture_id = next;
    added
}

// ─── Autosave bookkeeping ────────────────────────────────────────────────────

/// Cheap fingerprint of one capture: every field KAT changes after the capture is added (decode
/// fields after a PSA key recovery, user metadata, rtl_433's outcome) and its id; raw pairs never
/// change after capture, so their length stands for them. A field missed here is saved with the
/// next change of the same capture (session.db), or of any capture (session.json).
pub fn capture_fingerprint(c: &Capture) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    (c.id, c.timestamp.timestamp(), c.timestamp.timestamp_subsec_nanos(), c.frequency).hash(&mut h);
    (&c.protocol, c.serial, c.button, c.counter, c.crc_valid).hash(&mut h);
    (c.data, c.data_count_bit, c.data_extra, c.raw_pairs.len()).hash(&mut h);
    (c.status as u8, c.received_rf.map(|r| r as u8)).hash(&mut h);
    (&c.year, &c.make, &c.model, &c.region, &c.command, &c.source_file).hash(&mut h);
    c.key_recovery.hash(&mut h);
    // rtl_433's outcome comes after the capture, from the classifier job.
    c.rtl433.as_ref().map(|o| (o.messages.len(), o.hidden)).hash(&mut h);
    h.finish()
}

/// [fingerprint], and which captures are `held` back from the save ([SessionWriter::save]): one
/// let go is saved with the next autosave. Holding none, it is [fingerprint].
pub fn fingerprint_holding(captures: &[Capture], next_capture_id: u32, held: &HashSet<u32>) -> u64 {
    use std::hash::{Hash, Hasher};
    if held.is_empty() {
        return fingerprint(captures, next_capture_id);
    }
    let mut h = std::collections::hash_map::DefaultHasher::new();
    fingerprint(captures, next_capture_id).hash(&mut h);
    let mut ids: Vec<u32> = held.iter().copied().collect();
    ids.sort_unstable();
    ids.hash(&mut h);
    h.finish()
}

/// Cheap fingerprint of the session state, computed every UI tick to notice changes without
/// serializing: every capture's [`capture_fingerprint`], the list's length and the next id.
pub fn fingerprint(captures: &[Capture], next_capture_id: u32) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    next_capture_id.hash(&mut h);
    captures.len().hash(&mut h);
    for c in captures {
        capture_fingerprint(c).hash(&mut h);
    }
    h.finish()
}

/// Debounce: a save is due when the state differs from the last saved one and at least the interval
/// has passed since the last write.
#[derive(Debug, Clone)]
pub struct Autosave {
    saved: Option<u64>,
    last_write: Option<Instant>,
    interval: Duration,
}

impl Default for Autosave {
    fn default() -> Self {
        Self::new(AUTOSAVE_INTERVAL)
    }
}

impl Autosave {
    pub fn new(interval: Duration) -> Self {
        Self { saved: None, last_write: None, interval }
    }

    /// The state with this fingerprint is what the disk holds (after a load, decline or clear).
    pub fn set_saved(&mut self, fingerprint: u64) {
        self.saved = Some(fingerprint);
    }

    pub fn due(&self, fingerprint: u64, now: Instant) -> bool {
        self.saved != Some(fingerprint)
            && self.last_write.is_none_or(|t| now.duration_since(t) >= self.interval)
    }

    /// A write of the state with this fingerprint was handed to the writer.
    pub fn mark_written(&mut self, fingerprint: u64, now: Instant) {
        self.saved = Some(fingerprint);
        self.last_write = Some(now);
    }
}

// ─── Background writer ───────────────────────────────────────────────────────

/// The writer thread of the configured store, and what the app hands it.
enum Backend {
    Json { tx: Option<Sender<json::Job>>, max_captures: usize },
    Sqlite { tx: Option<Sender<db::Job>>, rows: db::SavedRows },
}

/// Background thread that saves the list to the configured store: session.json snapshots (queued
/// ones coalesced, only the newest after the last clear is written) or session.db batches (each one
/// applied; a failed one is retried with the next). Errors come back through
/// [`SessionWriter::poll_errors`]. Dropping the writer (or [`SessionWriter::finish`]) waits for the
/// queued work.
pub struct SessionWriter {
    backend: Backend,
    errors: Receiver<String>,
    handle: Option<JoinHandle<()>>,
    /// A job could not be queued: the thread is gone (it could not start, or panicked).
    stopped: bool,
    /// [`SessionWriter::poll_errors`] said so.
    stopped_reported: bool,
}

/// Start the writer thread: it runs `work` on the jobs queued since its last run until the sender
/// is dropped. `None` when the thread could not be started.
fn spawn_thread<J: Send + 'static>(
    mut work: impl FnMut(Vec<J>) + Send + 'static,
) -> (Option<Sender<J>>, Option<JoinHandle<()>>) {
    let (tx, rx) = mpsc::channel::<J>();
    let handle = std::thread::Builder::new()
        .name("kat-session".to_string())
        .spawn(move || {
            while let Ok(first) = rx.recv() {
                let mut jobs = vec![first];
                jobs.extend(rx.try_iter());
                work(jobs);
            }
        })
        .ok();
    if handle.is_none() {
        tracing::warn!("Could not start the session writer thread; autosave is off");
    }
    (handle.as_ref().map(|_| tx), handle)
}

/// Queue a job; false when the thread is gone (it could not start, or panicked).
fn send<J>(tx: &Option<Sender<J>>, job: J) -> bool {
    tx.as_ref().is_some_and(|tx| tx.send(job).is_ok())
}

impl SessionWriter {
    pub fn spawn(paths: SessionPaths, settings: &SessionSettings) -> Self {
        let (err_tx, errors) = mpsc::channel::<String>();
        let (backend, handle) = match settings.store {
            Store::Json => {
                let (tx, handle) = spawn_thread(move |jobs| json::run_jobs(&paths, jobs, &err_tx));
                (Backend::Json { tx, max_captures: settings.max_captures }, handle)
            }
            Store::Sqlite => {
                let mut writer = db::Writer::new(paths, settings.keep);
                let (tx, handle) = spawn_thread(move |jobs| writer.run(jobs, &err_tx));
                (Backend::Sqlite { tx, rows: db::SavedRows::default() }, handle)
            }
        };
        Self { backend, errors, handle, stopped: false, stopped_reported: false }
    }

    fn note_sent(&mut self, sent: bool) {
        if !sent && !self.stopped {
            tracing::error!("The session writer thread is gone; autosave is off");
            self.stopped = true;
        }
    }

    /// Queue a save of the list, leaving out the captures `held` back (they wait for rtl_433,
    /// `[rtl433] one_per_device`; a row one already has in session.db stays as it is).
    pub fn save(&mut self, captures: &[Capture], next_capture_id: u32, held: &HashSet<u32>) {
        let sent = match &mut self.backend {
            Backend::Json { tx, max_captures } => {
                send(tx, json::Job::Save(json::SessionSnapshot::new(captures, next_capture_id, *max_captures, held)))
            }
            Backend::Sqlite { tx, rows } => send(tx, db::Job::Save(rows.changes(captures, next_capture_id, held))),
        };
        self.note_sent(sent);
    }

    /// `captures` were restored from these session.db rows (same order): their changes update the
    /// rows, and deleting one from the list deletes its row. Nothing to do for session.json.
    pub fn restored(&mut self, captures: &[Capture], stored: &[StoredRow]) {
        let Backend::Sqlite { tx, rows } = &mut self.backend else {
            return;
        };
        if stored.is_empty() {
            return;
        }
        if captures.len() != stored.len() {
            // Paired wrongly, a capture's changes would overwrite another one's row; unpaired,
            // they are saved as new rows.
            debug_assert_eq!(captures.len(), stored.len(), "one row per restored capture");
            tracing::error!("{} restored captures, {} rows: saved as new rows", captures.len(), stored.len());
            return;
        }
        rows.restored(captures, stored);
        let sent = send(tx, db::Job::Adopt(captures.iter().zip(stored).map(|(c, r)| (c.id, r.key)).collect()));
        self.note_sent(sent);
    }

    /// Delete session.db's rows before `key`, after the writes queued before: the captures not in
    /// the list (`:delete all`). Nothing to do for session.json, which holds only the list.
    pub fn delete_before(&mut self, key: i64) {
        let Backend::Sqlite { tx, .. } = &mut self.backend else {
            return;
        };
        let sent = send(tx, db::Job::DeleteBefore(key));
        self.note_sent(sent);
    }

    /// Delete every file that holds saved captures ([`remove_session_files`]), after the writes
    /// queued before; a save queued after it starts afresh.
    pub fn clear(&mut self) {
        let sent = match &mut self.backend {
            Backend::Json { tx, .. } => send(tx, json::Job::Clear),
            Backend::Sqlite { tx, rows } => {
                rows.forget();
                send(tx, db::Job::Clear)
            }
        };
        self.note_sent(sent);
    }

    /// Errors reported since the last call (once: that the writer is gone).
    pub fn poll_errors(&mut self) -> Vec<String> {
        let mut errors: Vec<String> = self.errors.try_iter().collect();
        if self.stopped && !self.stopped_reported {
            self.stopped_reported = true;
            errors.push("The session writer stopped: autosave is off for this run (see kat.log)".to_string());
        }
        errors
    }

    /// Queue a last save of the list (if any), then wait until every queued job is done.
    pub fn finish(&mut self, last: Option<(&[Capture], u32)>) {
        // Everything, also what waits for rtl_433: its answer will not come any more.
        if let Some((captures, next_capture_id)) = last {
            self.save(captures, next_capture_id, &HashSet::new());
        }
        match &mut self.backend {
            Backend::Json { tx, .. } => *tx = None,
            Backend::Sqlite { tx, .. } => *tx = None,
        }
        if let Some(handle) = self.handle.take() {
            if handle.join().is_err() {
                tracing::error!("The session writer thread panicked; the last save may be missing");
            }
        }
    }
}

impl Drop for SessionWriter {
    fn drop(&mut self) {
        self.finish(None);
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    //! Captures and directories for the session tests.
    use super::*;
    use crate::capture::{CaptureStatus, RfModulation, StoredLevelDuration};

    /// Fresh private directory under the system temp dir.
    pub fn temp_dir(tag: &str) -> PathBuf {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("kat_session_{}_{}_{}", tag, std::process::id(), n));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// A capture with every field set to a non-default value.
    pub fn full_capture(id: u32) -> Capture {
        let pairs = (0..50)
            .map(|i| StoredLevelDuration { level: i % 2 == 0, duration_us: 250 + i * 7 })
            .collect();
        let mut c = Capture::from_pairs_with_rf(id, 433_920_000 + id, pairs, Some(RfModulation::FM));
        c.timestamp = DateTime::parse_from_rfc3339("2026-11-04T10:31:07.123456789Z").unwrap().with_timezone(&Utc);
        c.protocol = Some("VAG".to_string());
        c.serial = Some(0x0ABC_DEF0 + id);
        c.button = Some(0x20);
        c.counter = Some(0xBEEF);
        c.crc_valid = true;
        c.data = 0x0123_4567_89AB_CDEF;
        c.data_count_bit = 80;
        c.data_extra = Some(0xFEDC_BA98_7654_3210);
        c.status = CaptureStatus::EncoderCapable;
        c.year = Some("2019".to_string());
        c.make = Some("VW".to_string());
        c.model = Some("Golf".to_string());
        c.region = Some("EU".to_string());
        c.command = Some("Lock".to_string());
        c.source_file = Some("vag/golf4.sub".to_string());
        c.radio = Some("HackRF".to_string());
        c.measured = Some(crate::capture::RfMeasurement {
            offset_hz: -12_500.0,
            snr_db: 27.5,
            deviation_hz: Some(47_600.0),
            burst_us: 180_000,
            both_paths: true,
        });
        c
    }

    /// What rtl_433 makes of a Nexus-TH sensor's capture that holds its message twice.
    pub fn sensor_outcome() -> crate::capture::Rtl433Outcome {
        let serde_json::Value::Object(fields) = serde_json::json!({"id": 185, "channel": 1, "temperature_C": 3.5}) else {
            unreachable!("a JSON object")
        };
        let message = crate::classify::rtl433::Message { protocol: 19, model: "Nexus-TH".to_string(), fields, inverted: false };
        crate::capture::Rtl433Outcome {
            messages: vec![message.clone(), message],
            hidden: Some(crate::classify::rules::Verdict::Repeated(0)),
        }
    }

    pub fn as_json(c: &Capture) -> serde_json::Value {
        serde_json::to_value(c).unwrap()
    }

    /// A session.json as KAT writes it.
    pub fn session_json(captures: &[Capture], next_capture_id: u32) -> String {
        serde_json::json!({
            "format": SESSION_FORMAT, "version": json::SESSION_VERSION, "kat_version": "1.44.1",
            "saved_at": "2026-11-04T10:31:00Z", "next_capture_id": next_capture_id, "captures": captures,
        })
        .to_string()
    }

    pub fn ids(captures: &[Capture]) -> Vec<u32> {
        captures.iter().map(|c| c.id).collect()
    }

    pub fn settings(store: Store) -> SessionSettings {
        SessionSettings { store, max_captures: 100, keep: 0, rtl433_devices: false }
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::*;
    use super::*;

    #[test]
    fn restore_into_a_non_empty_list_keeps_ids_unique() {
        let loaded = json::parse_session(&session_json(&[full_capture(1), full_capture(4)], 5)).unwrap();
        let mut list = vec![full_capture(1)];
        let mut next = 2;
        assert_eq!(restore_into(&mut list, &mut next, loaded), 2);
        assert_eq!(ids(&list), vec![1, 5, 4]);
        assert_eq!(next, 6);
    }

    /// An id issued this run is not given to a restored capture even when its capture is gone
    /// (rtl_433's one_per_device dropped it while the prompt waited): the job still knows it.
    #[test]
    fn an_id_issued_this_run_stays_taken() {
        let loaded = json::parse_session(&session_json(&(1..=3).map(full_capture).collect::<Vec<_>>(), 4)).unwrap();
        let mut list = Vec::new();
        let mut next = 3;
        restore_into(&mut list, &mut next, loaded);
        assert_eq!(ids(&list), vec![4, 5, 3]);
        assert_eq!(next, 6);
    }

    #[test]
    fn a_renumbered_capture_is_still_the_one_its_copy_names() {
        use crate::classify::rules::Verdict;
        let original = full_capture(2);
        let mut copy = full_capture(1);
        copy.rtl433 = Some(crate::capture::Rtl433Outcome { messages: Vec::new(), hidden: Some(Verdict::CopyOf(2)) });
        let loaded = json::parse_session(&session_json(&[copy, original], 3)).unwrap();
        let mut list = vec![full_capture(1), full_capture(2)];
        let mut next = 3;

        restore_into(&mut list, &mut next, loaded);

        // The restored #2 became #4; the copy (#1, now #3) names it, not the #2 that was in the list.
        assert_eq!(ids(&list), vec![1, 2, 3, 4]);
        assert_eq!(list[2].rtl433.as_ref().and_then(|o| o.hidden), Some(Verdict::CopyOf(4)));
    }

    #[test]
    fn only_the_newest_max_captures_are_restored() {
        let loaded = json::parse_session(&session_json(&(1..=5).map(full_capture).collect::<Vec<_>>(), 6))
            .unwrap()
            .newest(2);
        assert_eq!((ids(&loaded.captures), loaded.total), (vec![4, 5], 5));
        let all = json::parse_session(&session_json(&(1..=5).map(full_capture).collect::<Vec<_>>(), 6))
            .unwrap()
            .newest(0);
        assert_eq!(all.captures.len(), 5);
    }

    #[test]
    fn the_newest_keep_their_rows() {
        let mut s = json::parse_session(&session_json(&(1..=4).map(full_capture).collect::<Vec<_>>(), 5)).unwrap();
        s.rows = (1..=4).map(|n| StoredRow { key: i64::from(n) * 10, id: n }).collect();
        let s = s.newest(2);
        assert_eq!(ids(&s.captures), vec![3, 4]);
        assert_eq!(s.rows.iter().map(|r| r.key).collect::<Vec<_>>(), vec![30, 40]);
    }

    /// Holding none it is the plain fingerprint (no extra save at the start); which captures are
    /// held changes it, so one let go is saved.
    #[test]
    fn the_held_captures_count_for_the_fingerprint() {
        let captures: Vec<Capture> = (1..=3).map(full_capture).collect();
        assert_eq!(fingerprint_holding(&captures, 4, &HashSet::new()), fingerprint(&captures, 4));
        let one = fingerprint_holding(&captures, 4, &HashSet::from([3]));
        assert_ne!(one, fingerprint(&captures, 4));
        assert_ne!(one, fingerprint_holding(&captures, 4, &HashSet::from([2])));
    }

    #[test]
    fn fingerprint_tracks_user_visible_changes() {
        let mut captures = vec![full_capture(1), full_capture(2)];
        let fp = fingerprint(&captures, 3);
        assert_eq!(fp, fingerprint(&captures.clone(), 3));
        assert_ne!(fp, fingerprint(&captures, 4));
        captures[1].model = Some("Passat".to_string());
        let fp2 = fingerprint(&captures, 3);
        assert_ne!(fp, fp2);
        captures[0].serial = None;
        let fp3 = fingerprint(&captures, 3);
        assert_ne!(fp2, fp3);
        assert_ne!(fingerprint(&captures[..1], 3), fingerprint(&captures, 3));
        // A key search that found nothing changes no other field, and must be saved too.
        captures[0].key_recovery = Some(crate::capture::KeyRecovery::NotFound("PSA BF1/BF2".to_string()));
        let fp4 = fingerprint(&captures, 3);
        assert_ne!(fp3, fp4);
        // rtl_433's outcome arrives after the capture, and must be saved too.
        captures[1].rtl433 = Some(sensor_outcome());
        assert_ne!(fp4, fingerprint(&captures, 3));
    }

    #[test]
    fn autosave_debounces_to_the_interval() {
        let mut a = Autosave::new(Duration::from_secs(1));
        let t0 = Instant::now();
        a.set_saved(1);
        assert!(!a.due(1, t0), "unchanged state is not saved");
        assert!(a.due(2, t0));
        a.mark_written(2, t0);
        assert!(!a.due(3, t0 + Duration::from_millis(400)), "within the interval");
        assert!(a.due(3, t0 + Duration::from_millis(1000)));
        assert!(!a.due(2, t0 + Duration::from_secs(5)));
    }

    #[test]
    fn declining_moves_only_a_session_json_of_its_own_store_aside() {
        let dir = temp_dir("decline");
        let paths = SessionPaths::in_dir(&dir);
        fs::write(&paths.json, "{}").unwrap();
        assert!(decline(&paths, Store::Json, Origin::JsonFile).unwrap().contains("session.json.bak"));
        assert!(!paths.json.exists() && paths.json_backup.exists());
        // Offered from session.db, or with session.db as the store: nothing moves.
        fs::write(&paths.json, "{}").unwrap();
        assert!(decline(&paths, Store::Json, Origin::Database).unwrap().contains("are kept"));
        assert!(decline(&paths, Store::Sqlite, Origin::JsonFile).unwrap().contains("are kept"));
        assert!(paths.json.exists());
        assert_eq!(decline_hint(Store::Sqlite, Origin::Database), "n starts fresh; the saved captures are kept");
        let _ = fs::remove_dir_all(&dir);
    }

    /// From session.json to session.db and back: nothing is lost, and nothing doubled.
    #[test]
    fn switching_stores_keeps_the_captures() {
        let dir = temp_dir("switch");
        let paths = SessionPaths::in_dir(&dir);
        // session.json (the default) with two captures.
        let mut w = SessionWriter::spawn(paths.clone(), &settings(Store::Json));
        w.finish(Some((&[full_capture(1), full_capture(2)], 3)));

        // session_db = true: imported, and session.json renamed.
        let start = startup(&paths, &settings(Store::Sqlite));
        assert!(start.info.unwrap_or_default().contains("2 new capture(s)"));
        let loaded = start.restore.expect("offered");
        assert_eq!((ids(&loaded.captures), loaded.origin), (vec![1, 2], Origin::Database));
        assert!(!paths.json.exists() && paths.json_migrated.exists());

        // Back to session.json: there is none, so session.db's captures are offered; the list,
        // restored and one more, is saved to session.json.
        let start = startup(&paths, &settings(Store::Json));
        assert!(start.info.unwrap_or_default().contains("session.db"));
        let loaded = start.restore.expect("offered from session.db");
        assert_eq!(loaded.origin, Origin::Database);
        let mut list = Vec::new();
        let mut next = 1;
        restore_into(&mut list, &mut next, loaded);
        list.push(full_capture(3));
        let mut w = SessionWriter::spawn(paths.clone(), &settings(Store::Json));
        w.finish(Some((&list, 4)));

        // session_db = true again: only #3 is new to the database.
        let start = startup(&paths, &settings(Store::Sqlite));
        let info = start.info.unwrap_or_default();
        assert!(info.contains("1 new capture(s), 2 already in it"), "{info}");
        assert_eq!(ids(&start.restore.expect("offered").captures), vec![1, 2, 3]);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn clear_removes_every_session_file_of_both_stores() {
        let dir = temp_dir("clear");
        let paths = SessionPaths::in_dir(&dir);
        let mut w = SessionWriter::spawn(paths.clone(), &settings(Store::Sqlite));
        w.finish(Some((&[full_capture(1)], 2)));
        let others = [
            paths.json.clone(),
            paths.json_backup.clone(),
            paths.json_migrated.clone(),
            paths.db_backup.clone(),
            dir.join("session.json.tmp"),
            dir.join("session.json.tmp.4242"),
        ];
        let keep = [dir.join("session.json.tmp.notes"), dir.join("config.ini")];
        for f in others.iter().chain(&keep) {
            fs::write(f, b"x").unwrap();
        }
        assert!(session_files_exist(&paths));
        for store in [Store::Json, Store::Sqlite] {
            let mut w = SessionWriter::spawn(paths.clone(), &settings(store));
            w.clear();
            w.finish(None);
            assert!(w.poll_errors().is_empty());
            assert!(!session_files_exist(&paths), "{store:?}");
            assert!(db::with_journals(&paths.db).iter().chain(&others).all(|f| !f.exists()));
            assert!(keep.iter().all(|f| f.exists()));
        }
        remove_session_files(&paths).unwrap(); // idempotent
        let _ = fs::remove_dir_all(&dir);
    }
}
