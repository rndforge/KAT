//! Saved session: every capture autosaved to `session.db` in KAT's config directory and offered
//! for restore at the next start, so quitting does not lose what was not exported.
//!
//! **Storage** (SQLite; schema version [`SESSION_DB_VERSION`] in `PRAGMA user_version`): one row per
//! capture, so an autosave writes only the captures that changed, not the whole list.
//!
//! ```text
//! meta(key TEXT PRIMARY KEY, value)   format = "kat-session", kat_version, saved_at, next_capture_id
//! captures(key INTEGER PRIMARY KEY AUTOINCREMENT,   the row's own key: display ids get renumbered
//!          id, timestamp, frequency, protocol, serial,   copies of the capture's fields, for queries
//!          fields TEXT,   the capture as its serde derive writes it, without raw_pairs
//!          pairs BLOB)    raw_pairs as serde JSON, deflate-compressed
//! ```
//!
//! Captures reuse `Capture`'s own serde derive, so every field (and any optional field added later)
//! is saved without a second schema. Loading is lenient: unknown fields are ignored, missing
//! optional fields take their defaults, a few required fields get safe defaults
//! ([`fill_capture_defaults`]), and a row that still fails to parse is skipped, counted and left in
//! the database.
//!
//! **Which rows**: the database keeps the newest `session_keep` captures (config; 0 = all); older
//! rows are deleted with every write. The start offers the newest `max_captures` of them. Rows are
//! changed or deleted only for captures of this run's list ([`SavedRows`], [`SessionWriter`]): a
//! row that was not restored (declined, beyond `max_captures`, another KAT's, unreadable) stays.
//!
//! **Writes** run on a background thread so the UI never waits for the disk: one transaction per
//! batch, WAL journal, `synchronous = FULL`. The file is created owner-only (0600: captures hold
//! rolling codes); SQLite gives its `-wal` and `-shm` files the same mode. [`Autosave`] +
//! [`fingerprint`] decide when a write is due (state changed, at most once per interval); the app
//! also saves once more on exit.
//!
//! **session.json**, the single JSON file KAT up to 1.44 rewrote whole on every change, is imported
//! into a new `session.db` once ([`parse_session`] reads it) and then renamed
//! `session.json.migrated`.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use chrono::{DateTime, SecondsFormat, Utc};
use rusqlite::{params, Connection, ErrorCode, OpenFlags, OptionalExtension, Transaction, TransactionBehavior};
use serde::Deserialize;

use crate::capture::Capture;

/// Session database file name inside the config directory.
pub const SESSION_DB: &str = "session.db";
/// Where an unreadable session database is kept (one generation).
pub const SESSION_DB_BACKUP: &str = "session.db.bak";
/// The session file of KAT up to 1.44, imported once.
pub const LEGACY_FILE: &str = "session.json";
/// Where an unreadable or declined session.json was kept (KAT up to 1.44) or is kept now.
pub const LEGACY_BACKUP: &str = "session.json.bak";
/// What session.json is renamed to once its captures are in session.db.
pub const LEGACY_MIGRATED: &str = "session.json.migrated";
/// Value of the `format` entry (the meta table; session.json's `format` field).
pub const SESSION_FORMAT: &str = "kat-session";
/// session.json's format version (read for the import).
pub const SESSION_VERSION: u32 = 1;
/// session.db's schema version (`PRAGMA user_version`). A newer one is a newer KAT's: left alone.
pub const SESSION_DB_VERSION: u32 = 1;
/// Minimum time between two autosaves.
pub const AUTOSAVE_INTERVAL: Duration = Duration::from_secs(1);
/// How long a write waits for another KAT's transaction on the same database.
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

const KAT_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Paths of the session database, its backup and the session.json files of KAT up to 1.44, inside
/// `config_dir`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionPaths {
    pub db: PathBuf,
    pub db_backup: PathBuf,
    pub legacy: PathBuf,
    pub legacy_backup: PathBuf,
    pub legacy_migrated: PathBuf,
}

impl SessionPaths {
    pub fn in_dir(config_dir: &Path) -> Self {
        Self {
            db: config_dir.join(SESSION_DB),
            db_backup: config_dir.join(SESSION_DB_BACKUP),
            legacy: config_dir.join(LEGACY_FILE),
            legacy_backup: config_dir.join(LEGACY_BACKUP),
            legacy_migrated: config_dir.join(LEGACY_MIGRATED),
        }
    }
}

/// A database file and the journal files SQLite keeps beside it.
fn with_journals(db: &Path) -> [PathBuf; 3] {
    let beside = |suffix: &str| {
        let mut name = db.as_os_str().to_owned();
        name.push(suffix);
        PathBuf::from(name)
    };
    [db.to_path_buf(), beside("-wal"), beside("-shm")]
}

// ─── Files ───────────────────────────────────────────────────────────────────

/// Create `path` if it does not exist, owner-only (0600 on Unix), and make an existing one
/// owner-only too. An existing file is not truncated: it is the database.
fn ensure_private_file(path: &Path) -> io::Result<()> {
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir)?;
    }
    let mut opts = fs::OpenOptions::new();
    opts.write(true).create(true).truncate(false);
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
    #[cfg(not(unix))]
    drop(file);
    Ok(())
}

fn remove_if_exists(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

fn rename_if_exists(from: &Path, to: &Path) -> io::Result<()> {
    match fs::rename(from, to) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Delete every file that holds saved captures (`:clear`): session.db with its journals and its
/// backup, and the session.json files of KAT up to 1.44 (with the temp files an older KAT may have
/// left: `session.json.tmp`, `session.json.tmp.<pid>`).
pub fn remove_session_files(paths: &SessionPaths) -> io::Result<()> {
    for path in with_journals(&paths.db).iter().chain(&with_journals(&paths.db_backup)) {
        remove_if_exists(path)?;
    }
    for path in [&paths.legacy, &paths.legacy_backup, &paths.legacy_migrated] {
        remove_if_exists(path)?;
    }
    if let Some(dir) = paths.legacy.parent() {
        let tmp = format!("{LEGACY_FILE}.tmp");
        let is_temp = |name: &str| {
            name == tmp
                || name
                    .strip_prefix(tmp.as_str())
                    .and_then(|r| r.strip_prefix('.'))
                    .is_some_and(|pid| !pid.is_empty() && pid.bytes().all(|b| b.is_ascii_digit()))
        };
        for entry in fs::read_dir(dir).into_iter().flatten().flatten() {
            if entry.file_name().to_str().is_some_and(is_temp) {
                remove_if_exists(&entry.path())?;
            }
        }
    }
    Ok(())
}

/// Move session.db (and its journals) to the backup name, replacing an older backup.
pub fn backup_db(paths: &SessionPaths) -> io::Result<()> {
    for old in with_journals(&paths.db_backup) {
        remove_if_exists(&old)?;
    }
    for (from, to) in with_journals(&paths.db).iter().zip(&with_journals(&paths.db_backup)) {
        rename_if_exists(from, to)?;
    }
    Ok(())
}

/// True if any file that holds saved captures exists (what `:clear` would delete).
pub fn session_files_exist(paths: &SessionPaths) -> bool {
    [&paths.db, &paths.db_backup, &paths.legacy, &paths.legacy_backup, &paths.legacy_migrated]
        .iter()
        .any(|p| p.exists())
}

/// A loaded session with nothing to restore and nothing this version failed to read.
pub fn nothing_to_restore(s: &LoadedSession) -> bool {
    s.captures.is_empty() && s.skipped == 0 && s.version <= SESSION_VERSION
}

// ─── The database ────────────────────────────────────────────────────────────

/// Why session.db could not be opened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpenError {
    /// The file is not a KAT session database (the message says why).
    NotASession(String),
    /// Written by a newer KAT: its schema version.
    Newer(u32),
    /// Anything else (permissions, a full disk, a lock held too long).
    Failed(String),
}

impl std::fmt::Display for OpenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotASession(why) => write!(f, "not a KAT session database ({why})"),
            Self::Newer(v) => write!(f, "written by a newer KAT (format v{v})"),
            Self::Failed(why) => f.write_str(why),
        }
    }
}

/// A file that is not a database (or a damaged one) is told apart from other failures.
fn open_error(e: rusqlite::Error) -> OpenError {
    match e.sqlite_error_code() {
        Some(ErrorCode::NotADatabase | ErrorCode::DatabaseCorrupt) => OpenError::NotASession(e.to_string()),
        _ => OpenError::Failed(e.to_string()),
    }
}

const SCHEMA: &str = "
    CREATE TABLE meta (key TEXT PRIMARY KEY NOT NULL, value);
    CREATE TABLE captures (
        key INTEGER PRIMARY KEY AUTOINCREMENT,
        id INTEGER NOT NULL,
        timestamp TEXT NOT NULL,
        frequency INTEGER NOT NULL,
        protocol TEXT,
        serial INTEGER,
        fields TEXT NOT NULL,
        pairs BLOB NOT NULL
    );
    CREATE INDEX captures_timestamp ON captures (timestamp);
    CREATE INDEX captures_protocol_serial ON captures (protocol, serial);
";

/// session.db: an open connection.
pub struct SessionDb {
    conn: Connection,
}

/// A capture as its row holds it.
struct Row {
    fields: String,
    pairs: Vec<u8>,
}

/// The capture's row: its serde JSON without `raw_pairs`, and the pairs deflate-compressed.
fn encode(c: &Capture) -> Result<Row, String> {
    // Through the text, not `to_value`: that widens the f32 fields (`measured`) to an f64's digits
    // (17065.263671875 for 17065.264). The pairs are left out of it and written on their own.
    let fields_only = Capture { raw_pairs: Vec::new(), ..c.clone() };
    let text = serde_json::to_string(&fields_only).map_err(|e| e.to_string())?;
    let serde_json::Value::Object(mut obj) = serde_json::from_str(&text).map_err(|e| e.to_string())? else {
        return Err("a capture did not serialize to a JSON object".to_string());
    };
    obj.remove("raw_pairs");
    let pairs_json = serde_json::to_vec(&c.raw_pairs).map_err(|e| e.to_string())?;
    let mut z = flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
    z.write_all(&pairs_json).map_err(|e| e.to_string())?;
    let pairs = z.finish().map_err(|e| e.to_string())?;
    Ok(Row { fields: serde_json::Value::Object(obj).to_string(), pairs })
}

/// A row's capture, leniently (see [`fill_capture_defaults`]).
fn decode(fields: &str, pairs: &[u8], fallback_time: DateTime<Utc>) -> Result<Capture, String> {
    let serde_json::Value::Object(mut obj) = serde_json::from_str(fields).map_err(|e| e.to_string())? else {
        return Err("fields are not a JSON object".to_string());
    };
    let mut pairs_json = Vec::new();
    flate2::read::DeflateDecoder::new(pairs).read_to_end(&mut pairs_json).map_err(|e| e.to_string())?;
    // The pairs straight into their type: through a JSON value they took four times as long.
    let raw_pairs = serde_json::from_slice(&pairs_json).map_err(|e| e.to_string())?;
    fill_capture_defaults(&mut obj, fallback_time);
    let mut capture: Capture = serde_json::from_value(serde_json::Value::Object(obj)).map_err(|e| e.to_string())?;
    capture.raw_pairs = raw_pairs;
    Ok(capture)
}

/// RFC 3339 with nanoseconds and `Z`: sorts as text in time order.
fn sortable_time(t: &DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Nanos, true)
}

fn insert_row(tx: &Transaction, c: &Capture, row: &Row) -> rusqlite::Result<i64> {
    tx.execute(
        "INSERT INTO captures (id, timestamp, frequency, protocol, serial, fields, pairs)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![c.id, sortable_time(&c.timestamp), c.frequency, c.protocol, c.serial, row.fields, row.pairs],
    )?;
    Ok(tx.last_insert_rowid())
}

/// Update the row `key`; false when it is gone (deleted to keep `session_keep`, or by another KAT).
fn update_row(tx: &Transaction, key: i64, c: &Capture, row: &Row) -> rusqlite::Result<bool> {
    let n = tx.execute(
        "UPDATE captures SET id = ?2, timestamp = ?3, frequency = ?4, protocol = ?5, serial = ?6,
         fields = ?7, pairs = ?8 WHERE key = ?1",
        params![key, c.id, sortable_time(&c.timestamp), c.frequency, c.protocol, c.serial, row.fields, row.pairs],
    )?;
    Ok(n == 1)
}

/// The newest `next_capture_id` of every KAT writing here, and when and by which KAT it was saved.
fn write_meta(tx: &Transaction, next_capture_id: u32) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO meta (key, value) VALUES ('next_capture_id', ?1)
         ON CONFLICT (key) DO UPDATE SET value = max(CAST(value AS INTEGER), excluded.value)",
        params![next_capture_id],
    )?;
    let mut set = tx.prepare_cached(
        "INSERT INTO meta (key, value) VALUES (?1, ?2) ON CONFLICT (key) DO UPDATE SET value = excluded.value",
    )?;
    set.execute(params!["kat_version", KAT_VERSION])?;
    set.execute(params!["saved_at", Utc::now().to_rfc3339()])?;
    Ok(())
}

/// Delete all but the newest `keep` rows (0 = keep all); returns the highest key deleted.
fn prune_rows(conn: &Connection, keep: usize) -> rusqlite::Result<Option<i64>> {
    if keep == 0 {
        return Ok(None);
    }
    let offset = i64::try_from(keep).unwrap_or(i64::MAX);
    let cut: Option<i64> = conn
        .query_row("SELECT key FROM captures ORDER BY key DESC LIMIT 1 OFFSET ?1", [offset], |r| r.get(0))
        .optional()?;
    if let Some(cut) = cut {
        conn.execute("DELETE FROM captures WHERE key <= ?1", [cut])?;
    }
    Ok(cut)
}

impl SessionDb {
    /// Open `path`; with `create`, create it (owner-only) when it does not exist. `Ok(None)`: no
    /// database and `create` not set.
    pub fn open(path: &Path, create: bool) -> Result<Option<Self>, OpenError> {
        if !create && !path.exists() {
            return Ok(None);
        }
        if create {
            ensure_private_file(path).map_err(|e| OpenError::Failed(e.to_string()))?;
        }
        let mut conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(open_error)?;
        // Reading the header is what tells a file that is not a database apart.
        let version: u32 = conn.pragma_query_value(None, "user_version", |r| r.get(0)).map_err(open_error)?;
        if version > SESSION_DB_VERSION {
            return Err(OpenError::Newer(version));
        }
        conn.busy_timeout(BUSY_TIMEOUT).map_err(open_error)?;
        let journal: String =
            conn.pragma_update_and_check(None, "journal_mode", "WAL", |r| r.get(0)).map_err(open_error)?;
        if !journal.eq_ignore_ascii_case("wal") {
            // Some filesystems (network shares) refuse WAL; the rollback journal is as safe, only slower.
            tracing::warn!("session.db: journal mode {journal}, not WAL");
        }
        conn.pragma_update(None, "synchronous", "FULL").map_err(open_error)?;
        Self::create_schema(&mut conn)?;
        Ok(Some(Self { conn }))
    }

    /// Create the tables of an empty database; check that a non-empty one is KAT's. In one
    /// immediate transaction, so two KATs starting together do not both create them.
    fn create_schema(conn: &mut Connection) -> Result<(), OpenError> {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate).map_err(open_error)?;
        let version: u32 = tx.pragma_query_value(None, "user_version", |r| r.get(0)).map_err(open_error)?;
        if version == 0 {
            let tables: i64 = tx
                .query_row("SELECT count(*) FROM sqlite_master WHERE type = 'table'", [], |r| r.get(0))
                .map_err(open_error)?;
            if tables > 0 {
                return Err(OpenError::NotASession("a SQLite database, but not KAT's".to_string()));
            }
            tx.execute_batch(SCHEMA).map_err(open_error)?;
            tx.execute("INSERT INTO meta (key, value) VALUES ('format', ?1)", [SESSION_FORMAT])
                .map_err(open_error)?;
            tx.pragma_update(None, "user_version", SESSION_DB_VERSION).map_err(open_error)?;
        } else {
            let format: Option<String> = tx
                .query_row("SELECT CAST(value AS TEXT) FROM meta WHERE key = 'format'", [], |r| r.get(0))
                .optional()
                .map_err(open_error)?;
            if format.as_deref() != Some(SESSION_FORMAT) {
                return Err(OpenError::NotASession(format!("format is {format:?}, not {SESSION_FORMAT:?}")));
            }
        }
        tx.commit().map_err(open_error)
    }

    fn meta_text(&self, key: &str) -> rusqlite::Result<Option<String>> {
        self.conn
            .query_row("SELECT CAST(value AS TEXT) FROM meta WHERE key = ?1", [key], |r| r.get(0))
            .optional()
            .map(Option::flatten)
    }

    /// Captures in the database.
    pub fn count(&self) -> rusqlite::Result<usize> {
        let n: i64 = self.conn.query_row("SELECT count(*) FROM captures", [], |r| r.get(0))?;
        Ok(usize::try_from(n).unwrap_or(0))
    }

    /// Delete all but the newest `keep` rows (0 = keep all).
    pub fn prune(&self, keep: usize) -> rusqlite::Result<()> {
        prune_rows(&self.conn, keep).map(|_| ())
    }

    /// The newest `limit` captures (0 = all), oldest first, with their rows. A row that does not
    /// parse is skipped and counted; ids are made unique and non-zero ([`finish_load`]).
    pub fn load_newest(&self, limit: usize) -> rusqlite::Result<LoadedSession> {
        let saved_at = self
            .meta_text("saved_at")?
            .and_then(|s| DateTime::parse_from_rfc3339(&s).ok())
            .map(|d| d.with_timezone(&Utc));
        let next_capture_id = self.meta_text("next_capture_id")?.and_then(|s| s.parse::<u32>().ok());
        let kat_version = self.meta_text("kat_version")?;
        let version: u32 = self.conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
        let fallback_time = saved_at.unwrap_or_else(Utc::now);
        let limit = if limit == 0 { -1 } else { i64::try_from(limit).unwrap_or(i64::MAX) };
        let mut stmt = self.conn.prepare(
            "SELECT key, id, fields, pairs FROM
               (SELECT key, id, fields, pairs FROM captures ORDER BY key DESC LIMIT ?1)
             ORDER BY key",
        )?;
        let mut rows = stmt.query([limit])?;
        let (mut captures, mut stored, mut skipped) = (Vec::new(), Vec::new(), 0usize);
        while let Some(r) = rows.next()? {
            let (key, id): (i64, u32) = (r.get(0)?, r.get(1)?);
            let fields: String = r.get(2)?;
            let pairs: Vec<u8> = r.get(3)?;
            match decode(&fields, &pairs, fallback_time) {
                Ok(c) => {
                    captures.push(c);
                    stored.push(StoredRow { key, id });
                }
                Err(e) => {
                    tracing::warn!("Session: skipping unreadable capture (row {key}): {e}");
                    skipped += 1;
                }
            }
        }
        let mut loaded = finish_load(Some(version), kat_version, saved_at, next_capture_id, captures, skipped);
        loaded.rows = stored;
        loaded.total = self.count()?;
        Ok(loaded)
    }

    /// Add `captures` as new rows, in one transaction (the import of session.json).
    pub fn import(&mut self, captures: &[Capture], next_capture_id: u32) -> Result<usize, String> {
        let tx = self.conn.transaction().map_err(|e| e.to_string())?;
        for c in captures {
            let row = encode(c)?;
            insert_row(&tx, c, &row).map_err(|e| e.to_string())?;
        }
        write_meta(&tx, next_capture_id).map_err(|e| e.to_string())?;
        tx.commit().map_err(|e| e.to_string())?;
        Ok(captures.len())
    }
}

// ─── Loading ─────────────────────────────────────────────────────────────────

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
    /// Format version: session.db's schema version, session.json's `version` field (0 when absent).
    pub version: u32,
    pub kat_version: Option<String>,
    pub saved_at: Option<DateTime<Utc>>,
    /// At least one more than the highest capture id.
    pub next_capture_id: u32,
    /// Captures, oldest first, ids unique and non-zero.
    pub captures: Vec<Capture>,
    /// Captures that could not be parsed and were skipped.
    pub skipped: usize,
    /// The rows of `captures` (same order); empty for a session.json.
    pub rows: Vec<StoredRow>,
    /// Captures saved in all: session.db's rows, also those not loaded.
    pub total: usize,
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

/// Fast path: a well-formed session.json (everything KAT wrote) parses straight into captures.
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

/// Make ids unique and non-zero (the UI and every command address captures by id) and compute
/// the next free id.
fn finish_load(
    version: Option<u32>,
    kat_version: Option<String>,
    saved_at: Option<DateTime<Utc>>,
    next_capture_id: Option<u32>,
    mut captures: Vec<Capture>,
    skipped: usize,
) -> LoadedSession {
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
        version: version.unwrap_or(0),
        kat_version,
        saved_at,
        next_capture_id: next,
        captures,
        skipped,
        rows: Vec::new(),
        total,
    }
}

/// Parse a session.json's contents: the typed fast path first, then (for older, newer or damaged
/// files) the lenient path that fills defaults and skips captures that still do not parse.
pub fn parse_session(json: &str) -> Result<LoadedSession, String> {
    if let Ok(f) = serde_json::from_str::<SessionFileTyped>(json) {
        if f.format == SESSION_FORMAT {
            return Ok(finish_load(f.version, f.kat_version, f.saved_at, f.next_capture_id, f.captures, 0));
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
    Ok(finish_load(file.version, file.kat_version, saved_at, file.next_capture_id, captures, skipped))
}

/// Read the session.json at `path`.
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

// ─── Startup ─────────────────────────────────────────────────────────────────

/// What the saved session holds at startup, and what to tell the user about it ([`startup`]).
#[derive(Debug, Default)]
pub struct Startup {
    /// Captures to offer for restore: the newest `max_captures`.
    pub restore: Option<LoadedSession>,
    /// Whether this run may write session.db (not a newer KAT's, nor while session.json could not
    /// be moved into it).
    pub writable: bool,
    /// A problem, for the status bar's error line.
    pub error: Option<String>,
    /// News, for the status line.
    pub info: Option<String>,
}

/// Read the saved session at startup: import a session.json of KAT up to 1.44 into a new
/// session.db, keep an unreadable database aside, delete the rows beyond `keep` and load the newest
/// `max_captures`.
pub fn startup(paths: &SessionPaths, max_captures: usize, keep: usize) -> Startup {
    let mut out = Startup { writable: true, ..Startup::default() };
    if !paths.db.exists() && paths.legacy.exists() {
        migrate_legacy(paths, &mut out);
        if !out.writable {
            return out;
        }
    }
    let db = match SessionDb::open(&paths.db, false) {
        Ok(Some(db)) => db,
        Ok(None) => return out,
        Err(OpenError::Newer(v)) => {
            out.writable = false;
            out.error = Some(format!(
                "session.db was written by a newer KAT (format v{v}): it is left as it is, and this run does not autosave"
            ));
            return out;
        }
        Err(OpenError::NotASession(why)) => {
            tracing::warn!("Saved session {:?} unreadable: {}", paths.db, why);
            let kept = backup_db(paths).is_ok();
            out.error = Some(format!(
                "Saved session unreadable ({why}){}",
                if kept { "; kept as session.db.bak" } else { "" }
            ));
            return out;
        }
        Err(OpenError::Failed(why)) => {
            out.error = Some(format!("Could not open session.db ({why})"));
            return out;
        }
    };
    if let Err(e) = db.prune(keep) {
        tracing::warn!("session.db: could not delete the captures beyond session_keep: {e}");
    }
    match db.load_newest(max_captures) {
        Ok(s) if s.captures.is_empty() && s.skipped > 0 => {
            out.error = Some(format!(
                "The saved session holds {} capture(s) this KAT cannot read (written by KAT {}); they stay in session.db",
                s.skipped,
                s.kat_version.as_deref().unwrap_or("?")
            ));
        }
        Ok(s) if s.captures.is_empty() => {}
        Ok(s) => out.restore = Some(s),
        Err(e) => out.error = Some(format!("Could not read session.db ({e})")),
    }
    out
}

/// Move the captures of a session.json into a new session.db, then rename the file
/// session.json.migrated. A file KAT cannot read is kept as session.json.bak, as before. When the
/// database cannot be written, its captures are offered from the file and this run does not
/// autosave, so nothing is lost and the next start tries again.
fn migrate_legacy(paths: &SessionPaths, out: &mut Startup) {
    let keep_aside = |out: &mut Startup, what: String| {
        let kept = fs::rename(&paths.legacy, &paths.legacy_backup).is_ok();
        out.error = Some(format!("{what}{}", if kept { "; kept as session.json.bak" } else { "" }));
    };
    let s = match load_session(&paths.legacy) {
        SessionLoad::Missing => return,
        SessionLoad::Unreadable(why) => {
            tracing::warn!("Saved session {:?} unreadable: {}", paths.legacy, why);
            return keep_aside(out, format!("Saved session unreadable ({why})"));
        }
        SessionLoad::Loaded(s) if s.captures.is_empty() && !nothing_to_restore(&s) => {
            let what = match s.skipped {
                0 => "nothing this KAT can read".to_string(),
                n => format!("{n} capture(s) this KAT cannot read"),
            };
            return keep_aside(
                out,
                format!(
                    "The saved session holds {what} (written by KAT {}, format v{})",
                    s.kat_version.as_deref().unwrap_or("?"),
                    s.version
                ),
            );
        }
        SessionLoad::Loaded(s) => s,
    };
    let imported = SessionDb::open(&paths.db, true)
        .map_err(|e| e.to_string())
        .and_then(|db| db.ok_or_else(|| "session.db was not created".to_string()))
        .and_then(|mut db| db.import(&s.captures, s.next_capture_id));
    match imported {
        Ok(n) => {
            if let Err(e) = fs::rename(&paths.legacy, &paths.legacy_migrated) {
                tracing::warn!("session.json is in session.db, but could not be renamed: {e}");
            }
            tracing::info!("Moved {n} capture(s) from session.json into session.db");
            if n > 0 {
                let mut info = format!(
                    "Moved {n} saved capture(s) from session.json into session.db (the file is kept as session.json.migrated)"
                );
                if s.skipped > 0 {
                    info.push_str(&format!("; {} unreadable stay in it", s.skipped));
                }
                out.info = Some(info);
            }
        }
        Err(e) => {
            // The half-made database holds nothing: removed, so the next start imports again.
            for path in with_journals(&paths.db) {
                let _ = remove_if_exists(&path);
            }
            out.writable = false;
            out.error = Some(format!(
                "Could not move session.json into session.db ({e}); session.json is untouched and this run does not autosave"
            ));
            out.restore = (!s.captures.is_empty()).then_some(s);
        }
    }
}

/// Add a loaded session's captures to `captures`, renumbering any id that is already taken (and
/// the restored captures' references to it: rtl_433's [crate::classify::rules::Verdict::CopyOf]),
/// and move `next_capture_id` past every id. Returns the restored captures' ids, in order.
pub fn restore_into(captures: &mut Vec<Capture>, next_capture_id: &mut u32, session: LoadedSession) -> Vec<u32> {
    let mut taken: HashSet<u32> = captures.iter().map(|c| c.id).collect();
    let mut next = (*next_capture_id)
        .max(session.next_capture_id)
        .max(captures.iter().chain(&session.captures).map(|c| c.id).max().unwrap_or(0).saturating_add(1))
        .max(1);
    let mut ids = Vec::with_capacity(session.captures.len());
    let mut renumbered = HashMap::new();
    for mut c in session.captures {
        if !taken.insert(c.id) {
            renumbered.insert(c.id, next);
            c.id = next;
            taken.insert(next);
            next = next.saturating_add(1);
        }
        ids.push(c.id);
        captures.push(c);
    }
    let first = captures.len() - ids.len();
    for outcome in captures[first..].iter_mut().filter_map(|c| c.rtl433.as_mut()) {
        if let Some(crate::classify::rules::Verdict::CopyOf(id)) = &mut outcome.hidden {
            if let Some(&new) = renumbered.get(id) {
                *id = new;
            }
        }
    }
    *next_capture_id = next;
    ids
}

// ─── Autosave bookkeeping ────────────────────────────────────────────────────

/// Cheap fingerprint of one capture: every field KAT changes after the capture is added (decode
/// fields after a PSA key recovery, user metadata, rtl_433's outcome) and its id; raw pairs never
/// change after capture, so their length stands for them. A field missed here is still saved by
/// the next other change of the capture.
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

    /// A batch for the state with this fingerprint was handed to the writer.
    pub fn mark_written(&mut self, fingerprint: u64, now: Instant) {
        self.saved = Some(fingerprint);
        self.last_write = Some(now);
    }
}

/// What session.db holds of the list's captures: each one's [`capture_fingerprint`] when it was
/// last handed to the writer. [`SavedRows::changes`] is the batch that brings the database to the
/// list: the captures that are new or changed, and the ids that left the list.
#[derive(Debug, Default)]
pub struct SavedRows {
    saved: HashMap<u32, u64>,
}

impl SavedRows {
    /// Restored captures are in the database as they are, unless they were renumbered: their rows
    /// still hold the old id, so they are written again (`stored_ids`: each one's id in its row).
    pub fn restored(&mut self, captures: &[Capture], stored_ids: &[u32]) {
        for (c, &stored) in captures.iter().zip(stored_ids) {
            if c.id == stored {
                self.saved.insert(c.id, capture_fingerprint(c));
            }
        }
    }

    /// The batch that brings session.db to `captures`; from now on that is what it holds.
    pub fn changes(&mut self, captures: &[Capture], next_capture_id: u32) -> SaveBatch {
        let mut now = HashMap::with_capacity(captures.len());
        let mut upserts = Vec::new();
        for c in captures {
            let fp = capture_fingerprint(c);
            if self.saved.get(&c.id) != Some(&fp) {
                upserts.push(c.clone());
            }
            now.insert(c.id, fp);
        }
        let mut deletes: Vec<u32> = self.saved.keys().filter(|id| !now.contains_key(id)).copied().collect();
        deletes.sort_unstable();
        self.saved = now;
        SaveBatch { upserts, deletes, next_capture_id }
    }

    /// Nothing is saved (after `:clear`): the next batch writes every capture.
    pub fn forget(&mut self) {
        self.saved.clear();
    }
}

// ─── Background writer ───────────────────────────────────────────────────────

/// What a write changes: captures to add or update (by id), ids whose rows go, the next id.
#[derive(Debug, Default, Clone)]
pub struct SaveBatch {
    pub upserts: Vec<Capture>,
    pub deletes: Vec<u32>,
    pub next_capture_id: u32,
}

impl SaveBatch {
    /// `self`, then `later`: one batch that does both (a failed batch is retried with the next).
    fn then(mut self, later: SaveBatch) -> SaveBatch {
        let gone: HashSet<u32> = later.deletes.iter().copied().collect();
        let renewed: HashSet<u32> = later.upserts.iter().map(|c| c.id).collect();
        self.upserts.retain(|c| !gone.contains(&c.id) && !renewed.contains(&c.id));
        self.upserts.extend(later.upserts);
        self.deletes.extend(later.deletes);
        self.next_capture_id = self.next_capture_id.max(later.next_capture_id);
        self
    }
}

/// Work for the writer thread.
#[derive(Debug)]
pub enum WriteJob {
    /// Restored captures (id, row key): their changes update these rows.
    Adopt(Vec<(u32, i64)>),
    /// Write this batch.
    Save(SaveBatch),
    /// Delete every file that holds saved captures ([`remove_session_files`]).
    Clear,
}

/// The writer thread's state: the open database and the row of each capture of the list.
struct Writer {
    paths: SessionPaths,
    keep: usize,
    db: Option<SessionDb>,
    rows: HashMap<u32, i64>,
    /// A batch that failed, retried with the next one.
    failed: Option<SaveBatch>,
}

impl Writer {
    fn run(&mut self, jobs: Vec<WriteJob>, errors: &Sender<String>) {
        for job in jobs {
            match job {
                WriteJob::Adopt(rows) => self.rows.extend(rows),
                WriteJob::Save(batch) => {
                    let batch = match self.failed.take() {
                        Some(failed) => failed.then(batch),
                        None => batch,
                    };
                    if let Err(e) = self.save(&batch) {
                        self.failed = Some(batch);
                        let _ = errors.send(format!("session autosave failed: {e}"));
                    }
                }
                WriteJob::Clear => {
                    // Closing the connection first: SQLite would recreate the files it holds.
                    self.db = None;
                    self.rows.clear();
                    self.failed = None;
                    if let Err(e) = remove_session_files(&self.paths) {
                        let _ = errors.send(format!("could not delete the saved session: {e}"));
                    }
                }
            }
        }
    }

    /// One transaction; the rows of the list change only when it commits.
    fn save(&mut self, batch: &SaveBatch) -> Result<(), String> {
        if self.db.is_none() {
            self.db = SessionDb::open(&self.paths.db, true).map_err(|e| e.to_string())?;
        }
        let Some(db) = self.db.as_mut() else {
            return Err("session.db was not created".to_string());
        };
        let mut rows = self.rows.clone();
        let tx = db.conn.transaction().map_err(|e| e.to_string())?;
        for id in &batch.deletes {
            if let Some(key) = rows.remove(id) {
                tx.execute("DELETE FROM captures WHERE key = ?1", [key]).map_err(|e| e.to_string())?;
            }
        }
        for c in &batch.upserts {
            let row = encode(c)?;
            let updated = match rows.get(&c.id) {
                Some(&key) => update_row(&tx, key, c, &row).map_err(|e| e.to_string())?,
                None => false,
            };
            if !updated {
                let key = insert_row(&tx, c, &row).map_err(|e| e.to_string())?;
                rows.insert(c.id, key);
            }
        }
        write_meta(&tx, batch.next_capture_id).map_err(|e| e.to_string())?;
        if let Some(cut) = prune_rows(&tx, self.keep).map_err(|e| e.to_string())? {
            rows.retain(|_, key| *key > cut);
        }
        tx.commit().map_err(|e| e.to_string())?;
        self.rows = rows;
        Ok(())
    }
}

/// Background thread that performs [`WriteJob`]s in order; a batch that fails is retried with the
/// next one. Errors come back through [`SessionWriter::poll_errors`]. Dropping the writer (or
/// [`SessionWriter::finish`]) waits for the queued work.
pub struct SessionWriter {
    tx: Option<Sender<WriteJob>>,
    errors: Receiver<String>,
    handle: Option<JoinHandle<()>>,
}

impl SessionWriter {
    /// Start the writer for the database in `paths`, keeping its newest `keep` captures (0 = all).
    pub fn spawn(paths: SessionPaths, keep: usize) -> Self {
        let (tx, rx) = mpsc::channel::<WriteJob>();
        let (err_tx, errors) = mpsc::channel::<String>();
        let handle = std::thread::Builder::new()
            .name("kat-session".to_string())
            .spawn(move || {
                let mut writer = Writer { paths, keep, db: None, rows: HashMap::new(), failed: None };
                while let Ok(first) = rx.recv() {
                    let mut jobs = vec![first];
                    jobs.extend(rx.try_iter());
                    writer.run(jobs, &err_tx);
                }
            })
            .ok();
        if handle.is_none() {
            tracing::warn!("Could not start the session writer thread; autosave is off");
        }
        Self { tx: handle.as_ref().map(|_| tx), errors, handle }
    }

    /// Queue a job (ignored if the thread is gone).
    pub fn send(&self, job: WriteJob) {
        if let Some(tx) = &self.tx {
            let _ = tx.send(job);
        }
    }

    /// Errors reported since the last call.
    pub fn poll_errors(&self) -> Vec<String> {
        self.errors.try_iter().collect()
    }

    /// Queue `last` (if any), then wait until every queued job is done.
    pub fn finish(&mut self, last: Option<WriteJob>) {
        if let Some(job) = last {
            self.send(job);
        }
        self.tx = None;
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for SessionWriter {
    fn drop(&mut self) {
        self.finish(None);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capture::{CaptureStatus, RfModulation, StoredLevelDuration};

    /// Fresh private directory under the system temp dir.
    fn temp_dir(tag: &str) -> PathBuf {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("kat_session_{}_{}_{}", tag, std::process::id(), n));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// A capture with every field set to a non-default value.
    fn full_capture(id: u32) -> Capture {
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
    fn sensor_outcome() -> crate::capture::Rtl433Outcome {
        let serde_json::Value::Object(fields) = serde_json::json!({"id": 185, "channel": 1, "temperature_C": 3.5}) else {
            unreachable!("a JSON object")
        };
        let message = crate::classify::rtl433::Message { protocol: 19, model: "Nexus-TH".to_string(), fields };
        crate::capture::Rtl433Outcome {
            messages: vec![message.clone(), message],
            hidden: Some(crate::classify::rules::Verdict::Repeated(0)),
        }
    }

    fn as_json(c: &Capture) -> serde_json::Value {
        serde_json::to_value(c).unwrap()
    }

    fn ids(captures: &[Capture]) -> Vec<u32> {
        captures.iter().map(|c| c.id).collect()
    }

    /// A session.json as KAT up to 1.44 wrote it.
    fn legacy_json(captures: &[Capture], next_capture_id: u32) -> String {
        serde_json::json!({
            "format": SESSION_FORMAT, "version": SESSION_VERSION, "kat_version": "1.44.1",
            "saved_at": "2026-11-04T10:31:00Z", "next_capture_id": next_capture_id, "captures": captures,
        })
        .to_string()
    }

    /// Write `captures` as new rows through a writer, and wait for it.
    fn save_all(paths: &SessionPaths, keep: usize, captures: &[Capture], next_capture_id: u32) {
        let mut w = SessionWriter::spawn(paths.clone(), keep);
        let batch = SaveBatch { upserts: captures.to_vec(), deletes: Vec::new(), next_capture_id };
        w.finish(Some(WriteJob::Save(batch)));
        assert!(w.poll_errors().is_empty());
    }

    fn load(paths: &SessionPaths, limit: usize) -> LoadedSession {
        let db = SessionDb::open(&paths.db, false).unwrap().expect("session.db exists");
        db.load_newest(limit).unwrap()
    }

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

        save_all(&paths, 0, &captures, 17);

        let loaded = load(&paths, 0);
        assert_eq!((loaded.version, loaded.next_capture_id, loaded.skipped, loaded.total), (SESSION_DB_VERSION, 17, 0, 3));
        assert_eq!(loaded.kat_version.as_deref(), Some(KAT_VERSION));
        assert!(loaded.saved_at.is_some());
        // Serde's own view of every field (including any field added to Capture later) is equal.
        assert_eq!(loaded.captures.len(), 3);
        for (a, b) in captures.iter().zip(&loaded.captures) {
            assert_eq!(as_json(a), as_json(b));
        }
        assert_eq!(loaded.captures[0].raw_pairs[49].duration_us, 250 + 49 * 7);
        assert_eq!(loaded.captures[2].rtl433, Some(sensor_outcome()));
        // The rows, oldest first, with the ids they hold.
        assert_eq!(loaded.rows.iter().map(|r| r.id).collect::<Vec<_>>(), vec![3, 4, 9]);
        assert!(loaded.rows.windows(2).all(|w| w[0].key < w[1].key));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_columns_hold_the_capture_for_queries() {
        let dir = temp_dir("columns");
        let paths = SessionPaths::in_dir(&dir);
        save_all(&paths, 0, &[full_capture(3)], 4);
        let conn = Connection::open(&paths.db).unwrap();
        let (id, time, freq, protocol, serial, fields): (u32, String, u32, String, u32, String) = conn
            .query_row("SELECT id, timestamp, frequency, protocol, serial, fields FROM captures", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?))
            })
            .unwrap();
        assert_eq!((id, freq, protocol.as_str(), serial), (3, 433_920_003, "VAG", 0x0ABC_DEF3));
        assert_eq!(time, "2026-11-04T10:31:07.123456789Z");
        // The fields are JSON without the pairs, which are compressed beside them.
        let fields: serde_json::Value = serde_json::from_str(&fields).unwrap();
        assert_eq!(fields["model"], "Golf");
        assert!(fields.get("raw_pairs").is_none());
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn the_database_is_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let dir = temp_dir("perms");
        let paths = SessionPaths::in_dir(&dir);
        save_all(&paths, 0, &[full_capture(1)], 2);
        let db = SessionDb::open(&paths.db, false).unwrap().unwrap();
        for path in with_journals(&paths.db).iter().filter(|p| p.exists()) {
            assert_eq!(fs::metadata(path).unwrap().permissions().mode() & 0o777, 0o600, "{path:?}");
        }
        drop(db);
        // A database made world-readable is owner-only again when KAT writes to it.
        fs::set_permissions(&paths.db, fs::Permissions::from_mode(0o644)).unwrap();
        save_all(&paths, 0, &[full_capture(2)], 3);
        assert_eq!(fs::metadata(&paths.db).unwrap().permissions().mode() & 0o777, 0o600);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_batch_holds_only_what_changed_and_what_left() {
        let mut rows = SavedRows::default();
        let mut list: Vec<Capture> = (1..=3).map(full_capture).collect();
        let first = rows.changes(&list, 4);
        assert_eq!((ids(&first.upserts), first.deletes.len()), (vec![1, 2, 3], 0));
        assert!(rows.changes(&list, 4).upserts.is_empty(), "nothing changed");
        list[1].model = Some("Passat".to_string());
        list.remove(0);
        let second = rows.changes(&list, 4);
        assert_eq!((ids(&second.upserts), second.deletes), (vec![2], vec![1]));
        rows.forget();
        assert_eq!(ids(&rows.changes(&list, 4).upserts), vec![2, 3], "after :clear every capture is written");
    }

    #[test]
    fn a_save_updates_and_deletes_only_rows_of_the_list() {
        let dir = temp_dir("window");
        let paths = SessionPaths::in_dir(&dir);
        // An earlier run saved five captures; this one restores the newest two.
        save_all(&paths, 0, &(1..=5).map(full_capture).collect::<Vec<_>>(), 6);
        let mut loaded = load(&paths, 2);
        assert_eq!((ids(&loaded.captures), loaded.total), (vec![4, 5], 5));
        let stored = std::mem::take(&mut loaded.rows);
        let mut list = Vec::new();
        let mut next = 1;
        let restored = restore_into(&mut list, &mut next, loaded);
        let mut rows = SavedRows::default();
        rows.restored(&list, &stored.iter().map(|r| r.id).collect::<Vec<_>>());

        // One restored capture is deleted, the other changed, and a new one arrives.
        list.remove(0);
        list[0].model = Some("Passat".to_string());
        list.push(full_capture(6));
        let mut w = SessionWriter::spawn(paths.clone(), 0);
        w.send(WriteJob::Adopt(restored.iter().zip(&stored).map(|(&id, r)| (id, r.key)).collect()));
        w.finish(Some(WriteJob::Save(rows.changes(&list, 7))));
        assert!(w.poll_errors().is_empty());

        // The three captures not restored are still there; #5 was updated in its row, not added.
        let all = load(&paths, 0);
        assert_eq!(ids(&all.captures), vec![1, 2, 3, 5, 6]);
        assert_eq!(all.captures[3].model.as_deref(), Some("Passat"));
        assert_eq!(all.rows[3].key, stored[1].key);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_renumbered_capture_rewrites_its_row() {
        let mut rows = SavedRows::default();
        let restored = vec![full_capture(4), full_capture(9)];
        // The second was #5 in its row: renumbered on restore, so it is written again.
        rows.restored(&restored, &[4, 5]);
        assert_eq!(ids(&rows.changes(&restored, 10).upserts), vec![9]);
    }

    #[test]
    fn session_keep_keeps_the_newest() {
        let dir = temp_dir("keep");
        let paths = SessionPaths::in_dir(&dir);
        let list: Vec<Capture> = (1..=5).map(full_capture).collect();
        let mut rows = SavedRows::default();
        let mut w = SessionWriter::spawn(paths.clone(), 3);
        w.send(WriteJob::Save(rows.changes(&list, 6)));
        // #1 lost its row to the limit; changed, it is saved again as the newest.
        let mut list = list;
        list[0].model = Some("Passat".to_string());
        w.finish(Some(WriteJob::Save(rows.changes(&list, 6))));
        assert!(w.poll_errors().is_empty());
        assert_eq!(ids(&load(&paths, 0).captures), vec![4, 5, 1]);
        // The start applies a smaller limit at once.
        let db = SessionDb::open(&paths.db, false).unwrap().unwrap();
        db.prune(1).unwrap();
        assert_eq!(db.count().unwrap(), 1);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn two_kats_do_not_overwrite_each_other() {
        let dir = temp_dir("two");
        let paths = SessionPaths::in_dir(&dir);
        let mut a = SessionWriter::spawn(paths.clone(), 0);
        let mut b = SessionWriter::spawn(paths.clone(), 0);
        let batch = || SaveBatch { upserts: (1..=3).map(full_capture).collect(), deletes: Vec::new(), next_capture_id: 4 };
        a.send(WriteJob::Save(batch()));
        b.send(WriteJob::Save(batch()));
        a.finish(None);
        b.finish(None);
        assert!(a.poll_errors().is_empty() && b.poll_errors().is_empty());
        let loaded = load(&paths, 0);
        assert_eq!(loaded.total, 6);
        // The same ids twice: made unique when they are loaded.
        assert_eq!(ids(&loaded.captures), vec![1, 2, 3, 4, 5, 6]);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_failed_save_is_retried_with_the_next() {
        let dir = temp_dir("retry");
        let paths = SessionPaths::in_dir(&dir);
        // The database's path is a directory: the first save fails.
        fs::create_dir_all(paths.db.join("inner")).unwrap();
        let (err_tx, errors) = mpsc::channel();
        let mut w = Writer { paths: paths.clone(), keep: 0, db: None, rows: HashMap::new(), failed: None };
        let mut rows = SavedRows::default();
        let mut list: Vec<Capture> = (1..=3).map(full_capture).collect();
        w.run(vec![WriteJob::Save(rows.changes(&list, 4))], &err_tx);
        assert_eq!(errors.try_iter().count(), 1);
        // The next batch holds only #4, and one capture left the list; the failed one comes along.
        fs::remove_dir_all(&paths.db).unwrap();
        list.remove(1);
        list.push(full_capture(4));
        w.run(vec![WriteJob::Save(rows.changes(&list, 5))], &err_tx);
        assert_eq!(errors.try_iter().count(), 0);
        assert_eq!(ids(&load(&paths, 0).captures), vec![1, 3, 4]);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn batches_merge_in_order() {
        let first = SaveBatch { upserts: vec![full_capture(1), full_capture(2)], deletes: vec![7], next_capture_id: 3 };
        let mut renewed = full_capture(2);
        renewed.model = Some("Passat".to_string());
        let later = SaveBatch { upserts: vec![renewed], deletes: vec![1], next_capture_id: 4 };
        let both = first.then(later);
        assert_eq!((ids(&both.upserts), both.deletes, both.next_capture_id), (vec![2], vec![7, 1], 4));
        assert_eq!(both.upserts[0].model.as_deref(), Some("Passat"));
    }

    #[test]
    fn startup_moves_session_json_into_the_database_once() {
        let dir = temp_dir("migrate");
        let paths = SessionPaths::in_dir(&dir);
        let json = legacy_json(&[full_capture(1), full_capture(2)], 3);
        let mut v: serde_json::Value = serde_json::from_str(&json).unwrap();
        v["captures"].as_array_mut().unwrap().push(serde_json::json!({"id": 9, "status": "Bogus", "frequency": 1}));
        fs::write(&paths.legacy, v.to_string()).unwrap();

        let start = startup(&paths, 100, 0);
        assert!(start.writable && start.error.is_none(), "{:?}", start.error);
        let info = start.info.unwrap_or_default();
        assert!(info.contains("Moved 2 saved capture(s)") && info.contains("1 unreadable"), "{info}");
        assert_eq!(ids(&start.restore.expect("offered").captures), vec![1, 2]);
        assert!(!paths.legacy.exists() && paths.legacy_migrated.exists());
        // The next start reads the database and imports nothing again.
        let again = startup(&paths, 100, 0);
        assert!(again.info.is_none());
        assert_eq!(again.restore.expect("offered").total, 2);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn startup_keeps_an_unreadable_session_json_aside() {
        let dir = temp_dir("legacybad");
        let paths = SessionPaths::in_dir(&dir);
        fs::write(&paths.legacy, "garbage").unwrap();
        let start = startup(&paths, 100, 0);
        assert!(start.restore.is_none() && start.writable);
        assert!(start.error.unwrap_or_default().contains("kept as session.json.bak"));
        assert!(paths.legacy_backup.exists() && !paths.legacy.exists() && !paths.db.exists());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn startup_keeps_an_unreadable_database_aside() {
        let dir = temp_dir("dbbad");
        let paths = SessionPaths::in_dir(&dir);
        fs::write(&paths.db, "this is not a database, and it is long enough to be read as a header ......").unwrap();
        let start = startup(&paths, 100, 0);
        assert!(start.restore.is_none() && start.writable);
        assert!(start.error.unwrap_or_default().contains("kept as session.db.bak"));
        assert!(paths.db_backup.exists() && !paths.db.exists());

        // Another program's SQLite database is not taken for KAT's either.
        let other = Connection::open(&paths.db).unwrap();
        other.execute_batch("CREATE TABLE notes (text TEXT)").unwrap();
        drop(other);
        assert!(matches!(SessionDb::open(&paths.db, false), Err(OpenError::NotASession(_))));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn startup_leaves_a_newer_database_alone() {
        let dir = temp_dir("newer");
        let paths = SessionPaths::in_dir(&dir);
        save_all(&paths, 0, &[full_capture(1)], 2);
        Connection::open(&paths.db).unwrap().pragma_update(None, "user_version", 2).unwrap();
        let start = startup(&paths, 100, 0);
        assert!(!start.writable && start.restore.is_none());
        assert!(start.error.unwrap_or_default().contains("newer KAT (format v2)"));
        assert!(paths.db.exists() && !paths.db_backup.exists());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn unreadable_rows_are_skipped_and_stay() {
        let dir = temp_dir("badrow");
        let paths = SessionPaths::in_dir(&dir);
        save_all(&paths, 0, &[full_capture(1)], 2);
        let conn = Connection::open(&paths.db).unwrap();
        conn.execute(
            "INSERT INTO captures (id, timestamp, frequency, fields, pairs) VALUES (2, 'x', 1, '{\"status\": 7}', x'00')",
            [],
        )
        .unwrap();
        let loaded = load(&paths, 0);
        assert_eq!((ids(&loaded.captures), loaded.skipped, loaded.total), (vec![1], 1, 2));
        // Only unreadable ones: nothing to offer, and they stay.
        conn.execute("DELETE FROM captures WHERE id = 1", []).unwrap();
        let start = startup(&paths, 100, 0);
        assert!(start.restore.is_none());
        assert!(start.error.unwrap_or_default().contains("1 capture(s) this KAT cannot read"));
        assert_eq!(SessionDb::open(&paths.db, false).unwrap().unwrap().count().unwrap(), 1);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn clear_removes_every_session_file() {
        let dir = temp_dir("clear");
        let paths = SessionPaths::in_dir(&dir);
        save_all(&paths, 0, &[full_capture(1)], 2);
        let old = [
            paths.legacy.clone(),
            paths.legacy_backup.clone(),
            paths.legacy_migrated.clone(),
            paths.db_backup.clone(),
            dir.join("session.json.tmp"),
            dir.join("session.json.tmp.4242"),
        ];
        let keep = [dir.join("session.json.tmp.notes"), dir.join("config.ini")];
        for f in old.iter().chain(&keep) {
            fs::write(f, b"x").unwrap();
        }
        assert!(session_files_exist(&paths));
        // Through the writer, as :clear does; a save queued after it starts a new database.
        let mut w = SessionWriter::spawn(paths.clone(), 0);
        w.send(WriteJob::Save(SaveBatch { upserts: vec![full_capture(2)], deletes: Vec::new(), next_capture_id: 3 }));
        w.send(WriteJob::Clear);
        w.finish(None);
        assert!(w.poll_errors().is_empty());
        assert!(!session_files_exist(&paths));
        assert!(with_journals(&paths.db).iter().chain(&old).all(|f| !f.exists()));
        assert!(keep.iter().all(|f| f.exists()));
        let mut w = SessionWriter::spawn(paths.clone(), 0);
        w.send(WriteJob::Clear);
        w.finish(Some(WriteJob::Save(SaveBatch { upserts: vec![full_capture(7)], deletes: Vec::new(), next_capture_id: 8 })));
        assert_eq!(ids(&load(&paths, 0).captures), vec![7]);
        drop(w);
        remove_session_files(&paths).unwrap();
        remove_session_files(&paths).unwrap(); // idempotent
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

        // Nothing at all this version can read (a newer capture form): kept, not imported as an
        // empty session.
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
            fs::write(&paths.legacy, bad).unwrap();
            assert!(matches!(load_session(&paths.legacy), SessionLoad::Unreadable(_)), "{bad:?}");
        }
        // Bad bytes that are not UTF-8.
        fs::write(&paths.legacy, [0xFFu8, 0xFE, 0x00, 0x7B]).unwrap();
        assert!(matches!(load_session(&paths.legacy), SessionLoad::Unreadable(_)));
        // One broken capture among good ones: the rest load, the broken one is counted.
        let mut v: serde_json::Value = serde_json::from_str(&legacy_json(&[full_capture(1), full_capture(2)], 3)).unwrap();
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
        let s = parse_session(&legacy_json(&[full_capture(4), full_capture(4), full_capture(2)], 1)).unwrap();
        assert_eq!(ids(&s.captures), vec![4, 5, 2]);
        assert_eq!(s.next_capture_id, 6);
    }

    #[test]
    fn restore_into_a_non_empty_list_keeps_ids_unique() {
        let loaded = parse_session(&legacy_json(&[full_capture(1), full_capture(2)], 3)).unwrap();
        let mut list = vec![full_capture(2)];
        let mut next = 3;
        assert_eq!(restore_into(&mut list, &mut next, loaded), vec![1, 3]);
        assert_eq!(ids(&list), vec![2, 1, 3]);
        assert_eq!(next, 4);
    }

    #[test]
    fn a_renumbered_capture_is_still_the_one_its_copy_names() {
        use crate::classify::rules::Verdict;
        let original = full_capture(2);
        let mut copy = full_capture(1);
        copy.rtl433 = Some(crate::capture::Rtl433Outcome { messages: Vec::new(), hidden: Some(Verdict::CopyOf(2)) });
        let loaded = parse_session(&legacy_json(&[copy, original], 3)).unwrap();
        let mut list = vec![full_capture(2)];
        let mut next = 3;

        restore_into(&mut list, &mut next, loaded);

        // The restored #2 became #3; the copy names it, not the #2 that was in the list.
        assert_eq!(ids(&list), vec![2, 1, 3]);
        assert_eq!(list[1].rtl433.as_ref().and_then(|o| o.hidden), Some(Verdict::CopyOf(3)));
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

    /// Diagnostic: size and times of a large session (1000 captures × 4096 pairs), and of one
    /// more capture saved into it.
    /// `cargo test session_db_times -- --ignored --nocapture` (add `--release` for release numbers)
    #[test]
    #[ignore]
    fn session_db_times() {
        let captures: Vec<Capture> = (1..=1000)
            .map(|id| {
                let mut c = full_capture(id);
                c.raw_pairs = (0..4096u32)
                    .map(|i| StoredLevelDuration { level: i % 2 == 0, duration_us: 200 + (i * 37) % 900 })
                    .collect();
                c
            })
            .collect();
        let dir = temp_dir("times");
        let paths = SessionPaths::in_dir(&dir);
        let mut rows = SavedRows::default();
        let t = Instant::now();
        let mut w = SessionWriter::spawn(paths.clone(), 0);
        w.finish(Some(WriteJob::Save(rows.changes(&captures, 1001))));
        let write_all = t.elapsed();
        let mut more = captures.clone();
        more.push(full_capture(1001));
        let t = Instant::now();
        let mut w = SessionWriter::spawn(paths.clone(), 0);
        w.send(WriteJob::Adopt(Vec::new()));
        w.finish(Some(WriteJob::Save(rows.changes(&more, 1002))));
        let write_one = t.elapsed();
        let size: u64 = with_journals(&paths.db).iter().filter_map(|p| fs::metadata(p).ok()).map(|m| m.len()).sum();
        let t = Instant::now();
        let loaded = load(&paths, 100);
        let load_100 = t.elapsed();
        eprintln!(
            "{} rows, {size} bytes; write all {write_all:?}, write one more {write_one:?}, load newest 100 {load_100:?}",
            loaded.total
        );
        let _ = fs::remove_dir_all(&dir);
    }
}
