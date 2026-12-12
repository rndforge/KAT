//! session.db, the store with `[session] session_db = true`: a SQLite database with one row per
//! capture, so an autosave writes only the captures that changed, not the whole list.
//!
//! **Schema** (version [`SESSION_DB_VERSION`] in `PRAGMA user_version`):
//!
//! ```text
//! meta(key TEXT PRIMARY KEY, value)   format = "kat-session", kat_version, saved_at, next_capture_id
//! captures(key INTEGER PRIMARY KEY AUTOINCREMENT,   the row's own key: display ids get renumbered
//!          id, timestamp, frequency, protocol, serial,   copies of the capture's fields, for queries
//!          fields TEXT,   the capture as its serde derive writes it, without raw_pairs
//!          pairs BLOB)    raw_pairs as serde JSON, deflate-compressed
//! ```
//!
//! A row that fails to parse is skipped, counted and left in the database.
//!
//! **Which rows**: the database keeps the newest `session_keep` captures (config; 0 = all); older
//! rows are deleted with every write. The start offers the newest `max_captures` of them. Rows are
//! changed or deleted only for captures of this run's list ([`SavedRows`], [`Writer`]): a row that
//! was not restored (declined, beyond `max_captures`, another KAT's, unreadable) stays.
//!
//! **Writes**: one transaction per batch, WAL journal, `synchronous = FULL`. The file is created
//! owner-only (0600: captures hold rolling codes); SQLite gives its `-wal` and `-shm` files the same
//! mode.
//!
//! **session.json** found at the start (written with `session_db = false`, or by KAT up to 1.44) is
//! moved in ([`SessionDb::import`]) and then kept as `session.json.migrated` ([`retire_json`]).

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::Sender;
use std::time::{Duration, Instant};

use chrono::{DateTime, SecondsFormat, Utc};
use rusqlite::{params, Connection, ErrorCode, OpenFlags, OptionalExtension, Transaction, TransactionBehavior};

use super::json::{self, SessionLoad};
use super::{
    capture_fingerprint, fill_capture_defaults, finish_load, kept_as, remove_if_exists, remove_session_files,
    LoadedSession, Origin, ReadSession, SessionPaths, Startup, StoredRow, SESSION_BACKUP, SESSION_DB_BACKUP,
    SESSION_FORMAT, SESSION_MIGRATED,
};
use crate::capture::Capture;
use crate::classify::rtl433::Message;

/// session.db's schema version (`PRAGMA user_version`). A newer one is a newer KAT's: left alone.
pub const SESSION_DB_VERSION: u32 = 1;
/// How long a write waits for another KAT's transaction on the same database.
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);
/// Pause between two tries of the switch to WAL ([`set_wal`]).
const WAL_RETRY: Duration = Duration::from_millis(10);

const KAT_VERSION: &str = env!("CARGO_PKG_VERSION");

/// A database file and the journal files SQLite keeps beside it.
pub(super) fn with_journals(db: &Path) -> [PathBuf; 3] {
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

fn rename_if_exists(from: &Path, to: &Path) -> io::Result<()> {
    match fs::rename(from, to) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Move session.db (and its journals) to the backup name, replacing an older backup.
fn backup_db(paths: &SessionPaths) -> io::Result<()> {
    for old in with_journals(&paths.db_backup) {
        remove_if_exists(&old)?;
    }
    for (from, to) in with_journals(&paths.db).iter().zip(&with_journals(&paths.db_backup)) {
        rename_if_exists(from, to)?;
    }
    Ok(())
}

/// Delete session.db and its journals (a database this run created and could not fill).
fn remove_db(paths: &SessionPaths) {
    for path in with_journals(&paths.db) {
        if let Err(e) = remove_if_exists(&path) {
            tracing::warn!("Could not remove {path:?}: {e}");
        }
    }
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

/// Switch the database to WAL; returns the journal mode it is in. Two KATs opening a new database
/// at once can each hold a read lock while waiting for the other's to go: SQLite then answers
/// "locked" at once instead of waiting (the busy timeout does not apply), so the switch is tried
/// again until [`BUSY_TIMEOUT`].
fn set_wal(conn: &Connection) -> Result<String, OpenError> {
    let start = Instant::now();
    loop {
        match conn.pragma_update_and_check(None, "journal_mode", "WAL", |r| r.get(0)) {
            Ok(mode) => return Ok(mode),
            Err(e) if e.sqlite_error_code() == Some(ErrorCode::DatabaseBusy) && start.elapsed() < BUSY_TIMEOUT => {
                std::thread::sleep(WAL_RETRY);
            }
            Err(e) => return Err(open_error_in("journal mode")(e)),
        }
    }
}

/// [`open_error`], saying which step of opening failed (for kat.log and the status bar).
fn open_error_in(step: &'static str) -> impl Fn(rusqlite::Error) -> OpenError {
    move |e| match open_error(e) {
        OpenError::Failed(why) => OpenError::Failed(format!("{step}: {why}")),
        other => other,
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
        // Before the first read: another KAT creating the database holds a lock for a moment.
        conn.busy_timeout(BUSY_TIMEOUT).map_err(open_error)?;
        // Reading the header is what tells a file that is not a database apart.
        let version: u32 =
            conn.pragma_query_value(None, "user_version", |r| r.get(0)).map_err(open_error_in("schema version"))?;
        if version > SESSION_DB_VERSION {
            return Err(OpenError::Newer(version));
        }
        let journal = set_wal(&conn)?;
        if !journal.eq_ignore_ascii_case("wal") {
            // Some filesystems (network shares) refuse WAL; the rollback journal is as safe, only slower.
            tracing::warn!("session.db: journal mode {journal}, not WAL");
        }
        conn.pragma_update(None, "synchronous", "FULL").map_err(open_error_in("synchronous"))?;
        Self::create_schema(&mut conn)?;
        Ok(Some(Self { conn }))
    }

    /// Open `path` only to read it (`Ok(None)`: no database, or an empty file): nothing is written,
    /// not even the journal mode. For the captures offered with session.json as the store.
    pub fn open_read_only(path: &Path) -> Result<Option<Self>, OpenError> {
        if !path.exists() {
            return Ok(None);
        }
        let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX)
            .map_err(open_error)?;
        conn.busy_timeout(BUSY_TIMEOUT).map_err(open_error)?;
        let version: u32 = conn.pragma_query_value(None, "user_version", |r| r.get(0)).map_err(open_error)?;
        if version > SESSION_DB_VERSION {
            return Err(OpenError::Newer(version));
        }
        if version == 0 {
            let tables: i64 = conn
                .query_row("SELECT count(*) FROM sqlite_master WHERE type = 'table'", [], |r| r.get(0))
                .map_err(open_error)?;
            if tables == 0 {
                return Ok(None);
            }
            return Err(OpenError::NotASession("a SQLite database, but not KAT's".to_string()));
        }
        let db = Self { conn };
        let format = db.meta_text("format").map_err(open_error)?;
        if format.as_deref() != Some(SESSION_FORMAT) {
            return Err(OpenError::NotASession(format!("format is {format:?}, not {SESSION_FORMAT:?}")));
        }
        Ok(Some(db))
    }

    /// Create the tables of an empty database; check that a non-empty one is KAT's. In one
    /// immediate transaction, so two KATs starting together do not both create them.
    fn create_schema(conn: &mut Connection) -> Result<(), OpenError> {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(open_error_in("schema transaction"))?;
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

    /// Captures in the rows before `key`.
    pub fn count_before(&self, key: i64) -> rusqlite::Result<usize> {
        let n: i64 = self.conn.query_row("SELECT count(*) FROM captures WHERE key < ?1", [key], |r| r.get(0))?;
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
        let mut loaded = finish_load(ReadSession {
            origin: Origin::Database,
            version: Some(version),
            kat_version,
            saved_at,
            next_capture_id,
            captures,
            skipped,
        });
        loaded.rows = stored;
        loaded.total = self.count()?;
        Ok(loaded)
    }

    /// rtl_433's messages in the rows before `key` (the captures not offered). Parsed here, row by
    /// row: a row this KAT cannot read is left out (kat.log says so), as loading skips it.
    pub fn rtl433_messages_before(&self, key: i64) -> rusqlite::Result<Vec<Message>> {
        /// The one field wanted of a row's `fields`.
        #[derive(serde::Deserialize)]
        struct Rtl433Field {
            rtl433: Option<crate::capture::Rtl433Outcome>,
        }
        let mut stmt =
            self.conn.prepare("SELECT key, fields FROM captures WHERE key < ?1 AND instr(fields, '\"rtl433\"') > 0")?;
        let mut rows = stmt.query([key])?;
        let mut messages = Vec::new();
        while let Some(r) = rows.next()? {
            let key: i64 = r.get(0)?;
            let read = r.get::<_, String>(1).map_err(|e| e.to_string()).and_then(|fields| {
                serde_json::from_str::<Rtl433Field>(&fields).map_err(|e| e.to_string())
            });
            match read {
                Ok(Rtl433Field { rtl433: Some(outcome) }) => messages.extend(outcome.messages),
                Ok(Rtl433Field { rtl433: None }) => {}
                Err(e) => tracing::warn!("Session: rtl_433's messages of row {key} are unreadable: {e}"),
            }
        }
        Ok(messages)
    }

    /// Move the captures of a session.json in, in one transaction. A capture already in the
    /// database (restored from it while session.json was the store) updates its row with what
    /// session.json holds, the newer state; the others are added. Returns how many were added and
    /// how many updated.
    ///
    /// "Already in the database" is a row from before the import with the same time, frequency and
    /// raw pairs (they never change after capture), each row matched once, one with the same id
    /// first. Time and frequency alone are not enough: every decode of one burst has the burst's
    /// (`app::rx`), and a .fob imported twice has its file's. A capture this misses (its pairs
    /// compressed differently by another build) is added again: a duplicate row, never a lost one.
    pub fn import(&mut self, captures: &[Capture], next_capture_id: u32) -> Result<(usize, usize), String> {
        let tx = self.conn.transaction().map_err(|e| e.to_string())?;
        let before: i64 = tx
            .query_row("SELECT coalesce(max(key), 0) FROM captures", [], |r| r.get(0))
            .map_err(|e| e.to_string())?;
        let mut used = HashSet::new();
        let (mut added, mut updated) = (0, 0);
        for c in captures {
            let row = encode(c)?;
            let candidates: Vec<i64> = {
                let mut stmt = tx
                    .prepare_cached(
                        "SELECT key FROM captures
                         WHERE timestamp = ?1 AND frequency = ?2 AND pairs = ?3 AND key <= ?4
                         ORDER BY id = ?5 DESC, key",
                    )
                    .map_err(|e| e.to_string())?;
                let keys = stmt
                    .query_map(
                        params![sortable_time(&c.timestamp), c.frequency, row.pairs, before, c.id],
                        |r| r.get(0),
                    )
                    .map_err(|e| e.to_string())?;
                keys.collect::<rusqlite::Result<_>>().map_err(|e| e.to_string())?
            };
            match candidates.into_iter().find(|key| !used.contains(key)) {
                Some(key) => {
                    update_row(&tx, key, c, &row).map_err(|e| e.to_string())?;
                    used.insert(key);
                    updated += 1;
                }
                None => {
                    insert_row(&tx, c, &row).map_err(|e| e.to_string())?;
                    added += 1;
                }
            }
        }
        write_meta(&tx, next_capture_id).map_err(|e| e.to_string())?;
        tx.commit().map_err(|e| e.to_string())?;
        Ok((added, updated))
    }
}

/// The newest `max_captures` captures of session.db, if it holds any: what the start offers with
/// session.json as the store and no session.json yet. The database is only read.
pub fn newest(paths: &SessionPaths, max_captures: usize) -> Result<Option<LoadedSession>, String> {
    let Some(db) = SessionDb::open_read_only(&paths.db).map_err(|e| e.to_string())? else {
        return Ok(None);
    };
    let s = db.load_newest(max_captures).map_err(|e| e.to_string())?;
    Ok((!s.captures.is_empty()).then_some(s))
}

/// How many captures session.db holds in the rows before `key` (0 without a session.db). The
/// database is only read.
pub fn count_before(paths: &SessionPaths, key: i64) -> Result<usize, String> {
    match SessionDb::open_read_only(&paths.db).map_err(|e| e.to_string())? {
        Some(db) => db.count_before(key).map_err(|e| e.to_string()),
        None => Ok(0),
    }
}

// ─── Startup ─────────────────────────────────────────────────────────────────

/// Read the saved session at startup: move a session.json into the database, keep an unreadable
/// database aside, delete the rows beyond `keep` and load the newest `max_captures`.
pub fn startup(paths: &SessionPaths, max_captures: usize, keep: usize, rtl433_devices: bool) -> Startup {
    let mut out = Startup { writable: true, ..Startup::default() };
    let json = read_json(paths, &mut out);
    let created = !paths.db.exists();
    let Some(mut db) = open_at_startup(paths, json.is_some(), &mut out) else {
        if let Some(s) = json {
            // Its captures are offered from the file, and nothing is saved: the next start tries again.
            out.writable = false;
            out.info = Some("session.json stays as it is, and this run does not autosave".to_string());
            out.restore = (!s.captures.is_empty()).then(|| s.newest(max_captures));
        }
        return out;
    };
    if let Some(s) = json {
        if let Err(e) = import_json(paths, &mut db, &s, &mut out) {
            if created {
                // The new database holds nothing: removed, so the next start imports again.
                drop(db);
                remove_db(paths);
            }
            out.writable = false;
            out.report(format!(
                "Could not move session.json into session.db ({e}); session.json is untouched and this run does not autosave"
            ));
            out.restore = (!s.captures.is_empty()).then(|| s.newest(max_captures));
            return out;
        }
    }
    if let Err(e) = db.prune(keep) {
        out.report(format!("Could not delete the captures of session.db beyond session_keep ({e})"));
    }
    match db.load_newest(max_captures) {
        Ok(s) if s.captures.is_empty() && s.skipped > 0 => out.report(format!(
            "The saved session holds {} capture(s) this KAT cannot read (written by KAT {}); they stay in session.db",
            s.skipped,
            s.kat_version.as_deref().unwrap_or("?")
        )),
        Ok(s) if s.captures.is_empty() => {}
        Ok(mut s) => {
            let oldest = s.rows.first().map(|r| r.key);
            match oldest.filter(|_| rtl433_devices).map(|key| db.rtl433_messages_before(key)) {
                Some(Ok(messages)) => s.unrestored_rtl433 = messages,
                Some(Err(e)) => out.report(format!(
                    "Could not read the rtl_433 devices of session.db's older captures ({e}); one_per_device may keep another capture of them"
                )),
                None => {}
            }
            out.restore = Some(s);
        }
        Err(e) => out.report(format!("Could not read session.db ({e})")),
    }
    out
}

/// A session.json to move into the database. One KAT cannot read is kept as session.json.bak, as
/// with session.json as the store.
fn read_json(paths: &SessionPaths, out: &mut Startup) -> Option<LoadedSession> {
    let keep_aside = |out: &mut Startup, what: String| {
        let kept = kept_as(json::backup_session(paths), SESSION_BACKUP);
        out.report(format!("{what}{kept}"));
    };
    match json::load_session(&paths.json) {
        SessionLoad::Missing => None,
        SessionLoad::Unreadable(why) => {
            keep_aside(out, format!("Saved session unreadable ({why})"));
            None
        }
        SessionLoad::Loaded(s) if s.captures.is_empty() && !json::nothing_to_restore(&s) => {
            keep_aside(out, json::unreadable_message(&s));
            None
        }
        SessionLoad::Loaded(s) => Some(s),
    }
}

/// Open session.db at startup (`create`: a session.json waits to be moved in), saying what went
/// wrong. A file that is not KAT's database is kept as session.db.bak.
fn open_at_startup(paths: &SessionPaths, create: bool, out: &mut Startup) -> Option<SessionDb> {
    match SessionDb::open(&paths.db, create) {
        Ok(db) => db,
        Err(OpenError::Newer(v)) => {
            out.writable = false;
            out.report(format!(
                "session.db was written by a newer KAT (format v{v}): it is left as it is, and this run does not autosave"
            ));
            None
        }
        Err(OpenError::NotASession(why)) => {
            let moved = backup_db(paths);
            let kept = moved.is_ok();
            out.report(format!("Saved session unreadable ({why}){}", kept_as(moved, SESSION_DB_BACKUP)));
            if !(kept && create) {
                return None;
            }
            // A session.json waiting to be moved in goes into a new database.
            match SessionDb::open(&paths.db, true) {
                Ok(db) => db,
                Err(e) => {
                    out.report(format!("Could not create a new session.db ({e})"));
                    None
                }
            }
        }
        Err(OpenError::Failed(why)) => {
            out.report(format!("Could not open session.db ({why})"));
            None
        }
    }
}

/// Move a session.json's captures in, then put the file out of the way ([`retire_json`]).
fn import_json(paths: &SessionPaths, db: &mut SessionDb, s: &LoadedSession, out: &mut Startup) -> Result<(), String> {
    let (added, updated) = db.import(&s.captures, s.next_capture_id)?;
    tracing::info!("session.json moved into session.db: {added} capture(s) added, {updated} updated");
    let kept = match retire_json(paths, s.skipped > 0) {
        Ok(kept) => kept,
        Err(e) => {
            // Left in place, the file would be moved in again at every start, its stale captures
            // over the newer rows; this run's rows stay as they are, so that changes nothing.
            out.writable = false;
            out.report(format!(
                "session.json is in session.db, but could not be renamed or removed ({e}); this run does not autosave"
            ));
            return Ok(());
        }
    };
    if added + updated > 0 || s.skipped > 0 {
        let mut info = format!("Moved session.json into session.db: {added} new capture(s)");
        if updated > 0 {
            info.push_str(&format!(", {updated} already in it (updated)"));
        }
        if s.skipped > 0 {
            info.push_str(&format!("; {} unreadable stay in the file", s.skipped));
        }
        if let Some(name) = kept {
            info.push_str(&format!("; the file is kept as {name}"));
        }
        out.info = Some(info);
    }
    Ok(())
}

/// Put a session.json whose captures are in session.db out of the way: kept as
/// session.json.migrated, a copy for safety. An earlier copy is not replaced: it may hold captures
/// this KAT cannot read, which are nowhere else. So with one there, a file that holds nothing the
/// database lacks (`unreadable` false) is removed, and one that does gets the next free name
/// (`session.json.migrated.2`, …). Returns the name it is kept as.
fn retire_json(paths: &SessionPaths, unreadable: bool) -> io::Result<Option<String>> {
    if !paths.json_migrated.exists() {
        fs::rename(&paths.json, &paths.json_migrated)?;
        return Ok(Some(SESSION_MIGRATED.to_string()));
    }
    if !unreadable {
        fs::remove_file(&paths.json)?;
        return Ok(None);
    }
    let name = (2u32..)
        .map(|n| format!("{SESSION_MIGRATED}.{n}"))
        .find(|name| !paths.json_migrated.with_file_name(name).exists())
        .ok_or_else(|| io::Error::other("no free name for the moved-in session.json"))?;
    fs::rename(&paths.json, paths.json_migrated.with_file_name(&name))?;
    Ok(Some(name))
}

// ─── Autosave bookkeeping ────────────────────────────────────────────────────

/// What session.db holds of the list's captures: each one's [`capture_fingerprint`] when it was
/// last handed to the writer. [`SavedRows::changes`] is the batch that brings the database to the
/// list: the captures that are new or changed, and the ids that left the list.
#[derive(Debug, Default)]
pub struct SavedRows {
    saved: HashMap<u32, u64>,
}

impl SavedRows {
    /// Restored captures are in the database as they are, unless they were renumbered: their rows
    /// still hold the old id, so they are written again (`stored`: each one's row, same order).
    pub fn restored(&mut self, captures: &[Capture], stored: &[StoredRow]) {
        for (c, row) in captures.iter().zip(stored) {
            if c.id == row.id {
                self.saved.insert(c.id, capture_fingerprint(c));
            }
        }
    }

    /// The batch that brings session.db to `captures`; from now on that is what it holds. A
    /// capture `held` back (it waits for rtl_433, `[rtl433] one_per_device`) is not written; a row
    /// it already has stays as it is.
    pub fn changes(&mut self, captures: &[Capture], next_capture_id: u32, held: &HashSet<u32>) -> SaveBatch {
        let mut now = HashMap::with_capacity(captures.len());
        let mut upserts = Vec::new();
        for c in captures {
            if held.contains(&c.id) {
                if let Some(&fp) = self.saved.get(&c.id) {
                    now.insert(c.id, fp);
                }
                continue;
            }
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
pub enum Job {
    /// Restored captures (id, row key): their changes update these rows.
    Adopt(Vec<(u32, i64)>),
    /// Write this batch.
    Save(SaveBatch),
    /// Delete the rows before this key: the captures not in the list (`:delete all`).
    DeleteBefore(i64),
    /// Delete every file that holds saved captures ([`remove_session_files`]).
    Clear,
}

/// The writer thread's state: the open database and the row of each capture of the list. Each
/// batch is one transaction; one that fails is retried with the next.
pub(super) struct Writer {
    paths: SessionPaths,
    keep: usize,
    db: Option<SessionDb>,
    rows: HashMap<u32, i64>,
    /// A batch that failed, retried with the next one.
    failed: Option<SaveBatch>,
}

impl Writer {
    /// The writer of the database in `paths`, keeping its newest `keep` captures (0 = all).
    pub(super) fn new(paths: SessionPaths, keep: usize) -> Self {
        Self { paths, keep, db: None, rows: HashMap::new(), failed: None }
    }

    pub(super) fn run(&mut self, jobs: Vec<Job>, errors: &Sender<String>) {
        for job in jobs {
            match job {
                Job::Adopt(rows) => self.rows.extend(rows),
                Job::Save(batch) => {
                    let batch = match self.failed.take() {
                        Some(failed) => failed.then(batch),
                        None => batch,
                    };
                    if let Err(e) = self.save(&batch) {
                        self.failed = Some(batch);
                        let _ = errors.send(format!("session autosave failed: {e}"));
                    }
                }
                Job::DeleteBefore(key) => {
                    if let Err(e) = self.delete_before(key) {
                        let _ = errors.send(format!("could not delete the captures of session.db not in the list: {e}"));
                    }
                }
                Job::Clear => {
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

    /// The writer's database `db` at `path`, opened (and created) on first use.
    fn open<'a>(db: &'a mut Option<SessionDb>, path: &Path) -> Result<&'a mut SessionDb, String> {
        if db.is_none() {
            *db = SessionDb::open(path, true).map_err(|e| e.to_string())?;
        }
        db.as_mut().ok_or_else(|| "session.db was not created".to_string())
    }

    /// Delete the rows before `key`; a capture of the list in one of them is saved anew.
    fn delete_before(&mut self, key: i64) -> Result<(), String> {
        let db = Self::open(&mut self.db, &self.paths.db)?;
        db.conn.execute("DELETE FROM captures WHERE key < ?1", [key]).map_err(|e| e.to_string())?;
        self.rows.retain(|_, row| *row >= key);
        Ok(())
    }

    /// One transaction; the rows of the list change only when it commits.
    fn save(&mut self, batch: &SaveBatch) -> Result<(), String> {
        let db = Self::open(&mut self.db, &self.paths.db)?;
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

#[cfg(test)]
mod tests {
    use super::super::test_support::*;
    use super::super::{restore_into, SessionSettings, SessionWriter, Store};
    use super::*;
    use crate::capture::{CaptureStatus, RfModulation, StoredLevelDuration};
    use std::sync::mpsc;
    use std::time::Instant;

    fn sqlite(keep: usize) -> SessionSettings {
        SessionSettings { store: Store::Sqlite, max_captures: 100, keep, rtl433_devices: false }
    }

    /// Save `captures` through a writer, and wait for it.
    fn save_all(paths: &SessionPaths, keep: usize, captures: &[Capture], next_capture_id: u32) {
        let mut w = SessionWriter::spawn(paths.clone(), &sqlite(keep));
        w.finish(Some((captures, next_capture_id)));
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
        assert_eq!(loaded.origin, Origin::Database);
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
        let first = rows.changes(&list, 4, &HashSet::new());
        assert_eq!((ids(&first.upserts), first.deletes.len()), (vec![1, 2, 3], 0));
        assert!(rows.changes(&list, 4, &HashSet::new()).upserts.is_empty(), "nothing changed");
        list[1].model = Some("Passat".to_string());
        list.remove(0);
        let second = rows.changes(&list, 4, &HashSet::new());
        assert_eq!((ids(&second.upserts), second.deletes), (vec![2], vec![1]));
        rows.forget();
        assert_eq!(ids(&rows.changes(&list, 4, &HashSet::new()).upserts), vec![2, 3], "after :clear every capture is written");
    }

    /// A capture held back (it waits for rtl_433) is not written, and a row it has already stays
    /// as it is: neither updated nor deleted.
    #[test]
    fn a_held_capture_is_not_written_and_keeps_its_row() {
        let mut rows = SavedRows::default();
        let mut list: Vec<Capture> = (1..=3).map(full_capture).collect();
        let first = rows.changes(&list, 4, &HashSet::from([3]));
        assert_eq!((ids(&first.upserts), first.deletes.len()), (vec![1, 2], 0));
        list[0].model = Some("Passat".to_string());
        let second = rows.changes(&list, 4, &HashSet::from([1]));
        assert_eq!((ids(&second.upserts), second.deletes), (vec![3], Vec::<u32>::new()), "#1 waits, its row stays");
        assert_eq!(ids(&rows.changes(&list, 4, &HashSet::new()).upserts), vec![1], "let go, it is written");
    }

    /// The messages rtl_433 decoded from the captures the start does not offer come with the
    /// offered ones (`[rtl433] one_per_device` counts their devices as stored).
    #[test]
    fn the_rtl433_messages_of_the_captures_not_offered_are_loaded() {
        let dir = temp_dir("unoffered");
        let paths = SessionPaths::in_dir(&dir);
        let mut list: Vec<Capture> = (1..=4).map(full_capture).collect();
        list[0].rtl433 = Some(sensor_outcome());
        list[3].rtl433 = Some(sensor_outcome());
        save_all(&paths, 0, &list, 5);
        // A row older still whose fields are damaged is left out, not the restore.
        let conn = Connection::open(&paths.db).unwrap();
        conn.execute(
            "INSERT INTO captures (key, id, timestamp, frequency, fields, pairs) VALUES (-1, 99, 'x', 433920000, '{bad \"rtl433\"', x'')",
            [],
        )
        .unwrap();
        drop(conn);
        let s = startup(&paths, 2, 0, true).restore.expect("offered");
        assert_eq!(ids(&s.captures), vec![3, 4]);
        let models: Vec<&str> = s.unrestored_rtl433.iter().map(|m| m.model.as_str()).collect();
        assert_eq!(models, ["Nexus-TH", "Nexus-TH"], "#1's two messages, not #4's (offered)");
        assert!(startup(&paths, 2, 0, false).restore.expect("offered").unrestored_rtl433.is_empty(), "not asked for");
        assert!(startup(&paths, 0, 0, true).restore.expect("offered").unrestored_rtl433.is_empty(), "all offered");
        let _ = fs::remove_dir_all(&dir);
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
        restore_into(&mut list, &mut next, loaded);
        let mut w = SessionWriter::spawn(paths.clone(), &sqlite(0));
        w.restored(&list, &stored);

        // One restored capture is deleted, the other changed, and a new one arrives.
        list.remove(0);
        list[0].model = Some("Passat".to_string());
        list.push(full_capture(6));
        w.finish(Some((&list, 7)));
        assert!(w.poll_errors().is_empty());

        // The three captures not restored are still there; #5 was updated in its row, not added.
        let all = load(&paths, 0);
        assert_eq!(ids(&all.captures), vec![1, 2, 3, 5, 6]);
        assert_eq!(all.captures[3].model.as_deref(), Some("Passat"));
        assert_eq!(all.rows[3].key, stored[1].key);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn delete_before_deletes_the_captures_not_in_the_list() {
        let dir = temp_dir("unlisted");
        let paths = SessionPaths::in_dir(&dir);
        assert_eq!(count_before(&paths, 1), Ok(0), "no session.db");
        // An earlier run saved five captures; this one restores the newest two.
        save_all(&paths, 0, &(1..=5).map(full_capture).collect::<Vec<_>>(), 6);
        let mut loaded = load(&paths, 2);
        let stored = std::mem::take(&mut loaded.rows);
        let oldest_offered = stored[0].key;
        assert_eq!(count_before(&paths, oldest_offered), Ok(3));
        let mut list = Vec::new();
        let mut next = 1;
        restore_into(&mut list, &mut next, loaded);
        let mut w = SessionWriter::spawn(paths.clone(), &sqlite(0));
        w.restored(&list, &stored);

        // `:delete all` after `u`: the three older captures go, the list's stay and still update
        // their rows.
        w.delete_before(oldest_offered);
        list[0].model = Some("Passat".to_string());
        w.finish(Some((&list, 6)));
        assert!(w.poll_errors().is_empty());

        let all = load(&paths, 0);
        assert_eq!(ids(&all.captures), vec![4, 5]);
        assert_eq!((all.captures[0].model.as_deref(), all.rows[0].key), (Some("Passat"), stored[0].key));
        assert_eq!(count_before(&paths, oldest_offered), Ok(0));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_renumbered_capture_rewrites_its_row() {
        let mut rows = SavedRows::default();
        let restored = vec![full_capture(4), full_capture(9)];
        // The second was #5 in its row: renumbered on restore, so it is written again.
        rows.restored(&restored, &[StoredRow { key: 1, id: 4 }, StoredRow { key: 2, id: 5 }]);
        assert_eq!(ids(&rows.changes(&restored, 10, &HashSet::new()).upserts), vec![9]);
    }

    #[test]
    fn session_keep_keeps_the_newest() {
        let dir = temp_dir("keep");
        let paths = SessionPaths::in_dir(&dir);
        let mut list: Vec<Capture> = (1..=5).map(full_capture).collect();
        let mut w = SessionWriter::spawn(paths.clone(), &sqlite(3));
        w.save(&list, 6, &HashSet::new());
        // #1 lost its row to the limit; changed, it is saved again as the newest.
        list[0].model = Some("Passat".to_string());
        w.finish(Some((&list, 6)));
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
        let mut a = SessionWriter::spawn(paths.clone(), &sqlite(0));
        let mut b = SessionWriter::spawn(paths.clone(), &sqlite(0));
        let list: Vec<Capture> = (1..=3).map(full_capture).collect();
        a.save(&list, 4, &HashSet::new());
        b.save(&list, 4, &HashSet::new());
        a.finish(None);
        b.finish(None);
        let errors = [a.poll_errors(), b.poll_errors()].concat();
        assert!(errors.is_empty(), "{errors:?}");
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
        let mut w = Writer::new(paths.clone(), 0);
        let mut rows = SavedRows::default();
        let mut list: Vec<Capture> = (1..=3).map(full_capture).collect();
        w.run(vec![Job::Save(rows.changes(&list, 4, &HashSet::new()))], &err_tx);
        assert_eq!(errors.try_iter().count(), 1);
        // The next batch holds only #4, and one capture left the list; the failed one comes along.
        fs::remove_dir_all(&paths.db).unwrap();
        list.remove(1);
        list.push(full_capture(4));
        w.run(vec![Job::Save(rows.changes(&list, 5, &HashSet::new()))], &err_tx);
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
        let mut v: serde_json::Value = serde_json::from_str(&session_json(&[full_capture(1), full_capture(2)], 3)).unwrap();
        v["captures"].as_array_mut().unwrap().push(serde_json::json!({"id": 9, "status": "Bogus", "frequency": 1}));
        fs::write(&paths.json, v.to_string()).unwrap();

        let start = startup(&paths, 100, 0, false);
        assert!(start.writable && start.error.is_none(), "{:?}", start.error);
        let info = start.info.unwrap_or_default();
        assert!(info.contains("2 new capture(s)") && info.contains("1 unreadable"), "{info}");
        assert_eq!(ids(&start.restore.expect("offered").captures), vec![1, 2]);
        assert!(!paths.json.exists() && paths.json_migrated.exists());
        // The next start reads the database and imports nothing again.
        let again = startup(&paths, 100, 0, false);
        assert!(again.info.is_none());
        assert_eq!(again.restore.expect("offered").total, 2);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_session_json_updates_the_captures_already_in_the_database() {
        let dir = temp_dir("update");
        let paths = SessionPaths::in_dir(&dir);
        save_all(&paths, 0, &[full_capture(1), full_capture(2)], 3);
        // session.json as the store: #2 renamed by the user (and renumbered), #3 new.
        let mut two = full_capture(2);
        two.model = Some("Passat".to_string());
        two.id = 7;
        fs::write(&paths.json, session_json(&[two, full_capture(3)], 8)).unwrap();

        let start = startup(&paths, 100, 0, false);
        let info = start.info.unwrap_or_default();
        assert!(info.contains("1 new capture(s), 1 already in it"), "{info}");
        let loaded = start.restore.expect("offered");
        assert_eq!((ids(&loaded.captures), loaded.total), (vec![1, 7, 3], 3));
        assert_eq!(loaded.captures[1].model.as_deref(), Some("Passat"));
        let _ = fs::remove_dir_all(&dir);
    }

    /// Two decodes of one burst: the same time and frequency, other pairs.
    fn one_burst() -> Vec<Capture> {
        let mut first = full_capture(1);
        let mut second = full_capture(2);
        second.frequency = first.frequency;
        second.raw_pairs.truncate(20);
        first.raw_pairs.drain(..20);
        vec![first, second]
    }

    #[test]
    fn captures_of_one_burst_stay_apart_when_moved_in() {
        let dir = temp_dir("burst");
        let paths = SessionPaths::in_dir(&dir);
        // Into a new database: both added, not one over the other.
        fs::write(&paths.json, session_json(&one_burst(), 3)).unwrap();
        let start = startup(&paths, 100, 0, false);
        assert_eq!(ids(&start.restore.expect("offered").captures), vec![1, 2]);

        // Back from session.json (both edited, the second renumbered): each updates its own row.
        let mut edited = one_burst();
        edited[0].model = Some("A".to_string());
        edited[1].model = Some("B".to_string());
        edited[1].id = 7;
        fs::write(&paths.json, session_json(&edited, 8)).unwrap();
        let start = startup(&paths, 100, 0, false);
        assert!(start.info.unwrap_or_default().contains("0 new capture(s), 2 already in it"));
        let loaded = start.restore.expect("offered");
        assert_eq!(loaded.total, 2);
        let models: Vec<_> = loaded.captures.iter().map(|c| c.model.as_deref()).collect();
        assert_eq!(models, vec![Some("A"), Some("B")]);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_earlier_moved_in_copy_is_not_replaced() {
        let dir = temp_dir("retire");
        let paths = SessionPaths::in_dir(&dir);
        fs::write(&paths.json_migrated, "earlier").unwrap();
        // Nothing the database lacks: removed, the earlier copy stays.
        fs::write(&paths.json, session_json(&[full_capture(1)], 2)).unwrap();
        let start = startup(&paths, 100, 0, false);
        assert!(start.error.is_none(), "{:?}", start.error);
        assert!(!paths.json.exists());
        assert_eq!(fs::read_to_string(&paths.json_migrated).unwrap(), "earlier");
        // Captures this KAT cannot read: kept beside it.
        let mut v: serde_json::Value = serde_json::from_str(&session_json(&[full_capture(2)], 3)).unwrap();
        v["captures"].as_array_mut().unwrap().push(serde_json::json!({"id": 9, "status": "Bogus", "frequency": 1}));
        fs::write(&paths.json, v.to_string()).unwrap();
        let start = startup(&paths, 100, 0, false);
        assert!(start.info.unwrap_or_default().contains("kept as session.json.migrated.2"));
        let second = dir.join("session.json.migrated.2");
        assert!(second.exists() && !paths.json.exists());
        assert_eq!(fs::read_to_string(&paths.json_migrated).unwrap(), "earlier");
        // :clear deletes both.
        super::super::remove_session_files(&paths).unwrap();
        assert!(!second.exists() && !paths.json_migrated.exists());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn startup_keeps_an_unreadable_session_json_aside() {
        let dir = temp_dir("jsonbad");
        let paths = SessionPaths::in_dir(&dir);
        fs::write(&paths.json, "garbage").unwrap();
        let start = startup(&paths, 100, 0, false);
        assert!(start.restore.is_none() && start.writable);
        assert!(start.error.unwrap_or_default().contains("kept as session.json.bak"));
        assert!(paths.json_backup.exists() && !paths.json.exists() && !paths.db.exists());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn startup_keeps_an_unreadable_database_aside() {
        let dir = temp_dir("dbbad");
        let paths = SessionPaths::in_dir(&dir);
        let not_a_db = "this is not a database, and it is long enough to be read as a header ......";
        fs::write(&paths.db, not_a_db).unwrap();
        let start = startup(&paths, 100, 0, false);
        assert!(start.restore.is_none() && start.writable);
        assert!(start.error.unwrap_or_default().contains("kept as session.db.bak"));
        assert!(paths.db_backup.exists() && !paths.db.exists());

        // A session.json waiting to move in goes into a new database.
        fs::write(&paths.db, not_a_db).unwrap();
        fs::write(&paths.json, session_json(&[full_capture(1)], 2)).unwrap();
        let start = startup(&paths, 100, 0, false);
        assert!(start.writable);
        assert_eq!(ids(&start.restore.expect("offered").captures), vec![1]);
        assert!(!paths.json.exists() && paths.db.exists());

        // Another program's SQLite database is not taken for KAT's either.
        remove_db(&paths);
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
        let start = startup(&paths, 100, 0, false);
        assert!(!start.writable && start.restore.is_none());
        assert!(start.error.unwrap_or_default().contains("newer KAT (format v2)"));
        assert!(paths.db.exists() && !paths.db_backup.exists());

        // A session.json is not moved into it: offered from the file, which stays.
        fs::write(&paths.json, session_json(&[full_capture(5)], 6)).unwrap();
        let start = startup(&paths, 100, 0, false);
        assert!(!start.writable);
        let loaded = start.restore.expect("offered from session.json");
        assert_eq!((ids(&loaded.captures), loaded.origin), (vec![5], Origin::JsonFile));
        assert!(paths.json.exists());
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
        let start = startup(&paths, 100, 0, false);
        assert!(start.restore.is_none());
        assert!(start.error.unwrap_or_default().contains("1 capture(s) this KAT cannot read"));
        assert_eq!(SessionDb::open(&paths.db, false).unwrap().unwrap().count().unwrap(), 1);
        let _ = fs::remove_dir_all(&dir);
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
        let (err_tx, errors) = mpsc::channel();
        let mut w = Writer::new(paths.clone(), 0);
        let mut rows = SavedRows::default();
        let t = Instant::now();
        w.run(vec![Job::Save(rows.changes(&captures, 1001, &HashSet::new()))], &err_tx);
        let write_all = t.elapsed();
        let mut more = captures.clone();
        more.push(full_capture(1001));
        let t = Instant::now();
        w.run(vec![Job::Save(rows.changes(&more, 1002, &HashSet::new()))], &err_tx);
        let write_one = t.elapsed();
        assert_eq!(errors.try_iter().count(), 0);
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
