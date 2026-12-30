//! Session persistence for [`App`] (file format and I/O: [`crate::session`]).
//!
//! - Startup: the saved session is read in [`App::init_app_extensions`] ([`session::startup`]) from
//!   the store config `[session] session_db` names (session.json by default, session.db); if it has
//!   captures the user is asked "Restore N captures from your last session? (y/n)". The prompt
//!   comes after the no-device warning and before the import prompt (restored captures keep their
//!   ids, imports follow them, and import files already in the restored session are not offered
//!   again). Declining keeps an old session.json as `session.json.bak`; captures in session.db stay
//!   there ([`session::decline`]).
//! - Autosave: every UI tick compares a fingerprint of the captures with the last saved one and,
//!   when it changed, hands the list to the writer thread, at most once a second
//!   ([`crate::session::Autosave`], [`SessionWriter`]: session.json is rewritten, session.db gets
//!   the captures that are new or changed); dropping the app (quit, error exit, panic unwind) saves
//!   once more and waits for the writer.
//! - `:clear` (with a y/n confirmation) empties the list and deletes the saved session files.
//! - `:delete all` (app/input.rs) also deletes session.db's captures that are not in the list (not
//!   offered at the start, or declined): [`SessionState::unlisted_before`].
//!
//! This module also hosts the per-tick hook and the key handling of the modes added in v1.5
//! (session restore prompt, `:clear` confirmation, Analyze overlay).

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::Instant;

use anyhow::Result;
use chrono::{DateTime, Utc};
use crossterm::event::KeyCode;

use super::{App, InputMode};
use crate::capture::Capture;
use crate::plural;
use crate::session::{self, Autosave, LoadedSession, SessionPaths, SessionSettings, SessionWriter, Store};
use crate::storage::{Config, SessionRestore};

/// Session state owned by [`App`].
#[derive(Default)]
pub struct SessionState {
    /// Session file paths in the config directory.
    paths: Option<SessionPaths>,
    /// Background writer; `None` when `session_autosave` is off or the store may not be written.
    writer: Option<SessionWriter>,
    autosave: Autosave,
    /// Saved session waiting for the user's answer at startup.
    pending_restore: Option<LoadedSession>,
    /// The "the saved session keeps the newest N" notice was shown (reset below the limit).
    over_limit_noted: bool,
    /// session.db's rows before this key are not in the list: the start did not offer them (older
    /// than the newest `max_captures`), or they were declined. `:delete all` deletes them too.
    unlisted_before: Option<i64>,
    /// How many captures those rows held when `:delete all` asked.
    unlisted_count: usize,
}

/// Where and how much the session is saved (config `max_captures`, `[session]`).
fn session_settings(config: &Config) -> SessionSettings {
    SessionSettings {
        store: if config.session_db { Store::Sqlite } else { Store::Json },
        max_captures: config.max_captures,
        keep: config.session_keep,
        rtl433_devices: config.rtl433_enabled && config.rtl433_one_per_device,
    }
}

/// What the start does with a saved session: config `session_restore`, else the store's default.
fn restore_mode(config: &Config) -> SessionRestore {
    config.session_restore.unwrap_or(SessionRestore::default_for(config.session_db))
}

/// Drop the pending import files whose captures are already in the list (their `source_file`, the
/// path relative to the import directory, is present): after a restore they would be duplicates.
fn drop_restored_imports(pending: &mut Vec<PathBuf>, captures: &[Capture], import_dir: &Path) {
    let restored: HashSet<&str> = captures.iter().filter_map(|c| c.source_file.as_deref()).collect();
    pending.retain(|p| !restored.contains(App::path_relative_to_import(p, import_dir).as_str()));
}

/// What the startup restore prompt shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestorePrompt {
    /// Captures that will be restored (the newest `max_captures` of the saved ones).
    pub count: usize,
    /// Captures saved.
    pub total: usize,
    pub saved_at: Option<DateTime<Utc>>,
    /// What 'n' does with the saved session.
    pub decline_hint: &'static str,
}

impl App {
    /// Called once at the end of [`App::new`]: load the saved session (queueing its restore prompt)
    /// and start the session writer and the saved-fob index scan.
    pub(super) fn init_app_extensions(&mut self) {
        self.init_session();
        self.start_saved_fob_scan();
    }

    /// Per-tick work of the v1.5 features (called from `process_radio_events`, ~10×/s): install a
    /// finished saved-fob index, annotate new captures, autosave the session.
    pub(super) fn poll_app_extensions(&mut self) {
        self.poll_saved_fob_index();
        self.match_new_captures();
        self.refit_fiat_v1_epochs();
        self.session_tick();
    }

    /// Keys of the v1.5 modes (main loop dispatches them here).
    pub fn handle_app_mode_key(&mut self, code: KeyCode) -> Result<()> {
        match self.input_mode {
            // Only an explicit n declines, not a reflexive Esc (which does nothing here): the list
            // then starts empty, and a declined session.json is moved to session.json.bak
            // (replacing an older backup).
            InputMode::SessionRestore => match code {
                KeyCode::Char('y') | KeyCode::Char('Y') => self.restore_session(),
                KeyCode::Char('n') | KeyCode::Char('N') => self.decline_session_restore(),
                _ => {}
            },
            InputMode::ConfirmClear => match code {
                KeyCode::Char('y') | KeyCode::Char('Y') => self.confirm_clear(),
                KeyCode::Char('n') | KeyCode::Char('N') | KeyCode::Esc => {
                    self.input_mode = InputMode::Normal;
                    self.status_message = Some("Clear cancelled".to_string());
                }
                _ => {}
            },
            InputMode::Analyze => self.analyze_view_key(code),
            InputMode::Compare => self.compare_view_key(code),
            _ => {}
        }
        Ok(())
    }

    /// Mode after a startup prompt: restore prompt, then import prompt, then normal.
    pub fn next_startup_mode(&self) -> InputMode {
        if self.session.pending_restore.is_some() {
            InputMode::SessionRestore
        } else if !self.pending_fob_files.is_empty() {
            InputMode::StartupImport
        } else {
            InputMode::Normal
        }
    }

    /// Restore prompt contents, while the prompt is pending.
    pub fn session_restore_prompt(&self) -> Option<RestorePrompt> {
        let s = self.session.pending_restore.as_ref()?;
        Some(RestorePrompt {
            count: s.captures.len(),
            total: s.total.max(s.captures.len()),
            saved_at: s.saved_at,
            decline_hint: session::decline_hint(session_settings(&self.storage.config).store, s.origin),
        })
    }

    /// Number of captures `:clear` would delete, and whether a saved session file exists.
    pub fn clear_prompt(&self) -> (usize, bool) {
        let files = self.session.paths.as_ref().is_some_and(session::session_files_exist);
        (self.captures.len(), files)
    }

    fn init_session(&mut self) {
        let paths = SessionPaths::in_dir(self.storage.config_dir());
        if self.storage.config.session_autosave {
            let settings = session_settings(&self.storage.config);
            let start = session::startup(&paths, &settings);
            if let Some(e) = start.error {
                self.last_error = Some(e);
            }
            if let Some(info) = start.info {
                self.status_message = Some(info);
            }
            if let Some(s) = start.restore {
                tracing::info!(
                    "Saved session: {} of {} capture(s) to offer, format v{}, written by KAT {}",
                    s.captures.len(),
                    s.total,
                    s.version,
                    s.kat_version.as_deref().unwrap_or("?")
                );
                self.session.pending_restore = Some(s);
            }
            if start.writable {
                self.session.writer = Some(SessionWriter::spawn(paths.clone(), &settings));
            }
            // The disk holds the old session, memory nothing: nothing to save until something changes
            // (and nothing at all while the restore prompt is pending).
            self.session
                .autosave
                .set_saved(session::fingerprint(&self.captures, self.next_capture_id));
        }
        self.session.paths = Some(paths);
        let mode = self.session.pending_restore.is_some().then(|| restore_mode(&self.storage.config));
        match mode {
            Some(SessionRestore::Ask) => {
                if self.input_mode != InputMode::HackRfNotDetected {
                    self.input_mode = InputMode::SessionRestore;
                }
            }
            Some(answer) => {
                // Answered by config.ini: no question, the other startup prompts go on as they were.
                let message = if answer == SessionRestore::Auto { self.restore_pending() } else { self.decline_pending() };
                if let Some(message) = message {
                    // After what startup had to say (a session.json moved into session.db).
                    self.status_message = Some(match self.status_message.take() {
                        Some(earlier) => format!("{earlier} · {message}"),
                        None => message,
                    });
                }
                // The import files may all be in the restored captures.
                if self.input_mode == InputMode::StartupImport && self.pending_fob_files.is_empty() {
                    self.input_mode = InputMode::Normal;
                }
                self.saved_fobs.announce_from(self.next_capture_id);
            }
            None => self.saved_fobs.announce_from(self.next_capture_id),
        }
    }

    /// 'y' at the restore prompt.
    fn restore_session(&mut self) {
        if let Some(message) = self.restore_pending() {
            self.status_message = Some(message);
        }
        self.saved_fobs.announce_from(self.next_capture_id);
        self.input_mode = self.next_startup_mode();
    }

    /// Restore the pending session (the question's 'y', or `session_restore = auto`); what the
    /// status line says about it.
    fn restore_pending(&mut self) -> Option<String> {
        let mut s = self.session.pending_restore.take()?;
        let (total, skipped) = (s.total.max(s.captures.len()), s.skipped);
        // session.json as the store copied a file with unreadable captures aside at the start.
        let copied = session_settings(&self.storage.config).store == Store::Json
            && s.origin == session::Origin::JsonFile;
        let rows = std::mem::take(&mut s.rows);
        if self.stores_in_database(&s) {
            // rtl_433 one_per_device: the devices of the captures left in session.db have theirs.
            self.rtl433.remember_stored(&s.unrestored_rtl433);
            // The rows older than the oldest one offered stay in session.db, outside the list.
            self.session.unlisted_before = rows.first().map(|r| r.key);
        }
        let added = session::restore_into(&mut self.captures, &mut self.next_capture_id, s);
        let restored = self.captures.len() - added;
        super::files::check_again(&mut self.protocols, &mut self.captures[restored..]);
        // rtl_433 one_per_device: restored captures stay; captures that came in while the prompt
        // waited are checked against them.
        self.rtl433.restored(self.captures[self.captures.len() - added..].iter().map(|c| c.id));
        self.rtl433.recheck(&mut self.captures);
        // Their rows in session.db: later changes update them, and a capture deleted from the
        // list deletes its row.
        if let Some(writer) = &mut self.session.writer {
            writer.restored(&self.captures[self.captures.len() - added..], &rows);
        }
        // autobf: restored undecrypted PSA captures without a search result get one.
        let ids: Vec<u32> = self.captures.iter().map(|c| c.id).collect();
        self.auto_bf_listed(ids);
        // Import files whose captures are already in the restored session are not offered again.
        let import_dir = self.storage.import_dir().clone();
        drop_restored_imports(&mut self.pending_fob_files, &self.captures, &import_dir);
        if added > 0 {
            self.selected_capture = Some(self.captures.len() - 1);
        }
        let mut msg = format!("Restored {added} capture{} from the last session", plural(added));
        if added < total {
            msg.push_str(&format!(" (newest {} of {}: max_captures)", added, total));
        }
        if skipped > 0 {
            msg.push_str(&format!("; {} unreadable skipped", skipped));
            if copied {
                msg.push_str(" (copy in session.json.bak)");
            }
        }
        Some(msg)
    }

    /// 'n' at the restore prompt: start fresh.
    fn decline_session_restore(&mut self) {
        if let Some(message) = self.decline_pending() {
            self.status_message = Some(message);
        }
        self.saved_fobs.announce_from(self.next_capture_id);
        self.input_mode = self.next_startup_mode();
    }

    /// Decline the pending session (the question's 'n', or `session_restore = never`,
    /// [`session::decline`]); what the status line says about it. An error goes to the error line.
    fn decline_pending(&mut self) -> Option<String> {
        let s = self.session.pending_restore.take()?;
        if self.stores_in_database(&s) {
            // rtl_433 one_per_device: the declined captures stay in session.db, with the others.
            let offered = s.captures.iter().filter_map(|c| c.rtl433.as_ref()).flat_map(|o| &o.messages);
            self.rtl433.remember_stored(s.unrestored_rtl433.iter().chain(offered));
            self.rtl433.recheck(&mut self.captures);
            // Every row up to the newest one offered stays in session.db, outside the list.
            self.session.unlisted_before = s.rows.last().map(|r| r.key.saturating_add(1));
        }
        let paths = self.session.paths.as_ref()?;
        match session::decline(paths, session_settings(&self.storage.config).store, s.origin) {
            Ok(message) => Some(message.to_string()),
            Err(e) => {
                tracing::warn!("{e}");
                self.last_error = Some(e);
                None
            }
        }
    }

    /// Whether the session `s` came from is the one this run saves to: session.db, as the store.
    fn stores_in_database(&self, s: &LoadedSession) -> bool {
        s.origin == session::Origin::Database
            && session_settings(&self.storage.config).store == Store::Sqlite
            && self.session.writer.is_some()
    }

    /// Debounced autosave + writer error reporting.
    fn session_tick(&mut self) {
        let Some(writer) = &mut self.session.writer else {
            return;
        };
        if let Some(e) = writer.poll_errors().pop() {
            tracing::warn!("{}", e);
            self.last_error = Some(e);
        }
        if self.session.pending_restore.is_some() {
            return; // never overwrite the saved session before the user answered
        }
        let (keep, key) = session_settings(&self.storage.config).saved_limit();
        let over_limit = keep > 0 && self.captures.len() > keep;
        if over_limit && !self.session.over_limit_noted {
            self.status_message = Some(format!(
                "The saved session keeps the newest {keep} captures ({key}); export older ones to keep them"
            ));
        }
        self.session.over_limit_noted = over_limit;
        // rtl_433 one_per_device: a capture waiting for rtl_433's answer is saved once it is known
        // not to be a device's later capture.
        let held = self.rtl433.held(&self.captures);
        let fingerprint = session::fingerprint_holding(&self.captures, self.next_capture_id, &held);
        let now = Instant::now();
        if self.session.autosave.due(fingerprint, now) {
            writer.save(&self.captures, self.next_capture_id, &held);
            self.session.autosave.mark_written(fingerprint, now);
        }
    }

    /// `:delete all`'s question: how many captures session.db holds outside the list, counted now
    /// (`session_keep` may have deleted some since the start). 0 with session.json.
    pub(super) fn count_unlisted(&mut self) -> usize {
        self.session.unlisted_count = 0;
        let (Some(before), Some(paths)) = (self.session.unlisted_before, &self.session.paths) else {
            return 0;
        };
        match session::db::count_before(paths, before) {
            Ok(n) => self.session.unlisted_count = n,
            Err(e) => {
                let e = format!("Could not count the captures of session.db not in the list ({e}); :delete all leaves them");
                tracing::warn!("{e}");
                self.last_error = Some(e);
            }
        }
        self.session.unlisted_count
    }

    /// The captures of session.db outside the list that `:delete all` asked about (prompt text).
    pub fn unlisted_count(&self) -> usize {
        self.session.unlisted_count
    }

    /// y at `:delete all`: delete the captures of session.db outside the list (they cannot be
    /// brought back); how many there were.
    pub(super) fn delete_unlisted(&mut self) -> usize {
        let count = std::mem::take(&mut self.session.unlisted_count);
        if count == 0 {
            return 0;
        }
        let (Some(before), Some(writer)) = (self.session.unlisted_before.take(), &mut self.session.writer) else {
            return 0;
        };
        writer.delete_before(before);
        // rtl_433 one_per_device: their devices have no capture in session.db any more.
        self.rtl433.forget_stored();
        count
    }

    /// Save once more and wait for the writer (on drop). A pending restore prompt leaves the file
    /// untouched.
    fn flush_session_on_exit(&mut self) {
        let Some(mut writer) = self.session.writer.take() else {
            return;
        };
        let last = self.session.pending_restore.is_none().then_some((self.captures.as_slice(), self.next_capture_id));
        writer.finish(last);
    }

    /// `:clear`: ask for confirmation (or report that there is nothing to clear).
    pub(super) fn request_clear(&mut self) {
        let (captures, files) = self.clear_prompt();
        if captures == 0 && !files {
            self.status_message = Some("Nothing to clear".to_string());
            return;
        }
        self.input_mode = InputMode::ConfirmClear;
    }

    /// 'y' at the `:clear` confirmation: empty the list and delete the saved session.
    fn confirm_clear(&mut self) {
        let count = self.captures.len();
        self.captures.clear();
        self.selected_capture = None;
        self.saved_fobs.forget_captures();
        self.rtl433.forget_stored();
        self.session.unlisted_before = None;
        self.session.unlisted_count = 0;
        self.close_analyze_view();
        self.close_compare_view();
        match (&mut self.session.writer, &self.session.paths) {
            // Through the writer, so a save still queued cannot recreate the file afterwards.
            (Some(writer), _) => writer.clear(),
            (None, Some(paths)) => {
                if let Err(e) = session::remove_session_files(paths) {
                    self.last_error = Some(format!("Could not delete the saved session: {}", e));
                }
            }
            (None, None) => {}
        }
        self.session
            .autosave
            .set_saved(session::fingerprint(&self.captures, self.next_capture_id));
        self.input_mode = InputMode::Normal;
        self.status_message = Some(format!("Cleared {count} capture{} and the saved session", plural(count)));
    }
}

impl Drop for App {
    /// Final session save on every exit path (quit, error return, panic unwind).
    fn drop(&mut self) {
        self.flush_session_on_exit();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capture::StoredLevelDuration;

    #[test]
    fn session_db_restores_without_asking_unless_configured() {
        let mut config = Config::default();
        assert_eq!(restore_mode(&config), SessionRestore::Ask, "session.json asks, as it always did");
        config.session_db = true;
        assert_eq!(restore_mode(&config), SessionRestore::Auto);
        config.session_restore = Some(SessionRestore::Ask);
        assert_eq!(restore_mode(&config), SessionRestore::Ask);
        config.session_db = false;
        config.session_restore = Some(SessionRestore::Never);
        assert_eq!(restore_mode(&config), SessionRestore::Never);
    }

    #[test]
    fn restored_import_files_are_not_offered_again() {
        let import_dir = Path::new("/home/u/.config/KAT/import");
        let mut restored = Capture::from_pairs(1, 433_920_000, vec![StoredLevelDuration { level: true, duration_us: 1 }]);
        restored.source_file = Some("ford/2008_focus_lock.sub".to_string());
        let live = Capture::from_pairs(2, 433_920_000, Vec::new());
        let mut pending = vec![
            import_dir.join("ford/2008_focus_lock.sub"),
            import_dir.join("ford/2008_focus_unlock.sub"),
            PathBuf::from("/elsewhere/x.fob"),
        ];
        drop_restored_imports(&mut pending, &[restored, live], import_dir);
        assert_eq!(
            pending,
            vec![import_dir.join("ford/2008_focus_unlock.sub"), PathBuf::from("/elsewhere/x.fob")]
        );
    }
}
