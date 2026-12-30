//! rtl_433 on the app side (config `[rtl433]`, [crate::classify]): with `enabled`, the classifier
//! job starts with KAT, gets every unknown capture of the list once, in the list's order, and its
//! answers are filed into the captures ([Capture::rtl433]). The list hides the captures they show
//! to be sensors while `hide_sensors` is on (app/list_view.rs); `:rtl433` tells how it goes and
//! switches the hiding. The work is [Rtl433State]'s, on the list it is given; `App` shows what it
//! has to tell. A child module of `app` (`mod rtl433;`).
//!
//! A capture classified in an earlier run keeps its outcome (session file); its devices are handed
//! to the job as seen, for the Known device rule. A capture rtl_433 could not be run on stays
//! unclassified until the next start. KAT's own transmissions are not handed: a replayed sensor is
//! not a sighting. The other demodulator path's copy of a hidden burst is hidden with it ([copies]).
//!
//! With `one_per_device` the list and the saved session keep one capture per device rtl_433
//! decodes, the first: later ones are dropped from the list ([OnePerDevice]), and a capture is not
//! saved while it waits for rtl_433's answer ([Rtl433State::holds_back]). A device counts once
//! rtl_433 has named it twice at a sensor's pace ([Confirmations]).

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use anyhow::Result;
use chrono::{DateTime, TimeDelta, Utc};

use super::App;
use crate::capture::{Capture, CaptureStatus, Rtl433Outcome};
use crate::classify::job::{Classifier, Event};
use crate::classify::mapping::{class_of, TABLE_VERSION};
use crate::classify::ook::{to_ook, to_ook_inverted};
use crate::classify::rtl433::Version;
use crate::classify::rtl433::Message;
use crate::classify::rules::{identity, may_hide_copy, Confirmations, Device, Verdict};
use crate::plural;

/// What rtl_433's side has to tell the user.
#[derive(Debug, PartialEq)]
enum Notice {
    /// That it runs: for the status line unless that holds something else.
    Started(String),
    /// For the status line.
    Status(String),
    /// An error.
    Error(String),
}

/// App-side rtl_433 state (the `rtl433` field of `App`).
#[derive(Default)]
pub struct Rtl433State {
    /// The job; None while rtl_433 is off, and after it stopped.
    classifier: Option<Classifier>,
    /// rtl_433's version, once the job's checks passed: captures are handed to it from then on.
    version: Option<Version>,
    /// Why rtl_433 is not used although it is enabled (it failed its checks, or its thread ended).
    stopped: Option<String>,
    /// Captures the job was given (to classify, or as seen before): each is given once.
    handed: HashSet<u32>,
    /// Captures waiting for the job's answer.
    pending: HashSet<u32>,
    /// Captures rtl_433 could not be run on (not saved: the next start tries again); kat.log says
    /// why.
    errors: HashSet<u32>,
    /// Models not in KAT's table that were reported, each once.
    reported_models: HashSet<String>,
    /// Per receive session ([crate::capture::OnAir::session]): when its sample clock started
    /// ([on_air_time]).
    epochs: HashMap<u64, DateTime<Utc>>,
    /// `one_per_device`.
    one: OnePerDevice,
    /// Captures [OnePerDevice] dropped, for the app to take out of the list.
    dropping: Vec<u32>,
}

/// `[rtl433] one_per_device`: one capture per device rtl_433 decodes (a message with a real id,
/// [identity]), the first one; a later capture of a device is dropped ([OnePerDevice::duplicates]).
/// A message without a real id names no device: a capture holding one is kept, so keyfobs a
/// decoder labels (without an id, or id 0, in the corpus described in src/classify/rules.rs)
/// do not shrink to one. Only captures of this run are dropped: a restored one is in the saved
/// session already, and stays.
///
/// A device without a capture adds one only once it is confirmed ([Confirmations]): a label
/// rtl_433 puts on noise names a new id each time, and beside a device that has its capture such
/// a label kept a later capture of that device. A capture holding nothing but unconfirmed devices
/// is kept as an unknown signal, and becomes their capture.
#[derive(Default)]
struct OnePerDevice {
    on: bool,
    /// Captures restored from the saved session: never dropped, never held back.
    saved: HashSet<u32>,
    /// Devices whose capture is in session.db but not in the list (not restored). Captures
    /// `session_keep` deletes later stay in here until the next start.
    stored: HashSet<Device>,
    /// The devices named in two captures at a sensor's pace; those of every capture answered or
    /// handed as seen count, dropped ones too.
    confirmations: Confirmations,
    /// Bursts whose capture was dropped ([burst]): the other demodulator path's capture of one
    /// goes with it.
    dropped_bursts: HashSet<(u64, u64)>,
    /// Captures dropped this run.
    dropped: usize,
}

/// How a message of an unknown capture counts for `one_per_device` ([OnePerDevice::counts]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Counts {
    /// It names no device (no real id): the capture is kept for it.
    Unnamed,
    /// Its device has its capture ([OnePerDevice::has_capture]).
    Known,
    /// A confirmed device without a capture: the capture is kept as its capture.
    New,
    /// A device without a capture that is not confirmed (named once so far, or a label on noise):
    /// it counts for nothing.
    Doubtful,
}

/// The burst a received capture came from: its receive session and its start on the air.
fn burst(c: &Capture) -> Option<(u64, u64)> {
    c.on_air.map(|o| (o.session, o.start_us))
}

impl OnePerDevice {
    /// Whether `device` has its capture: one of the list other than `except` that rtl_433 found
    /// it in (not one of `gone`), or one in session.db.
    fn has_capture(&self, captures: &[Capture], device: &Device, except: u32, gone: &HashSet<u32>) -> bool {
        let holds = |c: &Capture| {
            c.id != except
                && !gone.contains(&c.id)
                && c.rtl433_found().is_some_and(|o| o.messages.iter().any(|m| identity(m).as_ref() == Some(device)))
        };
        self.stored.contains(device) || captures.iter().any(holds)
    }

    /// How `message`, of capture `c`, counts ([Counts]).
    fn counts(&self, captures: &[Capture], c: &Capture, message: &Message, gone: &HashSet<u32>) -> Counts {
        let Some(device) = identity(message) else {
            return Counts::Unnamed;
        };
        if self.has_capture(captures, &device, c.id, gone) {
            Counts::Known
        } else if self.confirmations.confirmed(&device) {
            Counts::New
        } else {
            Counts::Doubtful
        }
    }

    /// Whether `c` adds nothing: every message rtl_433 decoded from it is of a device that has
    /// its capture or of an unconfirmed one ([Counts]); true when it decoded nothing.
    fn adds_nothing(&self, captures: &[Capture], c: &Capture, gone: &HashSet<u32>) -> bool {
        let Some(outcome) = &c.rtl433 else {
            return false;
        };
        let nothing = |m: &Message| matches!(self.counts(captures, c, m, gone), Counts::Known | Counts::Doubtful);
        outcome.messages.iter().all(nothing)
    }

    /// The captures to drop now that `captures[at]` has its outcome (`gone`: those dropped
    /// already): `at`, an unknown capture, when it adds nothing ([Self::adds_nothing]) and holds a
    /// device that has its capture, or it is the other path's capture of a dropped burst; with it,
    /// the other path's capture of its burst that has its outcome and adds nothing.
    fn duplicates(&mut self, captures: &[Capture], at: usize, gone: &HashSet<u32>) -> Vec<u32> {
        let c = &captures[at];
        let unknown = |c: &Capture| c.status == CaptureStatus::Unknown && c.own_tx.is_none() && !self.saved.contains(&c.id);
        let Some(outcome) = c.rtl433.as_ref().filter(|_| self.on && unknown(c)) else {
            return Vec::new();
        };
        let follows_dropped = burst(c).is_some_and(|b| self.dropped_bursts.contains(&b));
        let known = outcome.messages.iter().any(|m| self.counts(captures, c, m, gone) == Counts::Known);
        if !(known || follows_dropped) || !self.adds_nothing(captures, c, gone) {
            return Vec::new();
        }
        let mut gone = gone.clone();
        gone.insert(c.id);
        let mut drop = vec![c.id];
        for other in captures.iter().filter(|other| c.same_burst_other_path(other)) {
            if unknown(other) && !gone.contains(&other.id) && self.adds_nothing(captures, other, &gone) {
                drop.push(other.id);
            }
        }
        self.dropped_bursts.extend(burst(c));
        self.dropped += drop.len();
        drop
    }

    /// Whether `c` could be dropped once it has its answer: an unknown capture of this run.
    fn droppable(&self, c: &Capture) -> bool {
        self.on && c.status == CaptureStatus::Unknown && c.own_tx.is_none() && !self.saved.contains(&c.id)
    }
}

/// The copies a capture's new rtl_433 outcome makes ([Verdict::CopyOf]): when the capture at `at`
/// is hidden by a rule, its burst's capture from the other demodulator path is hidden as its copy;
/// when it is not hidden but that capture is, it is hidden as that one's copy. A copy is an unknown
/// capture whose outcome hides nothing and holds nothing that may not be hidden ([may_hide_copy]).
/// Indexes into `captures`, with the verdict for each.
fn copies(captures: &[Capture], at: usize) -> Vec<(usize, Verdict)> {
    let by_rule = |c: &Capture| matches!(c.hidden_by_rtl433(), Some(Verdict::Repeated(_) | Verdict::KnownDevice(_)));
    let may_be_copy = |c: &Capture| {
        c.status == CaptureStatus::Unknown
            && c.rtl433.as_ref().is_some_and(|o| o.hidden.is_none() && may_hide_copy(&o.messages, c.snr_db()))
    };
    let capture = &captures[at];
    let mut others = captures.iter().enumerate().filter(|(_, other)| capture.same_burst_other_path(other));
    if by_rule(capture) {
        others.filter(|(_, other)| may_be_copy(other)).map(|(i, _)| (i, Verdict::CopyOf(capture.id))).collect()
    } else if may_be_copy(capture) {
        others.find(|(_, other)| by_rule(other)).map(|(_, other)| (at, Verdict::CopyOf(other.id))).into_iter().collect()
    } else {
        Vec::new()
    }
}

/// When `c` was on the air, the time the Known device rule counts on. A received capture's time
/// follows its receive session's sample clock ([crate::capture::OnAir]), which started when the
/// session's first capture handed was listed, less that capture's place on the air: an IQ file is
/// read faster than it was recorded, so its captures' listing times do not tell how far apart they
/// were on the air. A capture without an on-air time (restored, loaded from a file) counts at the
/// time it was listed.
fn on_air_time(epochs: &mut HashMap<u64, DateTime<Utc>>, c: &Capture) -> DateTime<Utc> {
    let Some(on_air) = c.on_air else {
        return c.timestamp;
    };
    // The fallbacks are for on-air times past chrono's range (some 260,000 years of samples).
    let since_start = TimeDelta::microseconds(i64::try_from(on_air.start_us).unwrap_or(i64::MAX));
    let epoch = *epochs
        .entry(on_air.session)
        .or_insert_with(|| c.timestamp.checked_sub_signed(since_start).unwrap_or(c.timestamp));
    epoch.checked_add_signed(since_start).unwrap_or(c.timestamp)
}

impl Rtl433State {
    /// Start the job on `program`; what to tell when that failed.
    fn start(&mut self, program: PathBuf) -> Option<Notice> {
        match Classifier::start(program) {
            Ok(classifier) => {
                self.classifier = Some(classifier);
                None
            }
            Err(e) => Some(self.stop(format!("{e:#}"))),
        }
    }

    fn stop(&mut self, why: String) -> Notice {
        tracing::warn!("rtl_433 is not used: {why}");
        self.classifier = None;
        self.pending.clear();
        let notice = Notice::Error(format!("rtl_433 is not used: {why}"));
        self.stopped = Some(why);
        notice
    }

    /// The per-tick work: file the job's answers into `captures`, then hand it the captures it was
    /// not given yet.
    fn tick(&mut self, captures: &mut [Capture]) -> Vec<Notice> {
        let mut notices = Vec::new();
        while let Some(classifier) = &self.classifier {
            match classifier.try_event() {
                Ok(Some(event)) => notices.extend(self.event(captures, event)),
                Ok(None) => break,
                Err(e) => {
                    notices.push(self.stop(format!("{e:#}")));
                    return notices;
                }
            }
        }
        if let Err(e) = self.hand(captures) {
            notices.push(self.stop(format!("{e:#}")));
        }
        notices
    }

    fn event(&mut self, captures: &mut [Capture], event: Event) -> Vec<Notice> {
        match event {
            Event::Ready(version) => {
                self.version = Some(version);
                if version > TABLE_VERSION {
                    let msg = format!(
                        "rtl_433 {version} is newer than KAT's table of its devices ({TABLE_VERSION}): devices it adds stay in the list, changes to known ones are not checked"
                    );
                    tracing::warn!("{msg}");
                    vec![Notice::Status(msg)]
                } else {
                    let msg = format!("rtl_433 {version}: unknown captures are checked for sensors");
                    tracing::info!("{msg}");
                    vec![Notice::Started(msg)]
                }
            }
            Event::Failed(why) => vec![self.stop(why)],
            Event::Classified { id, result } => {
                self.pending.remove(&id);
                match result {
                    Ok((messages, hidden)) => self.file(captures, id, Rtl433Outcome { messages, hidden }),
                    Err(why) => {
                        let msg = format!("rtl_433 failed on capture #{id:02}: {why}");
                        tracing::warn!("{msg}");
                        self.errors.insert(id);
                        vec![Notice::Error(msg)]
                    }
                }
            }
        }
    }

    /// File the outcome for capture `id`, and the copies it makes ([copies]).
    fn file(&mut self, captures: &mut [Capture], id: u32, outcome: Rtl433Outcome) -> Vec<Notice> {
        let mut notices = Vec::new();
        for message in &outcome.messages {
            if class_of(&message.model).is_none() && self.reported_models.insert(message.model.clone()) {
                let msg = format!(
                    "rtl_433 model {} is not in KAT's table ({TABLE_VERSION}): its captures stay in the list",
                    message.model
                );
                tracing::warn!("{msg}");
                notices.push(Notice::Status(msg));
            }
        }
        let Some(at) = captures.iter().position(|c| c.id == id) else {
            // Deleted meanwhile; an undo brings it back to be handed again.
            self.handed.remove(&id);
            return notices;
        };
        if self.one.on {
            let when = on_air_time(&mut self.epochs, &captures[at]);
            self.one.confirmations.sight(&outcome.messages, when, captures[at].snr_db());
        }
        captures[at].rtl433 = Some(outcome);
        for (i, verdict) in copies(captures, at) {
            if let Some(o) = captures[i].rtl433.as_mut() {
                o.hidden = Some(verdict);
            }
        }
        self.drop_duplicate(captures, at);
        notices
    }

    /// Mark `captures[at]` to be dropped when it is a later capture of a device
    /// ([OnePerDevice::duplicates]). A capture kept but hidden as the copy of one dropped is no
    /// copy any more: it holds a device of its own.
    fn drop_duplicate(&mut self, captures: &mut [Capture], at: usize) {
        let gone: HashSet<u32> = self.dropping.iter().copied().collect();
        let drop = self.one.duplicates(captures, at, &gone);
        for outcome in captures.iter_mut().filter(|c| !drop.contains(&c.id)).filter_map(|c| c.rtl433.as_mut()) {
            if matches!(outcome.hidden, Some(Verdict::CopyOf(id)) if drop.contains(&id)) {
                outcome.hidden = None;
            }
        }
        self.dropping.extend(drop);
    }

    /// The captures the save leaves out for now, with `one_per_device`: those that wait for
    /// rtl_433 (each may be a device's later capture, which is never saved), and the other
    /// demodulator path's capture of their burst (it goes when its burst does). Not once rtl_433
    /// stopped or failed on a capture, and never a restored one.
    pub(super) fn held(&self, captures: &[Capture]) -> HashSet<u32> {
        if self.classifier.is_none() {
            return HashSet::new();
        }
        let waits = |c: &Capture| {
            self.one.droppable(c) && c.rtl433.is_none() && !c.raw_pairs.is_empty() && !self.errors.contains(&c.id)
        };
        let bursts: HashSet<(u64, u64)> = captures.iter().filter(|c| waits(c)).filter_map(burst).collect();
        let with_waiting = |c: &Capture| self.one.droppable(c) && burst(c).is_some_and(|b| bursts.contains(&b));
        captures.iter().filter(|c| waits(c) || with_waiting(c)).map(|c| c.id).collect()
    }

    /// These captures were restored from the saved session: `one_per_device` keeps them.
    pub(super) fn restored(&mut self, ids: impl IntoIterator<Item = u32>) {
        self.one.saved.extend(ids);
    }

    /// Check the captures of this run again, once the saved session's devices are known (they
    /// were not while the restore prompt waited): a capture of a device the saved session has is
    /// dropped now.
    pub(super) fn recheck(&mut self, captures: &mut [Capture]) {
        for at in 0..captures.len() {
            if captures[at].rtl433.is_some() && !self.dropping.contains(&captures[at].id) {
                self.drop_duplicate(captures, at);
            }
        }
    }

    /// These are the rtl_433 messages of session.db captures that are not in the list: for
    /// `one_per_device`, their devices have their capture. (Told at startup, maybe before the job
    /// starts.)
    pub(super) fn remember_stored<'a>(&mut self, messages: impl IntoIterator<Item = &'a Message>) {
        self.one.stored.extend(messages.into_iter().filter_map(identity));
    }

    /// The saved session is gone (`:clear`): no device has a stored capture any more.
    pub(super) fn forget_stored(&mut self) {
        self.one.stored.clear();
    }

    /// Hand the job the unknown captures it was not given yet, once its checks passed: to classify,
    /// or (classified in an earlier run) as seen. An error when the job has ended.
    fn hand(&mut self, captures: &[Capture]) -> Result<()> {
        let Self { classifier: Some(classifier), version: Some(_), handed, pending, epochs, one, .. } = self else {
            return Ok(());
        };
        for c in captures {
            if c.status != CaptureStatus::Unknown || c.own_tx.is_some() || handed.contains(&c.id) {
                continue;
            }
            let at = on_air_time(epochs, c);
            match &c.rtl433 {
                Some(outcome) => {
                    if one.on {
                        one.confirmations.sight(&outcome.messages, at, c.snr_db());
                    }
                    classifier.seen(at, c.snr_db(), outcome.messages.clone())?;
                }
                // A key file's capture: no pulses to run rtl_433 on.
                None if c.raw_pairs.is_empty() => {}
                None => {
                    let inverted = to_ook_inverted(&c.raw_pairs, c.frequency);
                    classifier.classify(c.id, at, c.snr_db(), to_ook(&c.raw_pairs, c.frequency), inverted)?;
                    pending.insert(c.id);
                }
            }
            handed.insert(c.id);
        }
        Ok(())
    }

    /// "rtl_433 25.12: 12 of 30 unknown captures are sensors (hidden), 2 waiting", of the captures
    /// in `captures`; `hiding`: the list hides the sensors.
    fn status(&self, captures: &[Capture], hiding: bool) -> String {
        let state = match (&self.stopped, &self.classifier, self.version) {
            (Some(why), _, _) => format!("rtl_433 is not used ({why})"),
            (None, None, _) => "rtl_433 is off (enabled = true under [rtl433] in config.ini)".to_string(),
            (None, Some(_), None) => "rtl_433 is starting".to_string(),
            (None, Some(_), Some(version)) => format!("rtl_433 {version}"),
        };
        let unknown = captures.iter().filter(|c| c.status == CaptureStatus::Unknown).count();
        let sensors = captures.iter().filter(|c| c.hidden_by_rtl433().is_some()).count();
        let failed = captures.iter().filter(|c| self.errors.contains(&c.id)).count();
        let listed = if hiding { "hidden" } else { "listed" };
        let are = if sensors == 1 { "is a sensor" } else { "are sensors" };
        let mut text = format!("{state}: {sensors} of {unknown} unknown capture{} {are} ({listed})", plural(unknown));
        if !self.pending.is_empty() {
            text.push_str(&format!(", {} waiting", self.pending.len()));
        }
        if failed > 0 {
            text.push_str(&format!(", {failed} failed (kat.log)"));
        }
        if self.one.dropped > 0 {
            let dropped = self.one.dropped;
            text.push_str(&format!(", {dropped} later capture{} of a device dropped (one_per_device)", plural(dropped)));
        }
        text
    }
}

impl App {
    /// Start the classifier job when `[rtl433] enabled` (once, from `App::new`).
    pub(super) fn start_rtl433(&mut self) {
        if !self.storage.config.rtl433_enabled {
            return;
        }
        self.rtl433.one.on = self.storage.config.rtl433_one_per_device;
        let program = self.storage.config.rtl433_program.clone();
        if let Some(notice) = self.rtl433.start(program) {
            self.show_rtl433(notice);
        }
    }

    /// Per-tick work (from `process_radio_events`): file the job's answers, hand it new captures.
    pub(super) fn rtl433_tick(&mut self) {
        for notice in self.rtl433.tick(&mut self.captures) {
            self.show_rtl433(notice);
        }
        let dropped = std::mem::take(&mut self.rtl433.dropping);
        if !dropped.is_empty() {
            self.drop_captures(&dropped.into_iter().collect());
        }
    }

    /// Take the captures `one_per_device` dropped out of the list, the selection staying on its
    /// capture, or on its row when that capture goes. No undo: each is a later capture of a device
    /// the list or session.db already has.
    fn drop_captures(&mut self, ids: &HashSet<u32>) {
        let selected_goes = self.selected_capture.and_then(|i| self.captures.get(i)).is_some_and(|c| ids.contains(&c.id));
        let row = self.selected_row().filter(|_| selected_goes);
        let (removed, selected) = super::input::remove_where(&mut self.captures, |c| ids.contains(&c.id), self.selected_capture);
        self.selected_capture = selected;
        if let Some(row) = row {
            self.select_row(row);
        }
        tracing::debug!("one_per_device dropped {} capture(s)", removed.len());
    }

    fn show_rtl433(&mut self, notice: Notice) {
        match notice {
            Notice::Started(msg) => {
                self.status_message.get_or_insert(msg);
            }
            Notice::Status(msg) => self.status_message = Some(msg),
            Notice::Error(msg) => self.last_error = Some(msg),
        }
    }

    /// `:rtl433` (how it goes), `:rtl433 show` / `:rtl433 hide` (the list lists or hides sensors).
    pub(super) fn rtl433_command(&mut self, args: &[&str]) {
        match args.first().map(|a| a.to_ascii_lowercase()).as_deref() {
            None => self.status_message = Some(self.rtl433.status(&self.captures, self.list_view.hide_sensors)),
            Some("show") => {
                self.list_view.hide_sensors = false;
                self.status_message = Some("Sensors are listed, dimmed (:rtl433 hide hides them)".to_string());
            }
            Some("hide") => {
                self.list_view.hide_sensors = true;
                self.keep_selection_shown();
                self.status_message = Some("Sensors are hidden (:rtl433 show lists them)".to_string());
            }
            Some(_) => self.last_error = Some("Usage: :rtl433 [show|hide]".to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capture::{OnAir, RfModulation, StoredLevelDuration};
    use crate::classify::rtl433::Message;
    use std::time::Duration;

    const WAIT: Duration = Duration::from_secs(20);

    fn testdata(name: &str) -> PathBuf {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("testdata/rtl433").join(name)
    }

    /// State whose job runs `fake` and passed its checks.
    fn ready(fake: &str) -> Rtl433State {
        let mut state = Rtl433State::default();
        assert_eq!(state.start(testdata(fake)), None);
        let notices = answer(&mut state, &mut []);
        assert!(matches!(notices[..], [Notice::Started(_)]), "{notices:?}");
        state
    }

    /// Wait for the job's next event and file it.
    fn answer(state: &mut Rtl433State, captures: &mut [Capture]) -> Vec<Notice> {
        let event = state.classifier.as_ref().expect("the job runs").wait_event(WAIT).expect("an event");
        state.event(captures, event)
    }

    fn message(model: &str) -> Message {
        let serde_json::Value::Object(fields) = serde_json::json!({"id": 185, "channel": 1}) else {
            unreachable!("a JSON object")
        };
        Message { protocol: 19, model: model.to_string(), fields, inverted: false }
    }

    /// An unknown capture of burst `start_us` (session 1) from path `rf`, with rtl_433's outcome.
    fn capture(id: u32, rf: RfModulation, start_us: u64, outcome: Option<(&[&str], Option<Verdict>)>) -> Capture {
        let pairs = vec![StoredLevelDuration { level: true, duration_us: 500 }];
        let mut c = Capture::from_pairs_with_rf(id, 433_920_000, pairs, Some(rf));
        c.on_air = Some(OnAir { session: 1, start_us, end_us: start_us + 500, signal_us: start_us });
        c.rtl433 = outcome.map(|(models, hidden)| Rtl433Outcome {
            messages: models.iter().map(|m| message(m)).collect(),
            hidden,
        });
        c
    }

    const REPEATED: Option<Verdict> = Some(Verdict::Repeated(0));

    #[test]
    fn a_hidden_burst_hides_its_other_path() {
        let captures = [
            capture(1, RfModulation::AM, 1_000, Some((&["Nexus-TH", "Nexus-TH"], REPEATED))),
            capture(2, RfModulation::FM, 1_000, Some((&[], None))),
            // Another burst, and the same path: not copies.
            capture(3, RfModulation::FM, 9_000, Some((&[], None))),
            capture(4, RfModulation::AM, 1_000, Some((&[], None))),
        ];
        assert_eq!(copies(&captures, 0), [(1, Verdict::CopyOf(1))]);
    }

    #[test]
    fn a_burst_is_hidden_as_the_copy_of_its_hidden_other_path() {
        let captures = [
            capture(1, RfModulation::AM, 1_000, Some((&["Nexus-TH", "Nexus-TH"], REPEATED))),
            capture(2, RfModulation::FM, 1_000, Some((&["Nexus-TH"], None))),
        ];
        assert_eq!(copies(&captures, 1), [(1, Verdict::CopyOf(1))]);
    }

    #[test]
    fn a_copy_with_something_that_may_not_be_hidden_stays() {
        let captures = [
            capture(1, RfModulation::AM, 1_000, Some((&["Nexus-TH", "Nexus-TH"], REPEATED))),
            capture(2, RfModulation::FM, 1_000, Some((&["Generic-Remote"], None))),
        ];
        assert_eq!(copies(&captures, 0), []);
        assert_eq!(copies(&captures, 1), []);
    }

    #[test]
    fn copies_need_an_outcome_a_rule_and_an_unknown_capture() {
        // The other path not classified yet: its own outcome decides when it comes.
        let waiting = [
            capture(1, RfModulation::AM, 1_000, Some((&["Nexus-TH", "Nexus-TH"], REPEATED))),
            capture(2, RfModulation::FM, 1_000, None),
        ];
        assert_eq!(copies(&waiting, 0), []);
        // A copy is no reason for another copy.
        let chained = [
            capture(1, RfModulation::AM, 1_000, Some((&[], Some(Verdict::CopyOf(7))))),
            capture(2, RfModulation::FM, 1_000, Some((&[], None))),
        ];
        assert_eq!(copies(&chained, 0), []);
        assert_eq!(copies(&chained, 1), []);
        // A decoded capture is never hidden.
        let mut decoded = capture(2, RfModulation::FM, 1_000, Some((&[], None)));
        decoded.status = CaptureStatus::Decoded;
        let with_decoded = [capture(1, RfModulation::AM, 1_000, Some((&["Nexus-TH", "Nexus-TH"], REPEATED))), decoded];
        assert_eq!(copies(&with_decoded, 0), []);
    }

    #[test]
    fn captures_without_an_on_air_time_have_no_copies() {
        // A restored capture (the on-air time is not saved).
        let mut restored = capture(2, RfModulation::FM, 1_000, Some((&[], None)));
        restored.on_air = None;
        let captures = [capture(1, RfModulation::AM, 1_000, Some((&["Nexus-TH", "Nexus-TH"], REPEATED))), restored];
        assert_eq!(copies(&captures, 0), []);
    }

    #[cfg(unix)]
    #[test]
    fn each_unknown_capture_is_handed_once_and_its_answer_filed() {
        let mut state = ready("fake-rtl_433-ok");
        let mut decoded = capture(2, RfModulation::AM, 2_000, None);
        decoded.status = CaptureStatus::Decoded;
        let mut own = capture(3, RfModulation::AM, 3_000, None);
        own.own_tx = Some("Flipper".to_string());
        // A key file's capture: no pulses.
        let key_file = Capture::from_pairs_with_rf(4, 433_920_000, Vec::new(), None);
        let classified_before = capture(5, RfModulation::AM, 5_000, Some((&["Nexus-TH"], None)));
        let mut captures = vec![capture(1, RfModulation::AM, 1_000, None), decoded, own, key_file, classified_before];

        assert_eq!(state.tick(&mut captures), []);
        assert_eq!((&state.pending, &state.handed), (&HashSet::from([1]), &HashSet::from([1, 4, 5])));
        assert_eq!(answer(&mut state, &mut captures), []);

        let outcome = captures[0].rtl433.as_ref().expect("the answer is filed");
        assert_eq!((outcome.messages[0].model.as_str(), outcome.hidden), ("inFactory-TH", None));
        assert!(state.pending.is_empty());
        // Handed once: the next tick sends nothing.
        assert_eq!(state.tick(&mut captures), []);
        assert!(state.pending.is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn a_capture_deleted_before_its_answer_is_handed_again_when_an_undo_brings_it_back() {
        let mut state = ready("fake-rtl_433-ok");
        let mut captures = vec![capture(1, RfModulation::AM, 1_000, None)];
        state.tick(&mut captures);
        let deleted = captures.remove(0);

        assert_eq!(answer(&mut state, &mut captures), []);
        assert!(!state.handed.contains(&1));

        captures.push(deleted);
        state.tick(&mut captures);
        assert_eq!(state.pending, HashSet::from([1]));
        answer(&mut state, &mut captures);
        assert!(captures[0].rtl433.is_some());
    }

    #[cfg(unix)]
    #[test]
    fn nothing_is_handed_before_rtl433_passed_its_checks() {
        let mut state = Rtl433State::default();
        assert_eq!(state.start(testdata("fake-rtl_433-ok")), None);
        state.hand(&[capture(1, RfModulation::AM, 1_000, None)]).expect("the job runs");
        assert!(state.handed.is_empty() && state.pending.is_empty());
    }

    #[test]
    fn rtl433_that_fails_its_checks_is_not_used_and_says_why() {
        let mut state = Rtl433State::default();
        // The thread starts; opening rtl_433 is its first work.
        assert_eq!(state.start(testdata("no-such-rtl_433")), None);
        let notices = answer(&mut state, &mut []);

        let [Notice::Error(msg)] = &notices[..] else { panic!("an error, not {notices:?}") };
        assert!(msg.starts_with("rtl_433 is not used: ") && msg.contains("no-such-rtl_433"), "{msg}");
        assert!(state.status(&[], true).starts_with("rtl_433 is not used ("));
        // Nothing is handed any more.
        assert_eq!(state.tick(&mut [capture(1, RfModulation::AM, 1_000, None)]), []);
        assert!(state.handed.is_empty());
    }

    #[test]
    fn the_status_counts_the_sensors_and_failures_among_the_listed_captures() {
        let mut state = Rtl433State::default();
        let mut captures = vec![
            capture(1, RfModulation::AM, 1_000, Some((&["Nexus-TH", "Nexus-TH"], REPEATED))),
            capture(2, RfModulation::AM, 9_000, None),
            capture(3, RfModulation::AM, 20_000, None),
        ];
        for id in [2, 3] {
            let failed = Event::Classified { id, result: Err("boom".to_string()) };
            assert_eq!(state.event(&mut captures, failed), [Notice::Error(format!("rtl_433 failed on capture #{id:02}: boom"))]);
        }
        // A deleted capture's failure is not counted.
        captures.pop();
        assert_eq!(
            state.status(&captures, true),
            "rtl_433 is off (enabled = true under [rtl433] in config.ini): 1 of 2 unknown captures is a sensor (hidden), 1 failed (kat.log)"
        );
    }

    #[test]
    fn a_model_not_in_the_table_is_reported_once() {
        let mut state = Rtl433State::default();
        let mut captures = vec![capture(1, RfModulation::AM, 1_000, None), capture(2, RfModulation::AM, 9_000, None)];
        let outcome = || Rtl433Outcome { messages: vec![message("Future-Device")], hidden: None };
        let notices = state.file(&mut captures, 1, outcome());
        assert!(matches!(&notices[..], [Notice::Status(msg)] if msg.contains("Future-Device is not in KAT's table")), "{notices:?}");
        assert_eq!(state.file(&mut captures, 2, outcome()), []);
    }

    /// State with `one_per_device` on.
    fn one_per_device() -> Rtl433State {
        let mut state = Rtl433State::default();
        state.one.on = true;
        state
    }

    /// File `models` (each message id 185, channel 1) for capture `id`; the ids dropped with it,
    /// which leave `captures` as they leave the app's list.
    fn file_models(state: &mut Rtl433State, captures: &mut Vec<Capture>, id: u32, models: &[&str]) -> Vec<u32> {
        let outcome = Rtl433Outcome { messages: models.iter().map(|m| message(m)).collect(), hidden: None };
        state.file(captures, id, outcome);
        let dropped = std::mem::take(&mut state.dropping);
        captures.retain(|c| !dropped.contains(&c.id));
        dropped
    }

    #[test]
    fn one_per_device_keeps_the_first_capture_of_a_device() {
        let mut state = one_per_device();
        let mut captures: Vec<Capture> = (1..=3).map(|id| capture(id, RfModulation::AM, u64::from(id) * 60_000_000, None)).collect();
        assert_eq!(file_models(&mut state, &mut captures, 1, &["Nexus-TH"]), [] as [u32; 0], "the first");
        assert_eq!(file_models(&mut state, &mut captures, 2, &["Nexus-TH"]), [2], "a later one");
        // A remote's later capture too: one per device, whatever it is.
        assert_eq!(file_models(&mut state, &mut captures, 3, &["Generic-Remote"]), [] as [u32; 0]);
        captures.push(capture(4, RfModulation::AM, 300_000_000, None));
        assert_eq!(file_models(&mut state, &mut captures, 4, &["Generic-Remote"]), [4]);
        assert!(state.status(&captures, true).ends_with(", 2 later captures of a device dropped (one_per_device)"));

        let mut off = Rtl433State::default();
        let mut captures: Vec<Capture> = (1..=2).map(|id| capture(id, RfModulation::AM, u64::from(id) * 60_000_000, None)).collect();
        file_models(&mut off, &mut captures, 1, &["Nexus-TH"]);
        assert_eq!(file_models(&mut off, &mut captures, 2, &["Nexus-TH"]), [] as [u32; 0], "off: every capture stays");
    }

    /// A message without a real id names no device: a keyfob a decoder labels (id 0, or none, in
    /// the corpus) must not shrink to one capture.
    #[test]
    fn a_capture_with_a_message_without_a_real_id_is_kept() {
        let mut state = one_per_device();
        let mut captures: Vec<Capture> = (1..=4).map(|id| capture(id, RfModulation::AM, u64::from(id) * 60_000_000, None)).collect();
        let no_id = |id: serde_json::Value| {
            let serde_json::Value::Object(mut fields) = serde_json::json!({"channel": 1}) else { unreachable!("a JSON object") };
            if !id.is_null() {
                fields.insert("id".to_string(), id);
            }
            Rtl433Outcome { messages: vec![Message { protocol: 19, model: "Nexus-TH".to_string(), fields, inverted: false }], hidden: None }
        };
        for (id, value) in [(1, serde_json::json!(0)), (2, serde_json::json!(0)), (3, serde_json::Value::Null)] {
            state.file(&mut captures, id, no_id(value));
        }
        assert!(state.dropping.is_empty(), "{:?}", state.dropping);
        // A known device and a message without an id: kept for the latter.
        file_models(&mut state, &mut captures, 1, &["Nexus-TH"]);
        let mut both = no_id(serde_json::json!(0));
        both.messages.push(message("Nexus-TH"));
        state.file(&mut captures, 4, both);
        assert!(state.dropping.is_empty(), "{:?}", state.dropping);
    }

    #[test]
    fn a_device_with_its_capture_in_session_db_has_none_added() {
        let mut state = one_per_device();
        state.remember_stored(&[message("Nexus-TH")]);
        let mut captures = vec![capture(1, RfModulation::AM, 1_000, None), capture(2, RfModulation::AM, 60_000_000, None)];
        assert_eq!(file_models(&mut state, &mut captures, 1, &["Nexus-TH"]), [1]);
        assert_eq!(file_models(&mut state, &mut captures, 2, &["Inkbird-ITH20R"]), [] as [u32; 0], "another device");
        state.forget_stored();
        captures.push(capture(3, RfModulation::AM, 120_000_000, None));
        assert_eq!(file_models(&mut state, &mut captures, 3, &["Nexus-TH"]), [] as [u32; 0], "after :clear");
    }

    /// The other demodulator path's capture of a dropped burst goes with it, whichever is
    /// answered first, unless it adds a device; the first burst's keeps its other path.
    #[test]
    fn the_other_path_of_a_dropped_burst_goes_with_it() {
        let mut state = one_per_device();
        let burst = |id, rf, start_us| capture(id, rf, start_us, None);
        let mut captures = vec![
            burst(1, RfModulation::AM, 1_000),
            burst(2, RfModulation::FM, 1_000),
            burst(3, RfModulation::AM, 60_000_000),
            burst(4, RfModulation::FM, 60_000_000),
            burst(5, RfModulation::AM, 120_000_000),
            burst(6, RfModulation::FM, 120_000_000),
            burst(7, RfModulation::AM, 180_000_000),
            burst(8, RfModulation::FM, 180_000_000),
            burst(9, RfModulation::AM, 240_000_000),
            burst(10, RfModulation::FM, 240_000_000),
        ];
        assert_eq!(file_models(&mut state, &mut captures, 1, &["Nexus-TH"]), [] as [u32; 0]);
        assert_eq!(file_models(&mut state, &mut captures, 2, &[]), [] as [u32; 0], "the first burst's other path");
        // The other path answered first, then the duplicate.
        assert_eq!(file_models(&mut state, &mut captures, 4, &[]), [] as [u32; 0]);
        assert_eq!(file_models(&mut state, &mut captures, 3, &["Nexus-TH"]), [3, 4]);
        // The duplicate first, then its other path.
        assert_eq!(file_models(&mut state, &mut captures, 5, &["Nexus-TH"]), [5]);
        assert_eq!(file_models(&mut state, &mut captures, 6, &[]), [6]);
        // An other path that adds a device stays: one named again a minute later. Named once so
        // far, it adds nothing, and goes.
        assert_eq!(file_models(&mut state, &mut captures, 7, &["Nexus-TH"]), [7]);
        assert_eq!(file_models(&mut state, &mut captures, 8, &["Generic-Remote"]), [8], "named once");
        assert_eq!(file_models(&mut state, &mut captures, 9, &["Nexus-TH"]), [9]);
        assert_eq!(file_models(&mut state, &mut captures, 10, &["Generic-Remote"]), [] as [u32; 0], "named again");
    }

    #[test]
    fn a_decoded_capture_and_kats_own_transmission_are_never_dropped() {
        let mut state = one_per_device();
        let mut captures: Vec<Capture> = (1..=3).map(|id| capture(id, RfModulation::AM, u64::from(id) * 60_000_000, None)).collect();
        file_models(&mut state, &mut captures, 1, &["Nexus-TH"]);
        captures[1].status = CaptureStatus::Decoded;
        captures[2].own_tx = Some("HackRF".to_string());
        assert_eq!(file_models(&mut state, &mut captures, 2, &["Nexus-TH"]), [] as [u32; 0]);
        assert_eq!(file_models(&mut state, &mut captures, 3, &["Nexus-TH"]), [] as [u32; 0]);
    }

    /// With `one_per_device` an unknown capture of this run waits for rtl_433's answer before it
    /// is saved, and so does the other path's capture of its burst, answered or not. Not: one
    /// answered on its own, a restored one, once rtl_433 failed on it, or once rtl_433 stopped.
    #[cfg(unix)]
    #[test]
    fn a_capture_waiting_for_rtl433_is_held_back_from_the_save() {
        let mut state = ready("fake-rtl_433-ok");
        let mut decoded = capture(4, RfModulation::AM, 4_000, None);
        decoded.status = CaptureStatus::Decoded;
        let captures = vec![
            capture(1, RfModulation::AM, 1_000, None),
            // Its burst's other path, answered: it goes if #1 goes.
            capture(2, RfModulation::FM, 1_000, Some((&[], None))),
            capture(3, RfModulation::AM, 3_000, Some((&["Nexus-TH"], None))),
            decoded,
            Capture::from_pairs_with_rf(5, 433_920_000, Vec::new(), None),
            capture(6, RfModulation::AM, 6_000, None),
        ];
        assert!(state.held(&captures).is_empty(), "one_per_device is off");
        state.one.on = true;
        assert_eq!(state.held(&captures), HashSet::from([1, 2, 6]));
        state.restored([6]);
        assert_eq!(state.held(&captures), HashSet::from([1, 2]), "restored: in the saved session already");
        state.errors.insert(1);
        assert!(state.held(&captures).is_empty(), "rtl_433 failed on #1");
        state.errors.clear();
        state.stop("gone".to_string());
        assert!(state.held(&captures).is_empty(), "rtl_433 stopped");
    }

    /// A capture restored from the saved session is never dropped, nor is the other path of its
    /// burst dropped with a capture of this run.
    #[test]
    fn a_restored_capture_is_never_dropped() {
        let mut state = one_per_device();
        let mut captures: Vec<Capture> = (1..=3).map(|id| capture(id, RfModulation::AM, u64::from(id) * 60_000_000, None)).collect();
        state.restored([2, 3]);
        file_models(&mut state, &mut captures, 1, &["Nexus-TH"]);
        assert_eq!(file_models(&mut state, &mut captures, 2, &["Nexus-TH"]), [] as [u32; 0], "saved before");
        captures.push(capture(4, RfModulation::FM, 180_000_000, Some((&[], None))));
        state.restored([4]);
        captures.insert(3, capture(5, RfModulation::AM, 180_000_000, None));
        assert_eq!(file_models(&mut state, &mut captures, 5, &["Nexus-TH"]), [5], "#4, its other path, was restored");
    }

    /// What came in while the restore prompt waited is checked against the restored captures and
    /// session.db's other devices once they are known.
    #[test]
    fn captures_of_the_prompt_are_checked_against_the_saved_session() {
        let mut state = one_per_device();
        let mut captures: Vec<Capture> = (1..=3).map(|id| capture(id, RfModulation::AM, u64::from(id) * 60_000_000, None)).collect();
        file_models(&mut state, &mut captures, 1, &["Nexus-TH"]);
        file_models(&mut state, &mut captures, 2, &["Generic-Remote"]);
        file_models(&mut state, &mut captures, 3, &["Inkbird-ITH20R"]);
        // 'y': #9 restored, with Nexus-TH; session.db has the remote among its older captures.
        captures.push(capture(9, RfModulation::AM, 1, Some((&["Nexus-TH"], None))));
        state.restored([9]);
        state.remember_stored(&[message("Generic-Remote")]);
        state.recheck(&mut captures);
        assert_eq!(std::mem::take(&mut state.dropping), [1, 2]);
    }

    /// A capture kept beside a dropped one is no copy of it any more: it holds something of its
    /// own (here a message without an id).
    #[test]
    fn a_kept_copy_of_a_dropped_capture_is_shown_again() {
        let mut state = one_per_device();
        let mut captures = vec![capture(1, RfModulation::AM, 1_000, None), capture(2, RfModulation::AM, 60_000_000, None)];
        file_models(&mut state, &mut captures, 1, &["Nexus-TH"]);
        let mut copy = capture(3, RfModulation::FM, 60_000_000, Some((&["Inkbird-ITH20R"], Some(Verdict::CopyOf(2)))));
        copy.rtl433.as_mut().expect("an outcome").messages[0].fields.remove("id");
        captures.push(copy);
        assert_eq!(file_models(&mut state, &mut captures, 2, &["Nexus-TH"]), [2]);
        let copy = captures.iter().find(|c| c.id == 3).expect("kept: something of its own");
        assert_eq!(copy.rtl433.as_ref().and_then(|o| o.hidden), None);
    }

    /// A device without a capture adds one only once it is confirmed: beside a device that has
    /// its capture, one named for the first time adds nothing, and the capture goes; named again a
    /// minute later on its own, it is kept as that device's capture.
    #[test]
    fn a_device_adds_a_capture_once_confirmed() {
        let mut state = one_per_device();
        let mut captures: Vec<Capture> = (1..=4).map(|id| capture(id, RfModulation::AM, u64::from(id) * 60_000_000, None)).collect();
        assert_eq!(file_models(&mut state, &mut captures, 1, &["Nexus-TH"]), [] as [u32; 0], "named once, on its own: kept");
        assert_eq!(file_models(&mut state, &mut captures, 2, &["Nexus-TH", "Inkbird-ITH20R"]), [2], "Inkbird named once");
        assert_eq!(file_models(&mut state, &mut captures, 3, &["Inkbird-ITH20R"]), [] as [u32; 0], "Inkbird confirmed");
        assert_eq!(file_models(&mut state, &mut captures, 4, &["Nexus-TH", "Inkbird-ITH20R"]), [4], "both have their capture");
    }

    /// A weak signal's label on noise confirms no device, even under the same id each time, so it
    /// never keeps a capture beside a device that has its capture; a strong one may be a device
    /// that is there.
    #[test]
    fn a_label_on_noise_never_keeps_a_capture() {
        let with_snr = |id: u32, snr_db: f32| {
            let mut c = capture(id, RfModulation::AM, u64::from(id) * 60_000_000, None);
            c.measured = Some(crate::capture::RfMeasurement { offset_hz: 0.0, snr_db, deviation_hz: None, burst_us: 500, both_paths: false });
            c
        };
        let mut state = one_per_device();
        let mut captures = vec![with_snr(1, 3.0), with_snr(2, 3.0), with_snr(3, 3.0), with_snr(4, 12.0), with_snr(5, 12.0)];
        file_models(&mut state, &mut captures, 1, &["Nexus-TH"]);
        for id in [2, 3] {
            assert_eq!(file_models(&mut state, &mut captures, id, &["Nexus-TH", "Interlogix-Security"]), [id], "weak");
        }
        assert_eq!(file_models(&mut state, &mut captures, 4, &["Nexus-TH", "Interlogix-Security"]), [4], "named once strong");
        assert_eq!(file_models(&mut state, &mut captures, 5, &["Nexus-TH", "Interlogix-Security"]), [] as [u32; 0], "confirmed");
    }

    #[test]
    fn the_known_device_rule_counts_on_the_on_air_clock_of_a_receive_session() {
        let mut epochs = HashMap::new();
        let t0 = DateTime::from_timestamp(1_765_000_000, 0).expect("a valid time");
        let mut first = capture(1, RfModulation::AM, 5_000_000, None);
        first.timestamp = t0;
        // From a file read faster than it was recorded: listed a second later, 60 s later on the air.
        let mut later = capture(2, RfModulation::AM, 65_000_000, None);
        later.timestamp = t0 + TimeDelta::seconds(1);
        let mut restored = capture(3, RfModulation::AM, 0, None);
        restored.on_air = None;
        restored.timestamp = t0 + TimeDelta::seconds(7);

        assert_eq!(on_air_time(&mut epochs, &first), t0);
        assert_eq!(on_air_time(&mut epochs, &later), t0 + TimeDelta::seconds(60));
        assert_eq!(on_air_time(&mut epochs, &restored), restored.timestamp);
    }
}
