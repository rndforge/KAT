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

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use anyhow::Result;
use chrono::{DateTime, TimeDelta, Utc};

use super::App;
use crate::capture::{Capture, CaptureStatus, Rtl433Outcome};
use crate::classify::job::{Classifier, Event};
use crate::classify::mapping::{class_of, TABLE_VERSION};
use crate::classify::ook::to_ook;
use crate::classify::rtl433::Version;
use crate::classify::rules::{may_hide_copy, Verdict};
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
            && c.rtl433.as_ref().is_some_and(|o| o.hidden.is_none() && may_hide_copy(&o.messages))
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
        captures[at].rtl433 = Some(outcome);
        for (i, verdict) in copies(captures, at) {
            if let Some(o) = captures[i].rtl433.as_mut() {
                o.hidden = Some(verdict);
            }
        }
        notices
    }

    /// Hand the job the unknown captures it was not given yet, once its checks passed: to classify,
    /// or (classified in an earlier run) as seen. An error when the job has ended.
    fn hand(&mut self, captures: &[Capture]) -> Result<()> {
        let Self { classifier: Some(classifier), version: Some(_), handed, pending, epochs, .. } = self else {
            return Ok(());
        };
        for c in captures {
            if c.status != CaptureStatus::Unknown || c.own_tx.is_some() || handed.contains(&c.id) {
                continue;
            }
            let at = on_air_time(epochs, c);
            match &c.rtl433 {
                Some(outcome) => classifier.seen(at, outcome.messages.clone())?,
                // A key file's capture: no pulses to run rtl_433 on.
                None if c.raw_pairs.is_empty() => {}
                None => {
                    classifier.classify(c.id, at, to_ook(&c.raw_pairs, c.frequency))?;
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
        text
    }
}

impl App {
    /// Start the classifier job when `[rtl433] enabled` (once, from `App::new`).
    pub(super) fn start_rtl433(&mut self) {
        if !self.storage.config.rtl433_enabled {
            return;
        }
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
                self.status_message = Some("Sensors are listed, marked Sensor (:rtl433 hide hides them)".to_string());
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
        Message { protocol: 19, model: model.to_string(), fields }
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
