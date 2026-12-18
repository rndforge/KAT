//! The classifier job: one background thread that opens rtl_433 ([Rtl433::open]), then runs it on
//! each capture it is given, on its pulses and on them inverted ([decode]), and judges the messages
//! ([judge]) with one [SightingLog] for all of them. Requests are handled in the order they were sent; the answers
//! come back as [Event]s, which the app picks up without waiting ([Classifier::try_event]).
//!
//! Dropping the [Classifier] ends the thread once it has an answer it cannot send: requests already
//! queued are still handled up to the next answer, so it ends after at most two decodes, each
//! stopped at rtl_433's timeout. Nothing waits for it. When KAT exits first, an rtl_433 still
//! running ends at the end of its input (closed with KAT); only one that hangs regardless outlives
//! KAT.

use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver, Sender, TryRecvError};

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};

use super::rtl433::{Message, Rtl433, Version};
use super::rules::{judge, noise_prone, SightingLog, Verdict};

/// What the job answers.
#[derive(Debug)]
pub enum Event {
    /// rtl_433 passed [Rtl433::open]'s checks; requests are handled from now on.
    Ready(Version),
    /// rtl_433 failed [Rtl433::open]'s checks (the error, with its causes); the job has ended and
    /// handles no request.
    Failed(String),
    /// The answer for capture `id`: rtl_433's messages and whether the capture may be hidden, or
    /// why rtl_433 could not be run on it (the error, with its causes).
    Classified { id: u32, result: Result<(Vec<Message>, Option<Verdict>), String> },
}

enum Request {
    Classify { id: u32, at: DateTime<Utc>, snr_db: Option<f32>, ook: String, inverted: String },
    Seen { at: DateTime<Utc>, snr_db: Option<f32>, messages: Vec<Message> },
}

/// The app's end of the classifier job.
pub struct Classifier {
    requests: Sender<Request>,
    events: Receiver<Event>,
}

impl Classifier {
    /// Start the job's thread, which opens `program` first ([Event::Ready] or [Event::Failed]).
    pub fn start(program: PathBuf) -> Result<Self> {
        let (requests, request_rx) = mpsc::channel();
        let (event_tx, events) = mpsc::channel();
        std::thread::Builder::new()
            .name("rtl_433".to_string())
            .spawn(move || run(&program, &request_rx, &event_tx))
            .context("could not start the rtl_433 thread")?;
        Ok(Self { requests, events })
    }

    /// Run rtl_433 on a capture received at `at` with an SNR of `snr_db` (None: not measured): on
    /// its pulse data ([super::ook::to_ook]) and on its inverted pulse data
    /// ([super::ook::to_ook_inverted]; empty: none), see [decode].
    pub fn classify(&self, id: u32, at: DateTime<Utc>, snr_db: Option<f32>, ook: String, inverted: String) -> Result<()> {
        self.send(Request::Classify { id, at, snr_db, ook, inverted })
    }

    /// Record the devices of a capture classified before (by an earlier run of KAT), for the
    /// Known device rule; nothing is answered.
    pub fn seen(&self, at: DateTime<Utc>, snr_db: Option<f32>, messages: Vec<Message>) -> Result<()> {
        self.send(Request::Seen { at, snr_db, messages })
    }

    /// The next answer, if there is one.
    pub fn try_event(&self) -> Result<Option<Event>> {
        match self.events.try_recv() {
            Ok(event) => Ok(Some(event)),
            Err(TryRecvError::Empty) => Ok(None),
            Err(TryRecvError::Disconnected) => anyhow::bail!("the rtl_433 thread has ended"),
        }
    }

    /// The next answer, waiting up to `timeout` for it (tests: the app never waits).
    #[cfg(test)]
    pub fn wait_event(&self, timeout: std::time::Duration) -> Result<Event> {
        self.events.recv_timeout(timeout).context("no answer from the rtl_433 thread")
    }

    fn send(&self, request: Request) -> Result<()> {
        self.requests.send(request).ok().context("the rtl_433 thread has ended")
    }
}

/// The job's thread. Returns when the app's end is dropped, or after [Event::Failed].
fn run(program: &std::path::Path, requests: &Receiver<Request>, events: &Sender<Event>) {
    let rtl433 = match Rtl433::open(program) {
        Ok(rtl433) => rtl433,
        Err(e) => {
            // The app's end may already be gone (KAT is quitting): nobody is left to tell.
            let _ = events.send(Event::Failed(format!("{e:#}")));
            return;
        }
    };
    if events.send(Event::Ready(rtl433.version())).is_err() {
        return;
    }
    let mut log = SightingLog::new();
    for request in requests {
        let event = match request {
            Request::Seen { at, snr_db, messages } => {
                log.sight(&messages, at, snr_db);
                continue;
            }
            Request::Classify { id, at, snr_db, ook, inverted } => {
                let result = decode(&rtl433, &ook, &inverted).map_err(|e| format!("{e:#}")).map(|messages| {
                    let verdict = judge(&messages, at, snr_db, &mut log);
                    (messages, verdict)
                });
                Event::Classified { id, result }
            }
        };
        if events.send(event).is_err() {
            return;
        }
    }
}

/// rtl_433's messages for a capture: those of its pulse data `ook`, then those of its inverted
/// pulse data ([Message::inverted]) but for models whose decoders label noise ([noise_prone]):
/// in a night of live data the inverted pulses gave 103 messages of sensors that were there, and
/// 161 labels on noise, 160 of them of those models.
fn decode(rtl433: &Rtl433, ook: &str, inverted: &str) -> Result<Vec<Message>> {
    let mut messages = rtl433.decode(ook)?;
    if !inverted.is_empty() {
        let swapped = rtl433.decode(inverted).context("on the inverted pulses")?;
        let kept = swapped.into_iter().filter(|m| !noise_prone(&m.model));
        messages.extend(kept.map(|m| Message { inverted: true, ..m }));
    }
    Ok(messages)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    const WAIT: Duration = Duration::from_secs(20);

    fn testdata(name: &str) -> PathBuf {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("testdata/rtl433").join(name)
    }

    fn t(seconds: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_765_000_000 + seconds, 0).expect("a valid time")
    }

    fn next(classifier: &Classifier) -> Event {
        classifier.events.recv_timeout(WAIT).expect("an event from the job")
    }

    #[test]
    fn a_missing_program_fails_and_ends_the_job() {
        let classifier = Classifier::start(testdata("no-such-rtl_433")).expect("the thread starts");
        let Event::Failed(why) = next(&classifier) else { panic!("the job must fail") };
        assert!(why.contains("no-such-rtl_433"), "{why}");
        // The thread has returned: nothing handles requests any more.
        assert!(classifier.events.recv_timeout(WAIT).is_err());
        assert!(classifier.try_event().is_err());
    }

    #[cfg(unix)]
    #[test]
    fn captures_are_answered_in_order_and_judged_with_one_log() {
        // The fake prints the self-test's inFactory-TH id 15 once for any input: no repeat, so
        // only the Known device rule can hide it, at its third sighting.
        let classifier = Classifier::start(testdata("fake-rtl_433-ok")).expect("the thread starts");
        assert!(matches!(next(&classifier), Event::Ready(v) if v == Version { year: 25, month: 12 }));
        for (id, at) in [(1, 0), (2, 30), (3, 60)] {
            classifier.classify(id, t(at), None, String::new(), String::new()).expect("the job runs");
        }
        let mut verdicts = Vec::new();
        for want in [1, 2, 3] {
            let Event::Classified { id, result } = next(&classifier) else { panic!("an answer") };
            let (messages, verdict) = result.expect("the fake decodes");
            assert_eq!((id, messages.len(), messages[0].model.as_str()), (want, 1, "inFactory-TH"));
            verdicts.push(verdict);
        }
        assert_eq!(verdicts, [None, None, Some(Verdict::KnownDevice(0))]);
    }

    #[cfg(unix)]
    #[test]
    fn earlier_sightings_count_for_the_known_device_rule() {
        let classifier = Classifier::start(testdata("fake-rtl_433-ok")).expect("the thread starts");
        assert!(matches!(next(&classifier), Event::Ready(_)));
        let earlier = match classifier.classify(1, t(0), None, String::new(), String::new()).map(|()| next(&classifier)) {
            Ok(Event::Classified { result: Ok((messages, _)), .. }) => messages,
            other => panic!("an answer, not {other:?}"),
        };
        classifier.seen(t(30), None, earlier).expect("the job runs");
        classifier.classify(2, t(60), None, String::new(), String::new()).expect("the job runs");
        let Event::Classified { id: 2, result: Ok((_, verdict)) } = next(&classifier) else { panic!("an answer") };
        assert_eq!(verdict, Some(Verdict::KnownDevice(0)));
    }

    #[cfg(unix)]
    #[test]
    fn a_failed_decode_is_answered_for_its_capture_and_the_job_goes_on() {
        let classifier = Classifier::start(testdata("fake-rtl_433-fails-on-mark")).expect("the thread starts");
        assert!(matches!(next(&classifier), Event::Ready(_)));
        classifier.classify(1, t(0), None, "FAIL\n".to_string(), String::new()).expect("the job runs");
        classifier.classify(2, t(30), None, String::new(), String::new()).expect("the job runs");
        let Event::Classified { id: 1, result: Err(why) } = next(&classifier) else { panic!("a failure for 1") };
        assert!(why.contains("fake decode failure"), "{why}");
        let Event::Classified { id: 2, result: Ok((messages, None)) } = next(&classifier) else { panic!("an answer for 2") };
        assert_eq!(messages.len(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn a_failed_decode_of_the_inverted_pulses_fails_the_capture() {
        let classifier = Classifier::start(testdata("fake-rtl_433-fails-on-mark")).expect("the thread starts");
        assert!(matches!(next(&classifier), Event::Ready(_)));
        classifier.classify(1, t(0), None, String::new(), "FAIL\n".to_string()).expect("the job runs");
        let Event::Classified { id: 1, result: Err(why) } = next(&classifier) else { panic!("a failure for 1") };
        assert!(why.contains("on the inverted pulses") && why.contains("fake decode failure"), "{why}");
    }

    /// The inverted pulses' messages follow the others, marked, without those of models whose
    /// decoders label noise. Decoded both ways, a message is not repeated.
    #[cfg(unix)]
    #[test]
    fn the_inverted_pulses_messages_follow_without_labels_on_noise() {
        let classifier = Classifier::start(testdata("fake-rtl_433-noise-on-mark")).expect("the thread starts");
        assert!(matches!(next(&classifier), Event::Ready(_)));
        classifier.classify(1, t(0), None, "NOISE\n".to_string(), "NOISE\n".to_string()).expect("the job runs");
        let Event::Classified { id: 1, result: Ok((messages, verdict)) } = next(&classifier) else { panic!("an answer") };
        let found: Vec<(&str, bool)> = messages.iter().map(|m| (m.model.as_str(), m.inverted)).collect();
        assert_eq!(found, [("Interlogix-Security", false), ("inFactory-TH", false), ("inFactory-TH", true)]);
        assert_eq!(verdict, None);
    }
}
