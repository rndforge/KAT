//! When rtl_433's messages for a capture count, so that the capture may be hidden. A single label
//! never does: rtl_433's decoders also label noise and foreign signals, and in a corpus of keyfob
//! recordings KAT could not decode, 22 % got a sensor label. Two rules, each measured to hide none
//! of those keyfobs, and both only for models whose class may be hidden
//! ([DeviceClass::is_filterable]):
//!
//! - **Repeated** (R2s): the capture holds the same message twice or more. Sensors repeat each
//!   transmission; noise does not decode to the same message twice. Fields that count the repeats
//!   ([PER_REPEAT_FIELDS]) are left out of the comparison.
//! - **Known device** (X3): the device (model, id, channel, subtype) was seen in at least two
//!   earlier captures within [WINDOW], each at least [MIN_GAP] after the one before, and this
//!   capture comes [MIN_GAP] or more after the last of them. This catches sensors that send one
//!   message per transmission (Nexus-TH folds its repeats into one). Only messages with a real
//!   device id count (present and not 0): mislabels in the corpus that recurred across
//!   recordings had none, or id 0.
//!
//!   Accepted risk: X3 also trusts decoders that check no checksum (Nexus-TH among them). If such
//!   a decoder gives a fixed-code remote the same wrong id every time, X3 hides that remote from
//!   the third press on (each at least [MIN_GAP] apart, within [WINDOW]). Leaving those decoders
//!   out would cut the hidden share in the live data from 55 % to 40 %, nearly all of it Nexus-TH;
//!   hiding only filters the view and can be turned off, so the rule keeps them.
//!
//! A capture that also holds a message of a model that may not be hidden (a remote, an alarm
//! system device, a model the table does not know) stays visible whatever the rules say: rtl_433
//! saw something in it that is no sensor. In the live data no capture held both.
//!
//! In the live data (5.5 h at 433.92 MHz) the two rules hid 55 % of the Unknown captures, all of
//! them weather sensors.

use std::collections::HashMap;

use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::mapping::{class_of, DeviceClass};
use super::rtl433::Message;

/// Fields that number the repeats of one transmission (WT450-TH sends `seq` 0, 1, 2), so they are
/// no part of a message for [repeated_message]. The live data needed no other. Other counters
/// (`sequence`, `message_num`) are compared: unmeasured, and leaving them out could only hide more.
pub const PER_REPEAT_FIELDS: &[&str] = &["seq"];
/// How far back [SightingLog] looks for earlier captures of a device.
pub const WINDOW: Duration = Duration::seconds(600);
/// The least time between two sightings that count for [SightingLog] (a transmission split into
/// several captures is one sighting).
pub const MIN_GAP: Duration = Duration::seconds(20);

/// Why a capture may be hidden. A message is named by its place in the capture's messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Verdict {
    /// The capture holds this message twice or more.
    Repeated(usize),
    /// This message's device was seen in at least two earlier captures.
    KnownDevice(usize),
    /// The capture is the other demodulator path's copy of a burst whose capture (this ID) is
    /// hidden by one of the rules above, and holds nothing that may not be hidden
    /// ([may_hide_copy]). [judge] never gives it: the app, which knows both captures, does.
    CopyOf(u32),
}

/// Whether a capture received at `at`, with these messages, may be hidden, and why: Repeated
/// before Known device; never with a message of a model that may not be hidden. The capture's
/// devices are recorded in `log` either way.
pub fn judge(messages: &[Message], at: DateTime<Utc>, log: &mut SightingLog) -> Option<Verdict> {
    let repeated = repeated_message(messages).map(Verdict::Repeated);
    let known = log.sight(messages, at).map(Verdict::KnownDevice);
    if !may_hide_copy(messages) {
        return None;
    }
    repeated.or(known)
}

/// Whether a capture with these messages may be hidden as the copy of a hidden one
/// ([Verdict::CopyOf]): every message is of a filterable model. Also when rtl_433 decoded
/// nothing from it (the FM path's pulses of an OOK sensor often give nothing).
pub fn may_hide_copy(messages: &[Message]) -> bool {
    messages.iter().all(|m| filterable(&m.model))
}

/// Whether rtl_433 decoded something from a capture, and only models that may be hidden: a
/// sensor, though maybe not confirmed by a rule ([judge]).
pub fn only_sensors(messages: &[Message]) -> bool {
    !messages.is_empty() && may_hide_copy(messages)
}

/// The first message of a filterable model that the capture holds twice or more, its
/// [PER_REPEAT_FIELDS] left out of the comparison.
pub fn repeated_message(messages: &[Message]) -> Option<usize> {
    messages.iter().enumerate().position(|(i, m)| {
        let repeated = messages[i + 1..].iter().any(|other| same_message(m, other));
        filterable(&m.model) && repeated
    })
}

/// Whether `model` is in the table and its class may be hidden.
fn filterable(model: &str) -> bool {
    class_of(model).is_some_and(DeviceClass::is_filterable)
}

/// Whether two messages are the same but for their [PER_REPEAT_FIELDS].
fn same_message(a: &Message, b: &Message) -> bool {
    let fields = |m: &Message| {
        let mut f = m.fields.clone();
        f.retain(|key, _| !PER_REPEAT_FIELDS.contains(&key.as_str()));
        f
    };
    a.protocol == b.protocol && a.model == b.model && fields(a) == fields(b)
}

/// A device, by the fields that tell it from the others of its model. Values are kept as the
/// JSON rtl_433 printed (`93`, `"a1b2"`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Device {
    pub model: String,
    pub id: String,
    pub channel: Option<String>,
    pub subtype: Option<String>,
}

/// The device that sent `message`, when it counts for [SightingLog]: its model is filterable and
/// it has a real id ([identity]).
pub fn device(message: &Message) -> Option<Device> {
    if !filterable(&message.model) {
        return None;
    }
    identity(message)
}

/// The device that sent `message`, whatever its class, when it has a real id: a number other
/// than 0, or a text with a digit other than 0. A message without one (noise and foreign signals
/// a decoder labels often have none, or id 0) names no device.
pub fn identity(message: &Message) -> Option<Device> {
    let id = message.fields.get("id")?;
    let real = match id {
        Value::Number(n) => n.as_f64().is_some_and(|v| v != 0.0),
        // "0x0000" is 0 too: the hex prefix's x is no digit.
        Value::String(s) => {
            let digits = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")).unwrap_or(s);
            digits.chars().any(|c| c.is_ascii_alphanumeric() && c != '0')
        }
        _ => false,
    };
    let text = |key: &str| message.fields.get(key).map(Value::to_string);
    real.then(|| Device { model: message.model.clone(), id: id.to_string(), channel: text("channel"), subtype: text("subtype") })
}

/// When each device was seen, for the Known device rule. A capture's sightings count for the
/// captures after it (by time), whatever order they are judged in, as long as none is judged
/// more than [WINDOW] after a later one: a device's sightings older than [WINDOW] before its
/// latest are dropped, and so are devices with no sighting within [WINDOW] of a new one.
#[derive(Debug, Default)]
pub struct SightingLog {
    seen: HashMap<Device, Vec<DateTime<Utc>>>,
}

impl SightingLog {
    pub fn new() -> Self {
        Self::default()
    }

    /// For a capture at `at`: the first message whose device was seen in at least two earlier
    /// captures within [WINDOW], each [MIN_GAP] or more after the one before, with `at` [MIN_GAP]
    /// or more after the last of them. Then records the capture's devices as seen at `at`.
    pub fn sight(&mut self, messages: &[Message], at: DateTime<Utc>) -> Option<usize> {
        let devices: Vec<(usize, Device)> =
            messages.iter().enumerate().filter_map(|(i, m)| Some((i, device(m)?))).collect();
        let known = devices.iter().find(|(_, d)| self.is_known(d, at)).map(|&(i, _)| i);
        for (_, d) in devices {
            self.record(d, at);
        }
        known
    }

    fn is_known(&self, device: &Device, at: DateTime<Utc>) -> bool {
        let Some(times) = self.seen.get(device) else {
            return false;
        };
        let mut earlier: Vec<DateTime<Utc>> = times.iter().copied().filter(|&t| t < at && at - t <= WINDOW).collect();
        earlier.sort();
        let mut spaced: Vec<DateTime<Utc>> = Vec::new();
        for t in earlier {
            if spaced.last().is_none_or(|&last| t - last >= MIN_GAP) {
                spaced.push(t);
            }
        }
        spaced.len() >= 2 && spaced.last().is_some_and(|&last| at - last >= MIN_GAP)
    }

    fn record(&mut self, device: Device, at: DateTime<Utc>) {
        let times = self.seen.entry(device).or_default();
        if !times.contains(&at) {
            times.push(at);
        }
        let latest = times.iter().copied().max().unwrap_or(at);
        times.retain(|&t| latest - t <= WINDOW);
        // Devices not seen within WINDOW of `at` (noise labels with random ids among them).
        self.seen.retain(|_, times| times.iter().any(|&t| at - t <= WINDOW));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// A message as rtl_433 prints it, protocol 1 (the rules never look at the number alone).
    fn message(model: &str, fields: Value) -> Message {
        let Value::Object(fields) = fields else { panic!("fields must be a JSON object") };
        Message { protocol: 1, model: model.to_string(), fields }
    }

    fn nexus(id: u64, temperature_c: f64) -> Message {
        message("Nexus-TH", json!({"id": id, "channel": 1, "temperature_C": temperature_c}))
    }

    fn t(seconds: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_765_000_000 + seconds, 0).expect("a valid time")
    }

    /// A real id is a number other than 0, or a text with a digit other than 0; "0x0000" is 0.
    #[test]
    fn an_id_of_zero_names_no_device() {
        let with_id = |id: Value| message("Generic-Remote", json!({"id": id}));
        for zero in [json!(0), json!("0"), json!("0x0000"), json!("0X00"), json!("")] {
            assert_eq!(identity(&with_id(zero.clone())), None, "{zero}");
        }
        for real in [json!(185), json!("0x1a00"), json!("a1b2")] {
            assert!(identity(&with_id(real.clone())).is_some(), "{real}");
        }
        assert_eq!(identity(&message("Generic-Remote", json!({"cmd": 8}))), None, "no id");
        assert_eq!(device(&with_id(json!(185))), None, "a remote counts for one_per_device, not the rules");
    }

    #[test]
    fn a_message_held_twice_is_repeated() {
        let messages = [nexus(185, 3.5), nexus(185, 3.5)];
        assert_eq!(repeated_message(&messages), Some(0));
    }

    #[test]
    fn a_repeated_message_is_named_by_its_place() {
        let messages = [nexus(87, 3.5), nexus(185, 3.5), nexus(185, 3.5)];
        assert_eq!(repeated_message(&messages), Some(1));
    }

    #[test]
    fn a_copy_may_be_hidden_only_with_nothing_but_filterable_models() {
        assert!(may_hide_copy(&[]), "rtl_433 decoded nothing from it");
        assert!(may_hide_copy(&[nexus(185, 3.5)]));
        assert!(!may_hide_copy(&[nexus(185, 3.5), message("Generic-Remote", json!({"id": 4660}))]));
        assert!(!may_hide_copy(&[message("Some-Future-Sensor", json!({"id": 7}))]));
    }

    #[test]
    fn a_single_message_is_not_repeated() {
        assert_eq!(repeated_message(&[nexus(185, 3.5)]), None);
        assert_eq!(repeated_message(&[]), None);
    }

    #[test]
    fn messages_that_differ_in_a_field_are_not_repeated() {
        assert_eq!(repeated_message(&[nexus(185, 3.5), nexus(185, 3.6)]), None);
        assert_eq!(repeated_message(&[nexus(185, 3.5), nexus(186, 3.5)]), None);
    }

    #[test]
    fn repeats_that_differ_only_in_their_number_are_repeated() {
        let wt450 = |seq: u64| message("WT450-TH", json!({"id": 1, "channel": 2, "seq": seq, "temperature_C": 18.7}));
        let messages = [wt450(0), wt450(1), wt450(2)];
        assert_eq!(repeated_message(&messages), Some(0));
    }

    #[test]
    fn repeats_of_a_model_that_may_not_be_hidden_do_not_count() {
        let remote = message("Generic-Remote", json!({"id": 4660, "cmd": 8}));
        assert_eq!(repeated_message(&[remote.clone(), remote.clone()]), None);
        let unknown = message("Some-Future-Sensor", json!({"id": 7}));
        assert_eq!(repeated_message(&[unknown.clone(), unknown]), None);
    }

    #[test]
    fn a_device_needs_a_real_id_and_a_filterable_model() {
        assert!(device(&nexus(185, 3.5)).is_some());
        assert!(device(&nexus(0, 3.5)).is_none());
        assert!(device(&message("Nexus-TH", json!({"channel": 1}))).is_none());
        assert!(device(&message("Schrader", json!({"id": "00000000"}))).is_none());
        assert!(device(&message("Schrader", json!({"id": "0a1b2c3d"}))).is_some());
        assert!(device(&message("Generic-Remote", json!({"id": 4660}))).is_none());
    }

    #[test]
    fn devices_differ_by_channel_and_subtype() {
        let ch1 = device(&message("Nexus-TH", json!({"id": 185, "channel": 1}))).unwrap();
        let ch3 = device(&message("Nexus-TH", json!({"id": 185, "channel": 3}))).unwrap();
        assert_ne!(ch1, ch3);
        let rain = device(&message("Acurite-Rain", json!({"id": 9, "subtype": 1}))).unwrap();
        let wind = device(&message("Acurite-Rain", json!({"id": 9, "subtype": 2}))).unwrap();
        assert_ne!(rain, wind);
    }

    #[test]
    fn a_device_seen_in_two_spaced_earlier_captures_is_known() {
        let mut log = SightingLog::new();
        assert_eq!(log.sight(&[nexus(185, 3.5)], t(0)), None);
        assert_eq!(log.sight(&[nexus(185, 3.5)], t(58)), None);
        let third = [nexus(185, 3.6)];
        assert_eq!(log.sight(&third, t(116)), Some(0));
    }

    #[test]
    fn sightings_closer_than_the_gap_count_once() {
        let mut log = SightingLog::new();
        log.sight(&[nexus(185, 3.5)], t(0));
        log.sight(&[nexus(185, 3.5)], t(10));
        assert_eq!(log.sight(&[nexus(185, 3.5)], t(60)), None);
    }

    #[test]
    fn a_capture_too_soon_after_the_last_sighting_is_not_known() {
        let mut log = SightingLog::new();
        log.sight(&[nexus(185, 3.5)], t(0));
        log.sight(&[nexus(185, 3.5)], t(58));
        assert_eq!(log.sight(&[nexus(185, 3.5)], t(70)), None);
    }

    #[test]
    fn sightings_older_than_the_window_do_not_count() {
        let mut log = SightingLog::new();
        log.sight(&[nexus(185, 3.5)], t(0));
        log.sight(&[nexus(185, 3.5)], t(100));
        assert_eq!(log.sight(&[nexus(185, 3.5)], t(700)), None, "the sighting at 0 is 700 s old");
    }

    #[test]
    fn only_sightings_before_the_capture_count() {
        let mut log = SightingLog::new();
        log.sight(&[nexus(185, 3.5)], t(100));
        log.sight(&[nexus(185, 3.5)], t(200));
        assert_eq!(log.sight(&[nexus(185, 3.5)], t(50)), None);
    }

    #[test]
    fn other_devices_and_ids_of_0_are_not_known() {
        let mut log = SightingLog::new();
        for at in [0, 60] {
            log.sight(&[nexus(185, 3.5), nexus(0, 3.5)], t(at));
        }
        assert_eq!(log.sight(&[nexus(87, 3.5)], t(120)), None);
        assert_eq!(log.sight(&[nexus(0, 3.5)], t(120)), None);
    }

    #[test]
    fn judge_prefers_repeated_and_records_the_devices_either_way() {
        let mut log = SightingLog::new();
        let twice = [nexus(185, 3.5), nexus(185, 3.5)];
        assert_eq!(judge(&twice, t(0), &mut log), Some(Verdict::Repeated(0)));
        assert_eq!(judge(&twice, t(60), &mut log), Some(Verdict::Repeated(0)));
        let once = [nexus(185, 3.5)];
        assert_eq!(judge(&once, t(120), &mut log), Some(Verdict::KnownDevice(0)));
    }

    #[test]
    fn judge_keeps_a_capture_with_a_message_that_may_not_be_hidden() {
        let mut log = SightingLog::new();
        let remote = message("Generic-Remote", json!({"id": 4660, "cmd": 8}));
        let with_remote = [nexus(185, 3.5), nexus(185, 3.5), remote];
        assert_eq!(judge(&with_remote, t(0), &mut log), None);
        let unknown = message("Some-Future-Sensor", json!({"id": 7}));
        let with_unknown = [nexus(185, 3.5), nexus(185, 3.5), unknown];
        assert_eq!(judge(&with_unknown, t(60), &mut log), None);
        // Their sensor sightings still count for later captures.
        let once = [nexus(185, 3.5)];
        assert_eq!(judge(&once, t(120), &mut log), Some(Verdict::KnownDevice(0)));
    }

    #[test]
    fn judge_hides_nothing_without_a_rule() {
        let mut log = SightingLog::new();
        assert_eq!(judge(&[nexus(185, 3.5)], t(0), &mut log), None);
        assert_eq!(judge(&[], t(10), &mut log), None);
    }
}
