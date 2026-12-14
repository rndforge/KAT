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
//! A label on noise ([noise_label]: a model of [NOISE_PRONE_MODELS] in a capture weaker than
//! [NOISE_SNR_DB]) is no sighting of its device and keeps no capture visible: those models'
//! decoders print a message for noise with a new id each time.
//!
//! In the live data (5.5 h at 433.92 MHz) the two rules hid 55 % of the Unknown captures, all of
//! them weather sensors.

use std::collections::{HashMap, HashSet};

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
/// Models rtl_433 printed for noise and for keyfobs, with a new id each time, in KAT's
/// measurements: at least twice each, and never for a device that was there. The live data
/// (2321 unknown captures of a night at 433.92 MHz, 2026-12-13, their pulses also inverted) gave
/// 247 such messages, 240 of them below [NOISE_SNR_DB] (Interlogix-Security 175); the unknown
/// keyfobs of KAT's corpus of recordings gave the rest. A model seen once is not listed.
pub const NOISE_PRONE_MODELS: &[&str] = &[
    "Acurite-986",
    "Acurite-Rain",
    "Ambientweather-F007TH",
    "BurnhardBBQ",
    "Calibeur-RF104",
    "FHT",
    "FS20",
    "Ford-CarRemote",
    "Interlogix-Security",
    "Markisol",
    "Oregon-CM180i",
    "Regency-Remote",
    "Springfield-Soil",
    "TFA-303221",
    "Watts-WFHTRF",
];
/// Below this SNR a message of a [NOISE_PRONE_MODELS] model is taken for a label on noise. A
/// stronger one counts: a device of such a model may be there.
pub const NOISE_SNR_DB: f32 = 5.0;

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

/// Whether a capture received at `at` with an SNR of `snr_db` (None: not measured), with these
/// messages, may be hidden, and why: Repeated before Known device; never with a message of a
/// model that may not be hidden, unless that is a label on noise ([noise_label]). The capture's
/// devices are recorded in `log` either way.
pub fn judge(messages: &[Message], at: DateTime<Utc>, snr_db: Option<f32>, log: &mut SightingLog) -> Option<Verdict> {
    let repeated = repeated_message(messages).map(Verdict::Repeated);
    let known = log.sight(messages, at, snr_db).map(Verdict::KnownDevice);
    if !may_hide_copy(messages, snr_db) {
        return None;
    }
    repeated.or(known)
}

/// Whether a capture with these messages and this SNR may be hidden as the copy of a hidden one
/// ([Verdict::CopyOf]): every message is of a filterable model or a label on noise
/// ([noise_label]). Also when rtl_433 decoded nothing from it (the FM path's pulses of an OOK
/// sensor often give nothing).
pub fn may_hide_copy(messages: &[Message], snr_db: Option<f32>) -> bool {
    messages.iter().all(|m| filterable(&m.model) || noise_label(m, snr_db))
}

/// Whether rtl_433 decoded a sensor from a capture with this SNR, and nothing else but labels on
/// noise: a sensor, though maybe not confirmed by a rule ([judge]).
pub fn only_sensors(messages: &[Message], snr_db: Option<f32>) -> bool {
    let sensor = |m: &Message| filterable(&m.model) && !noise_label(m, snr_db);
    messages.iter().any(sensor) && may_hide_copy(messages, snr_db)
}

/// Whether `model`'s decoder labels noise ([NOISE_PRONE_MODELS]).
pub fn noise_prone(model: &str) -> bool {
    NOISE_PRONE_MODELS.contains(&model)
}

/// Whether `message`, from a capture with an SNR of `snr_db`, is taken for a label rtl_433 put on
/// noise: its model labels noise ([noise_prone]) and the capture is weaker than [NOISE_SNR_DB].
/// Not when the SNR was not measured (a file of pulses, a Flipper).
pub fn noise_label(message: &Message, snr_db: Option<f32>) -> bool {
    noise_prone(&message.model) && snr_db.is_some_and(|snr| snr < NOISE_SNR_DB)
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

/// Whether two messages are the same but for their [PER_REPEAT_FIELDS], and from the same pulses
/// (both from the capture's, or both from its inverted ones, [Message::inverted]): one
/// transmission decoded both ways is not sent twice.
fn same_message(a: &Message, b: &Message) -> bool {
    let fields = |m: &Message| {
        let mut f = m.fields.clone();
        f.retain(|key, _| !PER_REPEAT_FIELDS.contains(&key.as_str()));
        f
    };
    a.protocol == b.protocol && a.model == b.model && a.inverted == b.inverted && fields(a) == fields(b)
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

    /// For a capture at `at` with an SNR of `snr_db`: the first message whose device was seen in
    /// at least two earlier captures within [WINDOW], each [MIN_GAP] or more after the one before,
    /// with `at` [MIN_GAP] or more after the last of them. Then records the capture's devices as
    /// seen at `at`. Labels on noise ([noise_label]) are no sightings.
    pub fn sight(&mut self, messages: &[Message], at: DateTime<Utc>, snr_db: Option<f32>) -> Option<usize> {
        let devices: Vec<(usize, Device)> = messages
            .iter()
            .enumerate()
            .filter(|(_, m)| !noise_label(m, snr_db))
            .filter_map(|(i, m)| Some((i, device(m)?)))
            .collect();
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

/// The devices rtl_433 named in two captures at least [MIN_GAP] and at most [WINDOW] apart, for
/// `[rtl433] one_per_device`: a device that is there sends again, while a label rtl_433 puts on
/// noise names a new id each time (in a night of live data, 60 of the 90 captures one_per_device
/// kept as a device's first were such labels). Any device with a real id counts ([identity]), of
/// whatever class; labels on noise ([noise_label]) are no sightings. A confirmed device stays
/// confirmed. The sightings of the others are kept as [SightingLog] keeps them: the order they come
/// in does not matter, as long as none comes more than [WINDOW] after a later one.
#[derive(Debug, Default)]
pub struct Confirmations {
    confirmed: HashSet<Device>,
    seen: HashMap<Device, Vec<DateTime<Utc>>>,
}

impl Confirmations {
    /// Record the devices of a capture at `at` with an SNR of `snr_db`.
    pub fn sight(&mut self, messages: &[Message], at: DateTime<Utc>, snr_db: Option<f32>) {
        let devices = messages.iter().filter(|m| !noise_label(m, snr_db)).filter_map(identity);
        for device in devices {
            if self.confirmed.contains(&device) {
                continue;
            }
            let times = self.seen.entry(device.clone()).or_default();
            if times.iter().any(|&t| (MIN_GAP..=WINDOW).contains(&(at - t).abs())) {
                self.seen.remove(&device);
                self.confirmed.insert(device);
            } else if !times.contains(&at) {
                times.push(at);
                let latest = times.iter().copied().max().unwrap_or(at);
                times.retain(|&t| latest - t <= WINDOW);
            }
        }
        self.seen.retain(|_, times| times.iter().any(|&t| at - t <= WINDOW));
    }

    /// Whether `device` was named in two captures [MIN_GAP] to [WINDOW] apart.
    pub fn confirmed(&self, device: &Device) -> bool {
        self.confirmed.contains(device)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// A message as rtl_433 prints it, protocol 1 (the rules never look at the number alone).
    fn message(model: &str, fields: Value) -> Message {
        let Value::Object(fields) = fields else { panic!("fields must be a JSON object") };
        Message { protocol: 1, model: model.to_string(), fields, inverted: false }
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
        assert!(may_hide_copy(&[], None), "rtl_433 decoded nothing from it");
        assert!(may_hide_copy(&[nexus(185, 3.5)], None));
        assert!(!may_hide_copy(&[nexus(185, 3.5), message("Generic-Remote", json!({"id": 4660}))], None));
        assert!(!may_hide_copy(&[message("Some-Future-Sensor", json!({"id": 7}))], None));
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
    fn a_message_decoded_from_the_pulses_and_from_their_inversion_is_not_repeated() {
        let inverted = Message { inverted: true, ..nexus(185, 3.5) };
        assert_eq!(repeated_message(&[nexus(185, 3.5), inverted.clone()]), None);
        assert_eq!(repeated_message(&[nexus(185, 3.5), inverted.clone(), inverted]), Some(1));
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
        assert_eq!(log.sight(&[nexus(185, 3.5)], t(0), None), None);
        assert_eq!(log.sight(&[nexus(185, 3.5)], t(58), None), None);
        let third = [nexus(185, 3.6)];
        assert_eq!(log.sight(&third, t(116), None), Some(0));
    }

    #[test]
    fn sightings_closer_than_the_gap_count_once() {
        let mut log = SightingLog::new();
        log.sight(&[nexus(185, 3.5)], t(0), None);
        log.sight(&[nexus(185, 3.5)], t(10), None);
        assert_eq!(log.sight(&[nexus(185, 3.5)], t(60), None), None);
    }

    #[test]
    fn a_capture_too_soon_after_the_last_sighting_is_not_known() {
        let mut log = SightingLog::new();
        log.sight(&[nexus(185, 3.5)], t(0), None);
        log.sight(&[nexus(185, 3.5)], t(58), None);
        assert_eq!(log.sight(&[nexus(185, 3.5)], t(70), None), None);
    }

    #[test]
    fn sightings_older_than_the_window_do_not_count() {
        let mut log = SightingLog::new();
        log.sight(&[nexus(185, 3.5)], t(0), None);
        log.sight(&[nexus(185, 3.5)], t(100), None);
        assert_eq!(log.sight(&[nexus(185, 3.5)], t(700), None), None, "the sighting at 0 is 700 s old");
    }

    #[test]
    fn only_sightings_before_the_capture_count() {
        let mut log = SightingLog::new();
        log.sight(&[nexus(185, 3.5)], t(100), None);
        log.sight(&[nexus(185, 3.5)], t(200), None);
        assert_eq!(log.sight(&[nexus(185, 3.5)], t(50), None), None);
    }

    #[test]
    fn other_devices_and_ids_of_0_are_not_known() {
        let mut log = SightingLog::new();
        for at in [0, 60] {
            log.sight(&[nexus(185, 3.5), nexus(0, 3.5)], t(at), None);
        }
        assert_eq!(log.sight(&[nexus(87, 3.5)], t(120), None), None);
        assert_eq!(log.sight(&[nexus(0, 3.5)], t(120), None), None);
    }

    #[test]
    fn judge_prefers_repeated_and_records_the_devices_either_way() {
        let mut log = SightingLog::new();
        let twice = [nexus(185, 3.5), nexus(185, 3.5)];
        assert_eq!(judge(&twice, t(0), None, &mut log), Some(Verdict::Repeated(0)));
        assert_eq!(judge(&twice, t(60), None, &mut log), Some(Verdict::Repeated(0)));
        let once = [nexus(185, 3.5)];
        assert_eq!(judge(&once, t(120), None, &mut log), Some(Verdict::KnownDevice(0)));
    }

    #[test]
    fn judge_keeps_a_capture_with_a_message_that_may_not_be_hidden() {
        let mut log = SightingLog::new();
        let remote = message("Generic-Remote", json!({"id": 4660, "cmd": 8}));
        let with_remote = [nexus(185, 3.5), nexus(185, 3.5), remote];
        assert_eq!(judge(&with_remote, t(0), None, &mut log), None);
        let unknown = message("Some-Future-Sensor", json!({"id": 7}));
        let with_unknown = [nexus(185, 3.5), nexus(185, 3.5), unknown];
        assert_eq!(judge(&with_unknown, t(60), None, &mut log), None);
        // Their sensor sightings still count for later captures.
        let once = [nexus(185, 3.5)];
        assert_eq!(judge(&once, t(120), None, &mut log), Some(Verdict::KnownDevice(0)));
    }

    #[test]
    fn judge_hides_nothing_without_a_rule() {
        let mut log = SightingLog::new();
        assert_eq!(judge(&[nexus(185, 3.5)], t(0), None, &mut log), None);
        assert_eq!(judge(&[], t(10), None, &mut log), None);
    }

    const WEAK: Option<f32> = Some(3.2);
    const STRONG: Option<f32> = Some(12.0);

    /// An id of 24 bits as Interlogix-Security prints it.
    fn interlogix(id: &str) -> Message {
        message("Interlogix-Security", json!({"id": id, "subtype": "contact"}))
    }

    /// A noise-prone model is a label on noise in a weak capture only; unmeasured is not weak.
    #[test]
    fn a_noise_prone_model_in_a_weak_capture_is_a_label_on_noise() {
        assert!(noise_label(&interlogix("830808"), WEAK));
        assert!(!noise_label(&interlogix("830808"), STRONG));
        assert!(!noise_label(&interlogix("830808"), Some(NOISE_SNR_DB)), "5 dB is not below 5 dB");
        assert!(!noise_label(&interlogix("830808"), None), "a file of pulses: the SNR is unknown");
        assert!(!noise_label(&nexus(185, 3.5), WEAK), "Nexus-TH is no noise-prone model");
    }

    #[test]
    fn noise_prone_models_are_in_kats_table() {
        for model in NOISE_PRONE_MODELS {
            assert!(class_of(model).is_some(), "{model}");
        }
    }

    #[test]
    fn a_label_on_noise_is_no_sighting() {
        let f007th = |id: u64| message("Ambientweather-F007TH", json!({"id": id, "channel": 1}));
        let mut log = SightingLog::new();
        for at in [0, 60] {
            log.sight(&[f007th(212)], t(at), WEAK);
        }
        assert_eq!(log.sight(&[f007th(212)], t(120), STRONG), None, "the weak ones did not count");
        log.sight(&[f007th(212)], t(180), STRONG);
        assert_eq!(log.sight(&[f007th(212)], t(240), STRONG), Some(0), "the strong ones do");
    }

    /// A label on noise beside a repeated sensor keeps it no longer in view; a strong message of
    /// the same model, which may be a device that is there, does.
    #[test]
    fn a_label_on_noise_keeps_no_capture_in_view() {
        let mut log = SightingLog::new();
        let with_label = [nexus(185, 3.5), nexus(185, 3.5), interlogix("830808")];
        assert_eq!(judge(&with_label, t(0), WEAK, &mut log), Some(Verdict::Repeated(0)));
        assert_eq!(judge(&with_label, t(60), STRONG, &mut log), None);
        assert!(may_hide_copy(&[interlogix("830808")], WEAK));
        assert!(!may_hide_copy(&[interlogix("830808")], None));
    }

    /// Labels on noise alone make no sensor; beside a sensor they do not hide it either.
    #[test]
    fn labels_on_noise_alone_are_no_sensor() {
        let f007th = message("Ambientweather-F007TH", json!({"id": 212, "channel": 1}));
        assert!(!only_sensors(std::slice::from_ref(&f007th), WEAK));
        assert!(only_sensors(std::slice::from_ref(&f007th), STRONG));
        assert!(!only_sensors(&[interlogix("830808")], WEAK));
        assert!(only_sensors(&[nexus(185, 3.5), interlogix("830808")], WEAK));
        assert!(!only_sensors(&[nexus(185, 3.5), interlogix("830808")], STRONG));
    }

    fn identity_of(message: &Message) -> Device {
        identity(message).expect("a real id")
    }

    /// A device is confirmed by its second sighting, 20 s to 10 min after the first, earlier or
    /// later, and stays confirmed.
    #[test]
    fn a_device_named_twice_at_a_sensors_pace_is_confirmed() {
        let nexus_185 = identity_of(&nexus(185, 3.5));
        let mut confirmations = Confirmations::default();
        confirmations.sight(&[nexus(185, 3.5)], t(100), None);
        assert!(!confirmations.confirmed(&nexus_185), "named once");
        confirmations.sight(&[nexus(185, 3.6)], t(110), None);
        assert!(!confirmations.confirmed(&nexus_185), "10 s later: the same transmission, split");
        confirmations.sight(&[nexus(185, 3.6)], t(40), None);
        assert!(confirmations.confirmed(&nexus_185), "60 s earlier");
        confirmations.sight(&[nexus(87, 3.5)], t(5000), None);
        assert!(confirmations.confirmed(&nexus_185), "confirmed for good");
    }

    #[test]
    fn sightings_further_apart_than_the_window_confirm_nothing() {
        let mut confirmations = Confirmations::default();
        confirmations.sight(&[nexus(185, 3.5)], t(0), None);
        confirmations.sight(&[nexus(185, 3.5)], t(601), None);
        assert!(!confirmations.confirmed(&identity_of(&nexus(185, 3.5))));
    }

    /// Any device with a real id counts, a remote as well; a label on noise does not, nor does a
    /// message without an id.
    #[test]
    fn labels_on_noise_confirm_no_device() {
        let remote = message("Generic-Remote", json!({"id": 4660}));
        let mut confirmations = Confirmations::default();
        for at in [0, 60] {
            confirmations.sight(&[interlogix("830808"), remote.clone()], t(at), WEAK);
        }
        assert!(!confirmations.confirmed(&identity_of(&interlogix("830808"))));
        assert!(confirmations.confirmed(&identity_of(&remote)));
        for at in [120, 180] {
            confirmations.sight(&[interlogix("830808")], t(at), STRONG);
        }
        assert!(confirmations.confirmed(&identity_of(&interlogix("830808"))), "strong: a device may be there");
    }
}
