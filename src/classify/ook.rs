//! A capture's level/duration pairs as rtl_433 pulse data: the text `rtl_433 -r <file>.ook` reads
//! (input format `PULSE_OOK`, `pulse_data_load` in rtl_433's src/pulse_data.c, version 25.12):
//!
//! ```text
//! ;pulse data
//! ;version 1
//! ;timescale 1us
//! ;freq1 433920000
//! <pulse µs> <gap µs>
//! ...
//! ;end
//! ```
//!
//! Each such block is one package: rtl_433 hands it to its OOK decoders on its own, the way its
//! live detector hands over what it cut from the air. So the pairs are cut into packages by that
//! detector's rules (src/pulse_detect.c, include/pulse_data.h), and a decoder sees the packages it
//! was written for:
//!
//! - a gap longer than both 10 × the package's longest pulse so far and 10 ms, or longer than
//!   100 ms, ends the package and is written at that limit. The live detector keeps a gap of one
//!   sample over the limit and writes the closing gap one sample longer; at 1 µs per sample that
//!   difference is left out.
//! - after 1200 pulses the package ends with its real gap (rtl_433 reads no more into one).
//!
//! Before that the pairs are normalised: zero-length pairs are dropped, neighbours of the same
//! level merged, and leading lows dropped (pulse data starts with a pulse; KAT's bursts start with
//! the idle period). The end of the pairs counts as silence: the last pulse ends its package with
//! the limit as its gap, whatever gap (if any) the capture recorded after it. Pulses keep their
//! length, however long: rtl_433 25.12 caps none (`PD_MAX_PULSE_MS` is defined but unused).
//!
//! Left out on purpose: the live detector's glitch rule (`PD_MIN_PULSE_SAMPLES`: a pulse under 10
//! samples ends the package, a gap under 10 samples joins the pulses around it). KAT's demodulator
//! debounces at 30 µs, so only an imported file can hold such glitches.
//!
//! rtl_433 turns the µs into samples at its sample rate; at `-s 1000k` a sample is one µs, so
//! nothing is rounded. It reads them as C `int`s, which a pulse over 35 minutes (2^31 µs) would
//! overflow; no capture comes near that. Pulse data reaches only the OOK decoders:
//! `pulse_data_load` never marks a package as FSK, so an FSK capture is read as on/off keying of
//! its two tones.

use crate::capture::StoredLevelDuration;

/// rtl_433's `PD_MAX_PULSES`: pulses per package (also the most `pulse_data_load` reads into one).
const MAX_PULSES: usize = 1200;
/// rtl_433's `PD_MIN_GAP_MS`: a gap must exceed this to end a package on the ratio rule.
const MIN_GAP_US: u64 = 10_000;
/// rtl_433's `PD_MAX_GAP_MS`: a gap longer than this always ends a package.
const MAX_GAP_US: u64 = 100_000;
/// rtl_433's `PD_MAX_GAP_RATIO`: a gap longer than this many times the package's longest pulse
/// (and longer than [`MIN_GAP_US`]) ends the package.
const GAP_RATIO: u64 = 10;

/// One pulse and the gap after it, in µs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PulseGap {
    pulse_us: u64,
    gap_us: u64,
}

/// The pairs as rtl_433 pulse data, one block per package (see the module doc). `freq_hz` goes
/// into each block's `;freq1` line, which rtl_433 only reports back. No pulse gives empty text.
pub fn to_ook(pairs: &[StoredLevelDuration], freq_hz: u32) -> String {
    let mut text = String::new();
    for package in packages(pairs) {
        text.push_str(";pulse data\n;version 1\n;timescale 1us\n");
        text.push_str(&format!(";freq1 {freq_hz}\n"));
        for pg in package {
            text.push_str(&format!("{} {}\n", pg.pulse_us, pg.gap_us));
        }
        text.push_str(";end\n");
    }
    text
}

/// The pairs with their levels swapped, as rtl_433 pulse data ([to_ook]): its gaps become the
/// pulses. A weak OOK signal can reach KAT's AM path with pulse and gap swapped; in a night of live
/// data at 433.92 MHz, rtl_433 decoded 75 of the 200 Acurite-606TX captures only so. Only the part
/// from the first pulse to the last is swapped, since the idle around it would become pulses; the
/// first pulse then is the gap before the first new one, which pulse data does not keep. No gap
/// between two pulses gives empty text.
pub fn to_ook_inverted(pairs: &[StoredLevelDuration], freq_hz: u32) -> String {
    let pulse = |p: &StoredLevelDuration| p.level && p.duration_us > 0;
    let (Some(first), Some(last)) = (pairs.iter().position(pulse), pairs.iter().rposition(pulse)) else {
        return String::new();
    };
    let swapped: Vec<StoredLevelDuration> =
        pairs[first..=last].iter().map(|p| StoredLevelDuration { level: !p.level, duration_us: p.duration_us }).collect();
    to_ook(&swapped, freq_hz)
}

/// The pairs cut into packages by rtl_433's live-detector rules.
fn packages(pairs: &[StoredLevelDuration]) -> Vec<Vec<PulseGap>> {
    let mut packages = Vec::new();
    let mut current: Vec<PulseGap> = Vec::new();
    let mut longest_us = 0;
    let mut runs = runs(pairs).into_iter().peekable();
    // `runs` alternates levels and starts with a pulse, so it is read as pulse, gap, pulse, ...
    while let Some((_, pulse_us)) = runs.next() {
        longest_us = longest_us.max(pulse_us);
        let limit_us = (GAP_RATIO * longest_us).clamp(MIN_GAP_US, MAX_GAP_US);
        let gap = runs.next().map(|(_, us)| us);
        let last = runs.peek().is_none();
        let (gap_us, ends) = match gap {
            Some(us) if us <= limit_us && !last => (us, false),
            _ => (limit_us, true),
        };
        current.push(PulseGap { pulse_us, gap_us });
        if ends || current.len() >= MAX_PULSES {
            packages.push(std::mem::take(&mut current));
            longest_us = 0;
        }
    }
    if !current.is_empty() {
        packages.push(current);
    }
    packages
}

/// Runs of one level (true = pulse), in µs: zero-length pairs dropped, neighbours of the same
/// level merged, leading lows dropped.
fn runs(pairs: &[StoredLevelDuration]) -> Vec<(bool, u64)> {
    let mut runs: Vec<(bool, u64)> = Vec::with_capacity(pairs.len());
    for p in pairs.iter().filter(|p| p.duration_us > 0) {
        let us = u64::from(p.duration_us);
        match runs.last_mut() {
            Some((level, total)) if *level == p.level => *total += us,
            None if !p.level => {}
            _ => runs.push((p.level, us)),
        }
    }
    runs
}

#[cfg(test)]
mod tests {
    use super::*;

    const FREQ_HZ: u32 = 433_920_000;
    const HEADER: &str = ";pulse data\n;version 1\n;timescale 1us\n;freq1 433920000\n";

    /// Pairs from signed µs durations, HIGH positive (a Flipper RAW_Data line).
    fn pairs(signed_us: &[i64]) -> Vec<StoredLevelDuration> {
        signed_us
            .iter()
            .map(|&v| StoredLevelDuration { level: v > 0, duration_us: v.unsigned_abs() as u32 })
            .collect()
    }

    fn block(lines: &str) -> String {
        format!("{HEADER}{lines};end\n")
    }

    #[test]
    fn writes_one_package_with_its_header_and_pulse_gap_lines() {
        let p = pairs(&[-10_000, 500, -1000, 1000, -500, 500, -20_000]);
        assert_eq!(to_ook(&p, FREQ_HZ), block("500 1000\n1000 500\n500 10000\n"));
    }

    #[test]
    fn merges_neighbours_of_one_level() {
        let p = pairs(&[300, 200, -400, -600, 500]);
        assert_eq!(to_ook(&p, FREQ_HZ), block("500 1000\n500 10000\n"));
    }

    #[test]
    fn drops_zero_length_pairs() {
        // A zero-length low between two pulses, and a zero-length pulse between two lows: both
        // vanish, and the pulses (lows) around them become one.
        let zero_low = StoredLevelDuration { level: false, duration_us: 0 };
        let zero_high = StoredLevelDuration { level: true, duration_us: 0 };
        let mut p = pairs(&[300, 200, -400, -600, 500]);
        p.insert(1, zero_low);
        p.insert(4, zero_high);
        assert_eq!(to_ook(&p, FREQ_HZ), block("500 1000\n500 10000\n"));
    }

    #[test]
    fn pulses_keep_their_length() {
        assert_eq!(to_ook(&pairs(&[250_000]), FREQ_HZ), block("250000 100000\n"));
    }

    #[test]
    fn the_last_pulse_ends_its_package_at_the_limit() {
        let expected = block("3000 2000\n3000 30000\n");
        assert_eq!(to_ook(&pairs(&[3000, -2000, 3000]), FREQ_HZ), expected);
        assert_eq!(to_ook(&pairs(&[3000, -2000, 3000, -500]), FREQ_HZ), expected);
        assert_eq!(to_ook(&pairs(&[3000, -2000, 3000, -90_000]), FREQ_HZ), expected);
    }

    #[test]
    fn splits_at_a_gap_longer_than_ten_times_the_longest_pulse_and_10_ms() {
        let p = pairs(&[500, -4000, 500, -15_000, 500, -4000, 500]);
        let one = block("500 4000\n500 10000\n");
        assert_eq!(to_ook(&p, FREQ_HZ), format!("{one}{one}"));
    }

    #[test]
    fn a_gap_equal_to_the_limit_stays_in_the_package() {
        let p = pairs(&[500, -10_000, 500]);
        assert_eq!(to_ook(&p, FREQ_HZ), block("500 10000\n500 10000\n"));
    }

    #[test]
    fn long_pulses_raise_the_split_limit() {
        let p = pairs(&[2000, -15_000, 2000]);
        assert_eq!(to_ook(&p, FREQ_HZ), block("2000 15000\n2000 20000\n"));
    }

    #[test]
    fn the_limit_follows_the_longest_pulse_so_far_not_the_last() {
        // After the 3 ms pulse the limit stays at 30 ms, so the 25 ms gap after a 500 µs pulse
        // does not end the package.
        let p = pairs(&[3000, -2000, 500, -25_000, 500]);
        assert_eq!(to_ook(&p, FREQ_HZ), block("3000 2000\n500 25000\n500 30000\n"));
    }

    #[test]
    fn the_split_limit_stops_at_100_ms() {
        let p = pairs(&[20_000, -150_000, 20_000]);
        let one = block("20000 100000\n");
        assert_eq!(to_ook(&p, FREQ_HZ), format!("{one}{one}"));
    }

    #[test]
    fn a_new_package_starts_with_a_fresh_longest_pulse() {
        // The 3 ms pulse raises the first package's limit to 30 ms; the second package's limit
        // is back at 10 ms, so its 15 ms gap ends it.
        let p = pairs(&[3000, -40_000, 500, -15_000, 500]);
        let text = to_ook(&p, FREQ_HZ);
        let expected = [block("3000 30000\n"), block("500 10000\n"), block("500 10000\n")].concat();
        assert_eq!(text, expected);
    }

    #[test]
    fn splits_after_1200_pulses() {
        let packages = packages(&pairs(&[100, -100].repeat(1201)));
        let sizes: Vec<usize> = packages.iter().map(Vec::len).collect();
        assert_eq!(sizes, [1200, 1]);
        assert_eq!(packages[0][1199], PulseGap { pulse_us: 100, gap_us: 100 });
        assert_eq!(packages[1][0], PulseGap { pulse_us: 100, gap_us: 10_000 });
    }

    #[test]
    fn the_longest_pulse_also_starts_fresh_after_1200_pulses() {
        // The first package (a 3 ms pulse, then 1199 short ones) ends on the pulse count; the
        // next one's limit is back at 10 ms, so its 15 ms gap ends it.
        let mut signed = vec![3000, -100];
        signed.extend([100, -100].repeat(1199));
        signed.extend([100, -15_000, 100]);
        let packages = packages(&pairs(&signed));
        let sizes: Vec<usize> = packages.iter().map(Vec::len).collect();
        assert_eq!(sizes, [1200, 1, 1]);
        assert_eq!(packages[1][0], PulseGap { pulse_us: 100, gap_us: 10_000 });
    }

    #[test]
    fn no_pulse_gives_empty_text() {
        assert_eq!(to_ook(&[], FREQ_HZ), "");
        assert_eq!(to_ook(&pairs(&[-5000, -3000]), FREQ_HZ), "");
    }

    /// The gaps between the first and the last pulse become the pulses; the idle around them is
    /// left out, and the last new pulse ends its package at the limit.
    #[test]
    fn inverted_pulse_data_swaps_the_levels_between_the_first_and_the_last_pulse() {
        let p = pairs(&[-10_000, 500, -2000, 500, -4000, 500, -20_000]);
        assert_eq!(to_ook_inverted(&p, FREQ_HZ), block("2000 500\n4000 40000\n"));
    }

    #[test]
    fn no_gap_between_two_pulses_gives_empty_inverted_text() {
        assert_eq!(to_ook_inverted(&[], FREQ_HZ), "");
        assert_eq!(to_ook_inverted(&pairs(&[-5000, -3000]), FREQ_HZ), "");
        assert_eq!(to_ook_inverted(&pairs(&[-5000, 700, -3000]), FREQ_HZ), "", "one pulse");
    }
}
