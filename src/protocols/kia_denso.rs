//! Kia Denso: the smart keys DENSO Korea builds for Kia (EV6, K5, newer Forte and Niro by the parts
//! catalogues), 2019 on: a 112-bit Manchester frame sent five times back to back — **decode and
//! display only**.
//!
//! **KAT's own decoder**, worked out from two recordings sent in by the user on 2026-11-16
//! (`IMPORTS/kia-hyundai/more/2022_2026_kia_ev6_433_92mhz_fm476.sub` and
//! `Random_late_model_KIA_remote_433.92mhz_FM476.sub`, ten presses each). No reference reads the
//! signal; the name is KAT's. The key of the user's Kia e-Niro (SG2), received live on a HackRF's FM
//! path on 2026-12-09 (22 frames of its four buttons, not in IMPORTS: they are the car's codes),
//! showed which bits are the button and that the lead's last bit belongs to the fob.
//!
//! **Air format**: 2-FSK, Manchester, 174.8 µs per half bit (2860 bit/s) on all three fobs. The
//! frame is 112 bits (39.2 ms) and a press sends it again and again without a gap: the FCC filings
//! of `CQOFD00790`, `CQOFD01340` and `CQOFN01050` say "automatically off within 0.196 seconds", five
//! frames; the two tones are 60 kHz apart (the e-Niro's: ±29 kHz measured). Held, the e-Niro's
//! key holds the tone after the five frames and sends a new frame about every 2 s.
//!
//! **FCC filings**: the EV6's remote is `CQOFN01050` (DENSO Korea "Smart Key FOB", four buttons:
//! lock, unlock, panic, remote start). `CQOFD00790` has five (trunk as well) and `CQOFD01340`
//! seven (forward and backward as well); parts catalogues list all three for the EV6.
//!
//! **Frame (112 bits)**:
//!
//! | Bits | Field | Notes |
//! |---|---|---|
//! | 0..18 | Lead | 9 ones and `0010011010` (`0x7FC9A`), the same on all three fobs |
//! | 19..47 | Fob | 29 bits, constant per fob (`19AC9D77`, `17B74E67`; bit 19 is 0 on the e-Niro's) |
//! | 48 | 1 | in every frame seen |
//! | 49..56 | Button | `1F` Lock, `0F` Unlock, `07` Trunk, `13` Remote start (on the e-Niro it starts remote parking), and for parking `01` Forward, `1E` Backward, `0E` Release (the user named the e-Niro's codes, 2026-12-12); `1F` in every press of the other two |
//! | 57 | 0 | in every frame seen |
//! | 58..110 | Code | changes with every press |
//! | 111 | 0 | in every frame seen |
//!
//! **Gate** (no checksum is known): the 19-bit lead, 112 bits without one Manchester violation,
//! and the same 112 bits again right behind them. A press of which only one whole copy was caught
//! is not read. Either polarity of the two tones is read.
//!
//! **Fields**: `serial` = the 29 fob bits, `button` = bits 49..56 (named by [buttons]),
//! `data` = frame bits 48..111, `extra` = frame bits 0..47, `data_count_bit` = 112, no counter.

use super::burst::{self, BurstReader};
use super::info::prelude::*;
use super::{DecodedSignal, ProtocolDecoder, ProtocolTiming};
use crate::radio::demodulator::LevelDuration;

pub(super) const INFO: ProtocolInfo = ProtocolInfo {
    name: NAME,
    decoder: NAME,
    aliases: &[],
    name_prefix: None,
    encoding: Coding::Manchester,
    rf: Rf::FM,
    encryption: "Rolling code (cipher unknown)",
    make: "Kia/Hyundai",
    category: Category::Vehicle,
    buttons: Some(buttons),
    presets: &[&FM476],
};

/// Button labels, as the user named the e-Niro (SG2) key's codes. A code no key seen sends (the FCC
/// filings list panic on other Denso fobs) is shown as a number ("Btn 0xB").
fn buttons(_name: &str, code: u8) -> Option<&'static str> {
    match code {
        0x1F => Some("Lock"),
        0x0F => Some("Unlock"),
        0x07 => Some("Trunk"),
        // The button with a circular arrow and "HOLD" under it, the remote start of the filings. On
        // the e-Niro it readies the car for remote parking: the car then drives itself in or out
        // of a space while Forward or Backward is held, and letting go sends Release.
        0x13 => Some("Remote start"),
        0x01 => Some("Forward"),
        0x1E => Some("Backward"),
        0x0E => Some("Release"),
        _ => Some(super::gate_buttons::hex_label(code)),
    }
}

const NAME: &str = "Kia Denso";
const TE: u32 = 175;
const TOL: u32 = 55;
const LEAD: u64 = 0x7_FC9A;
const LEAD_BITS: usize = 19;
const FRAME_BITS: usize = 112;
/// The button: frame bits 49..56.
const BUTTON: std::ops::Range<usize> = 49..57;

/// Kia Denso decoder: reads a burst when it is over.
pub struct KiaDensoDecoder {
    reader: BurstReader,
}

impl KiaDensoDecoder {
    pub fn new() -> Self {
        Self { reader: BurstReader::new(TE, TOL, 4096) }
    }
}

impl Default for KiaDensoDecoder {
    fn default() -> Self {
        Self::new()
    }
}

fn signal(frame: &[bool]) -> DecodedSignal {
    DecodedSignal {
        serial: Some(burst::number(&frame[LEAD_BITS..48]) as u32),
        button: Some(burst::number(&frame[BUTTON]) as u8),
        counter: None,
        crc_valid: false,
        data: burst::number(&frame[48..]),
        data_count_bit: FRAME_BITS,
        encoder_capable: false,
        extra: Some(burst::number(&frame[..48])),
        protocol_display_name: None,
    }
}

/// The frame a finished burst repeats, if it repeats one.
fn read(halves: &[bool]) -> Option<DecodedSignal> {
    let lead = burst::pattern(LEAD, LEAD_BITS);
    for phase in 0..2 {
        for inverted in [false, true] {
            let bits = burst::bits(halves, phase, inverted);
            let Some(last) = bits.len().checked_sub(2 * FRAME_BITS) else { continue };
            for at in 0..=last {
                if !burst::matches(&bits, at, &lead) || !burst::matches(&bits, at + FRAME_BITS, &lead) {
                    continue;
                }
                let (Some(a), Some(b)) = (burst::take(&bits, at, FRAME_BITS), burst::take(&bits, at + FRAME_BITS, FRAME_BITS))
                else {
                    continue;
                };
                if a == b {
                    return Some(signal(&a));
                }
            }
        }
    }
    None
}

impl ProtocolDecoder for KiaDensoDecoder {
    fn name(&self) -> &'static str {
        NAME
    }

    fn timing(&self) -> ProtocolTiming {
        ProtocolTiming { te_short: TE, te_long: 2 * TE, te_delta: TOL, min_count_bit: FRAME_BITS }
    }

    fn supported_frequencies(&self) -> &[u32] {
        super::ANY_FREQUENCY
    }

    fn reset(&mut self) {
        self.reader.reset();
    }

    fn feed(&mut self, level: bool, duration: u32) -> Option<DecodedSignal> {
        let halves = self.reader.feed(level, duration)?;
        read(&halves)
    }

    fn flush(&mut self) -> Option<DecodedSignal> {
        let halves = self.reader.flush()?;
        read(&halves)
    }

    fn supports_encoding(&self) -> bool {
        false
    }

    fn encode(&self, _decoded: &DecodedSignal, _button: u8) -> Option<Vec<LevelDuration>> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::super::f_common::test_support::*;
    use super::*;

    /// The EV6's lead, fob bits and fixed bits with a made-up code.
    fn frame() -> Vec<bool> {
        let mut b = burst::pattern(0xFF_9359_AC9D_778F, 56);
        b.extend(burst::pattern(0x9A_5C3E_0172_B4D6 & !1, 56));
        b
    }

    #[test]
    fn decodes_two_copies_at_either_polarity() {
        let two: Vec<bool> = [frame(), frame()].concat();
        let wire = burst::wire(&two, TE, 100_000);
        let got = feed_all(&mut KiaDensoDecoder::new(), &wire);
        assert_eq!(got.len(), 1, "{got:?}");
        let d = &got[0];
        assert_eq!((d.serial, d.button, d.counter), (Some(0x19AC_9D77), Some(0x1F), None));
        assert_eq!((d.extra, d.data, d.data_count_bit), (Some(0xFF93_59AC_9D77), 0x8F9A_5C3E_0172_B4D6, 112));
        let flipped: Vec<LevelDuration> = wire.iter().map(|p| LevelDuration::new(!p.level, p.duration_us)).collect();
        assert_eq!(feed_all(&mut KiaDensoDecoder::new(), &flipped).len(), 1);
        // five copies are still one decode per burst
        let five: Vec<bool> = std::iter::repeat_with(frame).take(5).flatten().collect();
        assert_eq!(feed_all(&mut KiaDensoDecoder::new(), &burst::wire(&five, TE, 100_000)).len(), 1);
    }

    #[test]
    fn the_gate() {
        let dec = |bits: &[bool]| feed_all(&mut KiaDensoDecoder::new(), &burst::wire(bits, TE, 100_000)).len();
        assert_eq!(dec(&frame()), 0, "one copy is not enough");
        let mut other = frame();
        other[100] = !other[100];
        assert_eq!(dec(&[frame(), other].concat()), 0, "the copies differ");
        let mut lead = frame();
        lead[12] = !lead[12];
        assert_eq!(dec(&[lead.clone(), lead].concat()), 0, "another lead");
        // Bit 19 is the fob's, not the lead's: the e-Niro's key has a 0 there.
        let mut fob = frame();
        fob[19] = false;
        assert_eq!(dec(&[fob.clone(), fob].concat()), 1, "the fob's first bit");
        assert!(KiaDensoDecoder::new().encode(&DecodedSignal::new(0, 112), 1).is_none());
    }

    /// A made-up fob whose first bit is 0, as on the e-Niro's key, at each of the e-Niro's button
    /// codes; not the car's fob or codes.
    #[test]
    fn reads_the_fob_bit_and_the_button() {
        for button in [0x1F, 0x0F, 0x13, 0x07, 0x01, 0x1E, 0x0E] {
            let head = 0xFF93_4000_0000_0000 | 0x0C3_5A71 << 16 | 1 << 15 | u64::from(button) << 7;
            let mut frame = burst::pattern(head, 64);
            frame.extend(burst::pattern(0xD2E8_17A9_C46A & !1, 48));
            let got = feed_all(&mut KiaDensoDecoder::new(), &burst::wire(&[frame.clone(), frame].concat(), TE, 100_000));
            assert_eq!(got.len(), 1, "{button:#X}: {got:?}");
            assert_eq!((got[0].serial, got[0].button), (Some(0x0C3_5A71), Some(button)), "{button:#X}");
        }
        let named = [0x1F, 0x0F, 0x07, 0x13, 0x01, 0x1E, 0x0E, 0x0B].map(|code| crate::protocols::native_button_name(NAME, code));
        let want = ["Lock", "Unlock", "Trunk", "Remote start", "Forward", "Backward", "Release", "Btn 0xB"];
        assert_eq!(named, want.map(Some));
    }

    #[test]
    fn imports_recordings() {
        let dir = std::path::Path::new("IMPORTS/kia-hyundai/more");
        if !dir.is_dir() {
            eprintln!("Skip: IMPORTS not found (run from crate root)");
            return;
        }
        for (file, serial, frames) in
            [("2022_2026_kia_ev6_433_92mhz_fm476.sub", 0x19AC_9D77, 10), ("random_late_model_kia_remote_433_92mhz_fm476.sub", 0x17B7_4E67, 10)]
        {
            let (_, wire) = sub_pulses(&dir.join(file));
            let got = feed_resetting(&mut KiaDensoDecoder::new(), &wire);
            let mut codes: Vec<u64> = got.iter().map(|d| d.data).collect();
            codes.dedup();
            eprintln!("DENSO {file}: {} frames, {} distinct", got.len(), codes.len());
            assert!(got.iter().all(|d| d.serial == Some(serial) && d.button == Some(0x1F) && d.data >> 54 == 0b10_0011_1110 && d.data & 1 == 0), "{file}");
            assert_eq!((got.len(), codes.len()), (frames, frames), "{file}");
        }
    }
}
