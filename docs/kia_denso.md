---
layout: default
---

# Kia Denso Protocol

**Rust module:** `kat-core/src/protocols/kia_denso.rs` (KAT's own decoder, decode only)
**Reference:** none reads this signal. The name is KAT's: the smart keys DENSO Korea builds for Kia.

## Overview

Newer Kia smart keys (an EV6, a Kia e-Niro (SG2) and one more late-model Kia in the recordings) that send a
**112-bit Manchester frame five times back to back**. A 29-bit fob ID and the button are in the clear; the rest
changes with every press. No checksum is known and the cipher is not known: **decode and display only**.

The decoder was worked out from two recordings in `IMPORTS/kia-hyundai/more/` (2026-11, 433.92 MHz, Flipper preset FM476,
ten presses each). The key of a Kia e-Niro (SG2), received live on a HackRF's FM path (2026-12-09, 22 frames of
its four buttons), showed which bits are the button and that the lead's last bit belongs to the fob. Its recording
is not in IMPORTS: its frames are the car's codes.

## Timing / modulation

| Parameter | Value | Notes |
|-----------|-------|-------|
| Half bit | 174.8 µs | 2860 bit/s on all three fobs (± 55 µs in the decoder) |
| Line code | Manchester | either polarity of the two tones is read |
| Frame | 112 bits, 39.2 ms | |
| Repeats | five, without a gap | 196 ms a press |
| Button held | the tone is held, a new frame about every 2 s | seen on the e-Niro's key |

2-FSK, 433.92 MHz; the tones of the e-Niro's key ±29 kHz from the centre.

## FCC filings

| FCC ID | Remote | What the filing shows |
|--------|--------|-----------------------|
| `CQOFN01050` | the EV6's, four buttons (lock, unlock, panic, remote start); DENSO Korea "Smart Key FOB", 2021 | one block of 0.19 s ("automatically off within 0.196 seconds": five frames of 39.2 ms); the two tones 60.4 kHz apart; RF clock 27.6 MHz |
| `CQOFD00790` | five buttons (trunk as well), 2019 | one block of 0.20 s; the two tones 60.8 kHz apart |
| `CQOFD01340` | seven buttons (forward and backward as well), 2021 | one block of 0.19 s; the two tones 60.8 kHz apart; RF clock 27.6 MHz |

Parts catalogues list all three for the EV6. Which of them the second recording's remote is, is not known. The
e-Niro (SG2) is a European car; no FCC filing has been matched to its key.

## Frame (112 bits)

| Bits | Field | Notes |
|------|-------|-------|
| 0..18 | Lead | 9 ones and `0010011010` (`0x7FC9A`), the same on all three fobs |
| 19..47 | Fob | 29 bits, constant per fob (`19AC9D77`, `17B74E67`); bit 19 is 0 on the e-Niro's key, so it is the fob's, not the lead's |
| 48 | `1` | in every frame seen |
| 49..56 | Button | `1F` Lock, `0F` Unlock, `07` Trunk, `13` Remote start, and for parking `01` Forward, `1E` Backward, `0E` Release on the e-Niro's key; `1F` in every press of the other two recordings |
| 57 | `0` | in every frame seen |
| 58..110 | Code | changes with every press |
| 111 | `0` | in every frame seen |

The owner of the e-Niro key named its codes: `1F` Lock, `0F` Unlock, `07` Trunk, `13` Remote start; while parking,
`01` Forward and `1E` Backward as long as the button is held, and `0E` Release when it is let go. `13` is the button
with a circular arrow and "HOLD" under it, the remote start of the filings; on the e-Niro it readies the car for
remote parking. KAT shows these names for every Denso key; a code no key seen sends (the filings list panic on other
fobs) is shown as a number (`Btn 0xB`). Only bits 52..56 differ between the seven codes, bits 49..51 are 0 in
all of them; the byte is the button field as far as the frames show.

## Decoder

The decoder collects the half bits of a burst (`kat-core/src/protocols/burst.rs`) and reads it when it is over. A frame
needs the 19-bit lead, 112 bits without one Manchester violation, and **the same 112 bits again right behind
them**. A press of which only one whole copy was caught is not read. Both phases and both polarities are tried;
a burst gives one frame however many copies it holds.

## Field mapping

`serial` = the 29 fob bits, `button` = bits 49..56, `data` = frame bits 48..111, `extra` = frame bits 0..47,
`data_count_bit` = 112, `counter` None, `crc_valid` false (shown as "-"), `encoder_capable` false. No key file.

## Validation

- `2022_2026_kia_ev6_433_92mhz_fm476.sub`: 10 frames (one per press), fob `19AC9D77`, button `1F`, ten different
  codes.
- `random_late_model_kia_remote_433_92mhz_fm476.sub`: 10 frames, fob `17B74E67`, button `1F`, ten different codes.
- The e-Niro's key (not in IMPORTS): the pulses of its 19 captures with whole frames, saved as RAW `.sub` files,
  decode once each, with the fob and one of the four buttons; the two other FM captures of that session (a cut
  piece of a burst, another transmitter) do not.
- No other file in IMPORTS changes.
- Unit tests: two and five copies at either polarity, the gate (one copy, copies that differ, another lead, a fob
  whose first bit is 0), the four button codes on a made-up fob, the two recordings.
