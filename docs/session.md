---
layout: default
---

# Sessions and saved-fob matching

**Rust modules:** `src/session.rs` (database, I/O), `src/saved_fobs.rs` (index, match rules),
`src/app/persistence.rs` and `src/app/fob_matching.rs` (app glue)
**Reference:** `REFERENCES/ProtoPirate/helpers/protopirate_saved_match.c` (saved-signal matching)

## Sessions

Captures used to live only in memory: quitting KAT lost every capture that had not been exported
one by one. KAT autosaves every capture and offers to restore them at the next start.

### What is saved

`~/.config/KAT/session.db`, a SQLite database, holds every capture with every field: protocol and
decoded fields, `data_extra`, the raw level/duration pairs, `received_rf`, status, the user metadata
set with **i** (year, make, model, region, command), the source file of imports and rtl_433's
outcome. It also holds `next_capture_id`, so capture ids continue where the last session stopped.

```text
meta      key, value          format = kat-session, kat_version, saved_at, next_capture_id
captures  key                 the row's own number (capture ids can be renumbered)
          id, timestamp, frequency, protocol, serial
                              copies of the capture's fields, for queries
          fields              the capture as JSON, without the raw pairs
          pairs               the raw pairs as JSON, deflate-compressed
```

Each capture is written by `Capture`'s own serde derive, so a field added to `Capture` later is saved
without a second schema. A capture takes about 3 KB (39 live captures of 1,500 pairs on average,
2026-12: 3.3 KB each, against 47 KB in the JSON file of older KATs). The database can be read with
`sqlite3`, for example every capture of one remote:

```sh
sqlite3 ~/.config/KAT/session.db "SELECT id, timestamp, json_extract(fields, '$.button') \
  FROM captures WHERE protocol = 'Kia Denso' AND serial = 430742903 ORDER BY key"
```

(`serial` is the decimal number: KAT shows 430742903 as `19AC9D77`, the fob of the EV6 recording in IMPORTS.)

### When it is saved

- **Autosave:** about ten times a second KAT compares a fingerprint of the capture list with the last
  saved state. When something changed (new capture, import, delete, metadata, PSA key recovery, a
  rolling code transmitted — the capture keeps the code sent, see
  [transmit.md](transmit.md#after-a-transmission) …) it writes, at most once per second, **only the
  captures that are new or changed**, and deletes the rows of captures deleted from the list.
- **On exit:** KAT saves once more on every exit path (`q`, `:q`, an error, a panic that unwinds) and
  waits for the write to finish.
- Writes run on a background thread, so the UI never waits for the disk. A write that fails shows
  "session autosave failed: …" in the status bar and is tried again with the next one; the session in
  memory is unaffected.

Each write is one SQLite transaction (WAL journal, `synchronous = FULL`): a crash or power loss leaves
the database as it was before or after the write, never half of it. The database is created
**owner-only (0600)** because captures hold rolling codes; SQLite gives its `session.db-wal` and
`session.db-shm` files the same permissions.

### Which captures it keeps

- **`session_keep`** (config `[session]`, default 10000, `0` = no limit): the database keeps the
  newest captures; older ones are deleted as new ones are saved, and at the start when the value was
  lowered. When the list itself grows past it, the status bar says so once ("The saved session keeps
  the newest 10000 captures …"), so you can export older captures you want to keep. The list in
  memory is not trimmed.
- **`max_captures`** (config `[general]`, default 100, `0` = all): how many of the newest captures the
  start offers to restore. The others stay in the database: they are not deleted, and a capture of
  them is changed only by `:clear` or `session_keep`.

A capture deleted from the list (`:delete`, `:delete all`) is deleted from the database with the next
autosave. Captures that were not restored are not touched by the list.

### Restoring

If `session.db` holds captures, KAT asks at startup:

```
Restore the newest 100 of 1240 captures from your last session?
saved 2026-11-04 10:31
(y/n)
```

(or "Restore 12 captures from your last session?" when all of them fit). The time is on this
computer's clock, like the times in the captures list; the database and `.fob` files keep UTC.

- **y** restores the captures with their ids. Captures that match a saved `.fob` get their ★ marker
  (see below) without a status message.
- **n** starts an empty list. The saved captures stay in the database and are offered again at the
  next start, with the newest captures of this session.
- Other keys, **Esc** included, leave the prompt open.

Order of the startup prompts: the "no HackRF or RTL-SDR" warning first, then the restore prompt,
then the import prompt for files in the import folder. Restored captures keep their ids and imports
are numbered after them. Import files whose captures are already in the restored session (same
path relative to the import folder) are not offered again; if none are left, the import prompt
is skipped.

### From session.json (KAT up to 1.44)

Older KATs kept the session in `session.json`, one JSON file written whole on every change (about
5 MB per new capture with 100 captures), which is why they kept only the newest `max_captures`. At
the first start with `session.db`, KAT moves the captures of `session.json` into the new database and
renames the file `session.json.migrated` (it is kept; `:clear` deletes it). The status line says
"Moved N saved capture(s) from session.json into session.db". If the database cannot be written, the
captures are offered from `session.json`, this run does not autosave, and the next start tries again.

### Robustness

- **Older and newer captures:** loading ignores unknown fields and takes defaults for missing optional
  fields. A capture that lacks `raw_pairs`, `crc_valid`, `data`, `data_count_bit`, `status`, `id` or
  `timestamp` gets a safe default (ids are renumbered past the highest one). A capture without a
  `frequency` is skipped, because a guessed frequency would transmit on the wrong band.
- **A capture that cannot be read** is skipped and counted ("Restored 12 captures …; 1 unreadable
  skipped"), and stays in the database. When not one capture can be read, KAT does not ask; the
  status bar says "The saved session holds N capture(s) this KAT cannot read …; they stay in
  session.db".
- **A database of a newer KAT** (a newer schema) is left as it is: KAT neither reads nor writes it in
  that run and says so ("session.db was written by a newer KAT (format vN): it is left as it is, and
  this run does not autosave").
- **A file that is not a KAT session database** (damaged, or another program's) does not stop KAT:
  the status bar shows "Saved session unreadable (…); kept as session.db.bak" and the next autosave
  starts a new database. An unreadable `session.json` of an older KAT is kept as `session.json.bak`.
- **Two KATs at once** (a TUI and a `kat --iq`) write to the same database without overwriting each
  other: each changes only the rows of its own list. Their captures may carry the same ids; a later
  restore renumbers them.

### `:clear`

`:clear` asks "Delete all N captures and the saved session file? (y/n)". **y** empties the list and
deletes `session.db` (with its `-wal` and `-shm` files and a `session.db.bak`) and the `session.json`
files of older KATs (`session.json`, `.bak`, `.migrated`, temp files). Exported `.fob` / `.sub` files
are not touched. `:delete all` only empties the list; the captures' rows follow with the next
autosave, and the captures that were not restored stay.

### Configuration

```ini
[general]
; How many captures the start offers to restore from the saved session (the newest; 0 = all).
max_captures = 100

[session]
; Autosave every capture (raw pairs and metadata included) to session.db in this
; directory and offer to restore the newest max_captures of them at the next start. The
; file holds rolling codes: it is written with owner-only permissions (0600). :clear
; deletes it.
session_autosave = true

; How many captures session.db keeps: the newest ones (0 = no limit). Older ones are
; deleted as new ones are saved. A capture takes about 3 KB (10000: about 35 MB).
session_keep = 10000
```

`session_autosave` defaults to `true` (also when the key is missing, as in a `config.ini` written by
KAT 1.4; the key is accepted in `[general]` too). With `false`, KAT neither writes nor offers a
session. It leaves an existing `session.db` alone, and `:clear` still deletes it.

## Saved-fob matching

When a decoded capture is one of the fobs you already saved as a `.fob` file, KAT says so. This mirrors
ProtoPirate's "Check Saved" (`protopirate_saved_match_signal`).

### Rules (ProtoPirate)

A capture matches a saved file when:

1. **Same protocol.** KAT compares canonical names as `ProtocolRegistry::get()` resolves them, so
   retired names and display variants match: `PSA2` = `PSA`, `Kia V3` / `Kia V4` = `Kia V3/V4`,
   `Land Rover V0` = `Honda V2`, `Porsche Touareg` = `Porsche Cayenne`, `Suzuki` = `Kia V0`,
   `Star Line [SL_A2-A4]` = `Star Line`, and the generic fallback's `Keeloq (X)` = `KeeLoq (X)`.
2. **Same identity.** If the capture has a serial, the saved file must have the same serial. Without a
   serial, the key (data hex, the `.fob` `key` field) must be equal.
3. **Counter within ±50** (`CNT_MATCH_MARGIN`), checked only when both sides have a counter.

Captures with no protocol (unknown signals) never match.

KAT differences:

- KAT stores 16-bit counters, so the difference is taken modulo 2^16 (`0xFFFE` → `0x0003` is `+5`).
  ProtoPirate keeps the full counter, so a counter that wraps in its low 16 bits must not break the match.
- ProtoPirate stops at the first match in directory order. KAT picks the match with the smallest
  counter difference (then path order), so the nearest saved press is named; a saved file without a
  counter ranks after every counter match.

### Which files

All `.fob` files (v1 and v2 layout) under the **export** and **import** directories, including
subfolders. `.sub` files hold no decoded fields and are not indexed. The index is built on a background
thread at startup and again after every `.fob` export, so a fob you just exported matches from then on.
Unreadable files and unknown-protocol exports are skipped.

### What you see

- **Capture list:** a ★ after the ID (`03★`).
- **Detail panel:**

  ```
  Saved:     ★ 2019_Hyundai_Elantra_NA_Lock_1A2B3C4D  (cnt +3)
             2019 Hyundai Elantra (NA), Lock — spare key
  ```

  It shows the saved file name, the counter difference (received − saved: `cnt +3` means the fob has
  been pressed three times since the saved capture), and the year/make/model/region/command and notes stored
  in the file.
- **Status bar** for a live capture: "Signal #12 matches saved fob 2019_Hyundai_Elantra_NA_Lock_1A2B3C4D
  (cnt +3)". Restored and imported captures are annotated silently.

A capture is matched again when its decoded fields change (e.g. a PSA "Recover key" adds the serial)
and when the index is rebuilt.
