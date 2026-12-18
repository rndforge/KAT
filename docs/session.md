---
layout: default
---

# Sessions and saved-fob matching

**Rust modules:** `src/session/` (`json.rs` session.json, `db.rs` session.db, `mod.rs` the rest),
`src/saved_fobs.rs` (index, match rules),
`src/app/persistence.rs` and `src/app/fob_matching.rs` (app glue)
**Reference:** `REFERENCES/ProtoPirate/helpers/protopirate_saved_match.c` (saved-signal matching)

## Sessions

Captures used to live only in memory: quitting KAT lost every capture that had not been exported
one by one. KAT autosaves every capture and offers to restore them at the next start, in one of two
stores (config `[session] session_db`):

| | `session.json` (default) | `session.db` (`session_db = true`) |
|---|---|---|
| What | one JSON file | a SQLite database, one row per capture |
| An autosave writes | the whole file | only the captures that are new or changed |
| Keeps | the newest `max_captures` (default 100) | the newest `session_keep` (default 10000) |
| The start | asks whether to restore them all | restores the newest `max_captures` without asking |
| A capture of 1,500 pairs takes | about 47 KB | about 3 KB |
| **n** at the restore prompt | moves the file to `session.json.bak` | leaves the captures in the database |

Whether the start asks is up to `[session] session_restore` (see [Restoring](#restoring)).

session.json is rewritten whole on every change: with 100 captures of 1,500 pairs that is about 5 MB
per new capture. For long sessions, or to keep more than a few hundred captures, use session.db.

### What is saved

Both stores hold every capture with every field: protocol and decoded fields, `data_extra`, the raw
level/duration pairs, `received_rf`, status, the user metadata set with **i** (year, make, model,
region, command), the source file of imports and rtl_433's outcome. They also hold
`next_capture_id`, so capture ids continue where the last session stopped. Each capture is written
by `Capture`'s own serde derive, so a field added to `Capture` later is saved without a second
schema.

**`~/.config/KAT/session.json`:**

```json
{
  "format": "kat-session",
  "version": 1,
  "kat_version": "1.5.0",
  "saved_at": "2026-11-04T10:31:07.123456789Z",
  "next_capture_id": 42,
  "captures": [ { "id": 1, "timestamp": "…", "frequency": 433920000, "protocol": "Ford V0", "…": "…",
                  "raw_pairs": [ { "level": true, "duration_us": 250 }, … ] } ]
}
```

The file is compact JSON: a 375-pair capture is about 11 KB, and a worst-case session (100 captures ×
4096 pairs, 14 MB) loads in about 80 ms and writes in about 60 ms (release build, desktop PC).

**`~/.config/KAT/session.db`:**

```text
meta      key, value          format = kat-session, kat_version, saved_at, next_capture_id
captures  key                 the row's own number (capture ids can be renumbered)
          id, timestamp, frequency, protocol, serial
                              copies of the capture's fields, for queries
          fields              the capture as JSON, without the raw pairs
          pairs               the raw pairs as JSON, deflate-compressed
```

A capture takes about 3 KB (39 live captures of 1,500 pairs on average, 2026-12: 3.3 KB each). With
1000 captures of 4096 pairs, saving one more takes about 5 ms and loading the newest 100 about 70 ms
(release build). The database can be read with `sqlite3`, for example every capture of one remote:

```sh
sqlite3 ~/.config/KAT/session.db "SELECT id, timestamp, json_extract(fields, '$.button') \
  FROM captures WHERE protocol = 'Kia Denso' AND serial = 430742903 ORDER BY key"
```

(`serial` is the decimal number: KAT shows 430742903 as `19AC9D77`, the fob of the EV6 recording in IMPORTS.)

### When it is saved

- **Autosave:** about ten times a second KAT compares a fingerprint of the capture list with the last
  saved state. When something changed (new capture, import, delete, metadata, PSA key recovery, a
  rolling code transmitted — the capture keeps the code sent, see
  [transmit.md](transmit.md#after-a-transmission) …) it writes, at most once per second: session.json
  whole, or in session.db **only the captures that are new or changed**, deleting the rows of
  captures deleted from the list.
- **On exit:** KAT saves once more on every exit path (`q`, `:q`, an error, a panic that unwinds) and
  waits for the write to finish.
- Writes run on a background thread, so the UI never waits for the disk. A write that fails shows
  "session autosave failed: …" in the status bar (session.db tries it again with the next one); the
  session in memory is unaffected.

A session.json write is **atomic** (temp file `session.json.tmp.<process id>` in the same directory,
fsync, rename over `session.json`, directory fsync), so a crash or power loss leaves either the old or
the new session, never a torn file. The temp file is the process's own: two copies of KAT running at
once never write into the same one. An empty capture list removes `session.json` instead of writing
an empty session (unless a `session.db` is there, see below).

A session.db write is one SQLite transaction (WAL journal, `synchronous = FULL`): a crash or power
loss leaves the database as it was before or after the write, never half of it.

Both are created **owner-only (0600)** because captures hold rolling codes; SQLite gives its
`session.db-wal` and `session.db-shm` files the same permissions.

### Which captures are kept

- **`max_captures`** (config `[general]`, default 100, `0` = all): session.json keeps the newest
  captures of the list; with session.db, the start offers that many of the newest. A session.json
  with more captures than the current limit restores its newest `max_captures`, and the prompt then
  says "Restore the newest 100 of 130 captures".
- **`session_keep`** (config `[session]`, default 10000, `0` = no limit; session.db only): the
  database keeps the newest captures; older ones are deleted as new ones are saved, and at the start
  when the value was lowered. The captures the start does not offer stay in the database: they are
  changed only by `:delete all`, `:clear` or `session_keep`.

The list in memory is not trimmed. When it grows past the store's limit the status bar says so once
("The saved session keeps the newest 100 captures (max_captures) …"), so you can export older
captures you want to keep.

With session.db a capture deleted from the list (`:delete`, `:delete all`) is deleted from the
database with the next autosave. `:delete all` also deletes the captures of the database that are
not in the list (older than the newest `max_captures`, or all of them after the restore was
declined), at once and for good: its question names them ("Delete all 100 captures and 16 more in
session.db?"), and `u` brings back only the list's.

### Restoring

`[session] session_restore` says what the start does with the saved captures:

- **`ask`** (the default with session.json): the restore prompt below.
- **`auto`** (the default with session.db): KAT restores the newest `max_captures` without asking,
  as **y** at the prompt does; the status line says "Restored N captures from the last session".
  With session.db declining only hides the captures (they stay in the database), so the prompt
  asked a question with one useful answer.
- **`never`**: KAT starts with an empty list, as **n** at the prompt does: a session.json is kept as
  `session.json.bak`, session.db keeps its captures.

An unknown value keeps the store's default with a warning. With `ask`, if the saved session holds
captures, KAT asks at startup:

```
Restore 12 captures from your last session?
saved 2026-11-04 10:31
(y/n)
```

(or "Restore the newest 100 of 1240 captures from your last session?" when not all are offered). The
time is on this computer's clock, like the times in the captures list; the session files and `.fob`
files keep UTC.

- **y** restores the captures with their ids. Captures that match a saved `.fob` get their ★ marker
  (see below) without a status message.
- **n** starts an empty session. A session.json is kept as `session.json.bak` (one generation; the
  next decline replaces it); rename it back to `session.json` to get it offered again. Captures in
  session.db stay there and are offered again at the next start, with the newest captures of this
  session. The prompt's last line says which.
- Other keys, **Esc** included, leave the prompt open: declining can move the file aside, so it takes
  the deliberate **n** (Esc used to count as "no").

Order of the startup prompts: the "no HackRF or RTL-SDR" warning first, then the restore prompt
(with `session_restore = ask`), then the import prompt for files in the import folder. Restored captures keep their ids and imports
are numbered after them. Import files whose captures are already in the restored session (same
path relative to the import folder) are not offered again; if none are left, the import prompt
is skipped.

### Switching between session.json and session.db

Switching loses no captures:

- **To session.db** (`session_db = true`): at every start with a `session.json`, KAT moves its
  captures into the database (creating it if needed) and keeps the file as `session.json.migrated`.
  A capture already in the database (restored from it while session.json was the store: the same
  time, frequency and raw pairs) is updated from the file, not added twice; the decodes of one
  burst, which share its time and frequency, stay apart. The status line says "Moved session.json
  into session.db: N new capture(s), M already in it (updated) …". This also moves the session.json
  of KAT up to 1.44. An earlier `session.json.migrated` is not replaced: a file that holds nothing
  the database lacks is then removed, and one with captures this KAT cannot read is kept as
  `session.json.migrated.2` (`.3`, …). `:clear` deletes them all. If the database cannot be written,
  the captures are offered from `session.json`, this run does not autosave, and the next start
  tries again.
- **Back to session.json** (`session_db = false`): while there is no `session.json`, the start
  offers the newest `max_captures` captures of `session.db` ("No session.json: offering the captures
  saved in session.db"); the database is only read. Restored, they are saved in `session.json` from
  then on, and moved back with the next switch. Declined or deleted, an empty `session.json` is
  written (while a `session.db` exists), so they are not offered again. A capture deleted while
  session.json was the store stays in the database.

### Robustness

- **Older and newer captures:** loading ignores unknown fields and takes defaults for missing optional
  fields. A capture that lacks `raw_pairs`, `crc_valid`, `data`, `data_count_bit`, `status`, `id` or
  `timestamp` gets a safe default (ids are renumbered past the highest one). A capture without a
  `frequency` is skipped, because a guessed frequency would transmit on the wrong band.
- **A capture that cannot be read** is skipped and counted ("Restored 12 captures …; 1 unreadable
  skipped"). The original session.json is copied to `session.json.bak` before the next autosave
  rewrites it (also done for a file from a newer format version); in session.db it stays in its row.
- **Not one capture readable** (each one broken, or all in a newer KAT's format): there is nothing to
  restore, so KAT does not ask. A session.json is kept as `session.json.bak` ("The saved session
  holds N capture(s) this KAT cannot read (written by KAT …, format v…); kept as session.json.bak");
  in session.db they stay ("…; they stay in session.db"). Your captures are not overwritten by the
  next autosave.
- **An unreadable file** (not JSON, not a KAT session, a damaged database or another program's) does
  not stop KAT: the status bar shows "Saved session unreadable (…); kept as session.json.bak" (or
  `session.db.bak`) and startup continues.
- **A database of a newer KAT** (a newer schema) is left as it is: KAT neither reads nor writes it in
  that run and says so ("session.db was written by a newer KAT (format vN): it is left as it is, and
  this run does not autosave").
- **Two KATs at once** (a TUI and a `kat --iq`): with session.db they write to the same database
  without overwriting each other, each changing only the rows of its own list; their captures may
  carry the same ids, and a later restore renumbers them. With session.json the last write wins.

### `:clear`

`:clear` asks "Delete all N captures and the saved session? (y/n)". **y** empties the list and
deletes the files of both stores: `session.json` with `session.json.bak`, `session.json.migrated`
(and `.migrated.2`, …) and any temp file, and `session.db` with its `-wal` and `-shm` files and a `session.db.bak`. Exported
`.fob` / `.sub` files are not touched. `:delete all` empties the list, and the saved session follows
with the next autosave (a `session.json.bak` stays); with session.db it also deletes the captures
that are not in the list.

### Configuration

```ini
[general]
; How many captures the saved session keeps (the newest ones; 0 = all). With
; session_db = true, how many of them the start restores. See [session] below.
max_captures = 100

[session]
; Autosave every capture (raw pairs and metadata included) in this directory and offer
; to restore the newest max_captures of them at the next start. The saved session holds
; rolling codes: it is written with owner-only permissions (0600). :clear deletes it.
session_autosave = true

; Where: false = session.json, one file holding the newest max_captures, rewritten whole
; on every change. true = session.db, a SQLite database with one row per capture that
; keeps the newest session_keep. Switching keeps the captures: true moves session.json
; into session.db; false offers session.db's captures while there is no session.json.
session_db = false

; With session_db = true: how many captures session.db keeps, the newest ones (0 = no
; limit). Older ones are deleted as new ones are saved. A capture takes about 3 KB
; (10000: about 35 MB).
session_keep = 10000

; What the start does with the saved captures: ask (the restore question), auto (restore
; the newest max_captures without asking) or never (start with an empty list; session.json
; is then kept as session.json.bak, session.db keeps them). Not set: ask with session.json,
; auto with session.db.
; session_restore = ask
```

`session_autosave` defaults to `true` (also when the key is missing, as in a `config.ini` written by
KAT 1.4; the key is accepted in `[general]` too). With `false`, KAT neither writes nor offers a
session. It leaves existing session files alone, and `:clear` still deletes them.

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
