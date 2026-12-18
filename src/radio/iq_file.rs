//! IQ file input (`:iq`, `kat --iq`, `:load` on a `.cs8`/`.cu8`): run a recording through the same
//! [`RxPipeline`] as live RX on a background thread and emit its captures through the radio event
//! channel, so decoding, de-duplication and research mode behave exactly as for live signals. Works
//! without any radio attached.
//!
//! Formats: `.cs8` (hackrf_transfer, signed 8-bit), `.cu8` (rtl_sdr / rtl_433, unsigned 8-bit),
//! `.cf32` (GNU Radio / URH float32), and a PortaPack's `.C8` (signed 8-bit) and `.C16` (signed
//! 16-bit). Centre frequency and sample rate come from the command, else from the text file a
//! PortaPack writes beside its capture ([`sidecar_hints`]), else from the file name (KAT
//! `kat_<centre>Hz_<rate>sps[_rx<target>Hz]_…`, rtl_433 `…_433.92M_250k`, gqrx-style bare
//! numbers), else the current frequency and 2 MS/s.

use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::app::RadioEvent;

use super::dsp::IqFormat;
use super::pipeline::RxPipeline;
use super::rx::burst_captures;

/// Default sample rate when neither the command, a sidecar file nor the file name gives one.
pub const DEFAULT_FILE_RATE: u32 = 2_000_000;
/// The IQ file names KAT reads, for messages.
pub const IQ_EXTENSIONS: &str = ".cs8, .cu8, .cf32, .C8, .C16";
/// Lowest sample rate the pipeline decodes (`kat --rate` checks it up front).
pub const MIN_FILE_RATE: u32 = 200_000;
/// Highest sample rate KAT takes from anywhere (`--rate`, a file name, a PortaPack's `.TXT`).
pub const MAX_FILE_RATE: u32 = 40_000_000;
/// Lowest centre frequency a PortaPack `.TXT` is believed for (the file-name hints' range).
const MIN_SIDECAR_CENTRE: u32 = 24_000_000;

/// How often a stalled live stream (a FIFO between writers, or an `--iq-cmd` reconnect) is
/// rechecked. Also the upper bound on how long `:iq stop` / exit takes to stop such a job, since
/// the reader only notices the cancel flag between polls.
const POLL_INTERVAL: Duration = Duration::from_millis(25);
/// How long to wait before re-running an `--iq-cmd` command whose child exited, so a source that
/// fails immediately (an unreachable host) is retried steadily rather than in a tight loop.
const RECONNECT_DELAY: Duration = Duration::from_secs(1);

/// Reassembles whole IQ samples from a byte stream read in arbitrary-sized chunks. A regular file
/// read fills the buffer on a sample boundary, but a pipe or FIFO can return any byte count;
/// without this, a chunk ending mid-sample would drop a byte and swap I/Q for the rest of the
/// stream. Shared by the headless `--decode` path and the TUI's background IQ job.
pub(crate) struct IqAligner {
    bytes_per_sample: usize,
    /// Bytes of a sample that straddles a chunk boundary (always shorter than one sample).
    carry: Vec<u8>,
}

impl IqAligner {
    pub(crate) fn new(bytes_per_sample: usize) -> Self {
        Self { bytes_per_sample, carry: Vec::with_capacity(bytes_per_sample) }
    }

    /// Feed one chunk of raw bytes; calls `on_samples` with spans whose length is a whole multiple
    /// of `bytes_per_sample`, in order, losing no byte except a trailing partial sample at EOF.
    pub(crate) fn feed(&mut self, mut bytes: &[u8], mut on_samples: impl FnMut(&[u8])) {
        let bps = self.bytes_per_sample;
        if !self.carry.is_empty() {
            let take = (bps - self.carry.len()).min(bytes.len());
            self.carry.extend_from_slice(&bytes[..take]);
            bytes = &bytes[take..];
            if self.carry.len() < bps {
                return; // still an incomplete sample
            }
            on_samples(&self.carry);
            self.carry.clear();
        }
        let usable = bytes.len() - (bytes.len() % bps);
        if usable > 0 {
            on_samples(&bytes[..usable]);
        }
        self.carry.extend_from_slice(&bytes[usable..]);
    }

    /// Drop any carried partial sample. Call at a stream boundary (a writer disconnected from a
    /// FIFO, or an `--iq-cmd` child exited and was re-run): the leftover bytes belong to the old
    /// stream, so keeping them would misalign I/Q against the bytes the new source starts with.
    pub(crate) fn reset(&mut self) {
        self.carry.clear();
    }
}

/// Frequency / rate hints found in a file name.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct NameHints {
    /// Centre frequency of the samples (Hz).
    pub centre: Option<u32>,
    /// Sample rate (S/s).
    pub rate: Option<u32>,
    /// Target the recording was made for, if not the centre (KAT's `rx<target>Hz`).
    pub target: Option<u32>,
    /// Where the recording was made, from a PortaPack/Mayhem sidecar's `latitude`/`longitude`.
    pub latitude: Option<f64>,
    pub longitude: Option<f64>,
}

fn parse_scaled(num: &str, scale: f64) -> Option<f64> {
    let v: f64 = num.parse().ok()?;
    (v.is_finite() && v > 0.0).then_some(v * scale)
}

/// Split a token like "433.92M" into ("433.92", "M").
fn split_number(tok: &str) -> (&str, &str) {
    let end = tok
        .char_indices()
        .find(|&(_, c)| !(c.is_ascii_digit() || c == '.'))
        .map(|(i, _)| i)
        .unwrap_or(tok.len());
    (&tok[..end], &tok[end..])
}

/// Bare 8-digit YYYYMMDD or 6-digit HHMMSS tokens (gqrx/SDR++ time stamps) are not rates.
fn looks_like_date_or_time(num: &str) -> bool {
    let d: Vec<u32> = num.bytes().map(|b| (b - b'0') as u32).collect();
    let two = |i: usize| d[i] * 10 + d[i + 1];
    match d.len() {
        8 => (19..=20).contains(&two(0)) && (1..=12).contains(&two(4)) && (1..=31).contains(&two(6)),
        6 => two(0) <= 23 && two(2) <= 59 && two(4) <= 59,
        _ => false,
    }
}

/// Read frequency/rate hints from a file name (see the module docs for the conventions).
pub fn parse_name_hints(name: &str) -> NameHints {
    let stem = Path::new(name).file_stem().and_then(|s| s.to_str()).unwrap_or(name);
    let mut h = NameHints::default();
    let is_freq = |v: f64| (24e6..=7.25e9).contains(&v);
    let is_rate = |v: f64| (100e3..=40e6).contains(&v);
    // Bare numbers (gqrx) are deferred to a second pass: a token that carries a unit ("433.92M",
    // "250k") must win over a bare number, whichever comes first in the name (a 10-digit field like
    // Doitrand's `0001001010` otherwise read as a 1 MS/s rate and beat the real `250k`).
    let mut bare: Vec<f64> = Vec::new();
    // '-' too: rtl_433 test files are named like "hcs362-pwm-button2-868.3M_1000k".
    for tok in stem.split(['_', ' ', ',', '-']) {
        if tok.is_empty() {
            continue;
        }
        if let Some(rest) = tok.strip_prefix("rx") {
            let (num, unit) = split_number(rest);
            if unit.eq_ignore_ascii_case("hz") {
                if let Some(v) = parse_scaled(num, 1.0).filter(|&v| is_freq(v)) {
                    h.target.get_or_insert(v.round() as u32);
                }
            }
            continue;
        }
        let (num, unit) = split_number(tok);
        if num.is_empty() {
            continue;
        }
        let unit = unit.to_ascii_lowercase();
        let (freq, rate) = match unit.as_str() {
            "hz" => (parse_scaled(num, 1.0), None),
            "khz" => (parse_scaled(num, 1e3), None),
            "mhz" => (parse_scaled(num, 1e6), None),
            "sps" | "s" => (None, parse_scaled(num, 1.0)),
            "ksps" | "k" => (None, parse_scaled(num, 1e3)),
            "msps" => (None, parse_scaled(num, 1e6)),
            // "433.92M" is a frequency, "2M" / "2.4M" a sample rate.
            "m" => match parse_scaled(num, 1e6) {
                Some(v) if v >= 24e6 => (Some(v), None),
                v => (None, v),
            },
            // Bare numbers: deferred, so a unit-bearing token is read first.
            "" if !num.contains('.') && !looks_like_date_or_time(num) => {
                bare.extend(parse_scaled(num, 1.0));
                (None, None)
            }
            _ => (None, None),
        };
        if let Some(v) = freq.filter(|&v| is_freq(v)) {
            h.centre.get_or_insert(v.round() as u32);
        }
        if let Some(v) = rate.filter(|&v| is_rate(v)) {
            h.rate.get_or_insert(v.round() as u32);
        }
    }
    // The bare numbers fill only the gaps the unit-bearing tokens left (gqrx: big ones are
    // frequencies, mid-size ones rates), in name order.
    for v in bare {
        if is_freq(v) {
            h.centre.get_or_insert(v.round() as u32);
        } else if v >= 200e3 && is_rate(v) {
            h.rate.get_or_insert(v.round() as u32);
        }
    }
    h
}

/// Parse a frequency argument, the one parser of `--freq`, `:freq`, `:iq` and `:hop`: a number
/// with an optional unit in any case, spaces allowed ("433.92", "433.92M", "433.92MHz",
/// "433.92 mhz", "433920k", "433920000", "433920000Hz"). A bare number is MHz below 10 000, else
/// Hz. None outside 24 MHz–4.29 GHz (what a u32 in Hz holds).
pub fn parse_frequency_arg(s: &str) -> Option<u32> {
    // Spaces around the value and before its unit, never inside the number: removing them all
    // read `:freq 433.92 315` as 433.92315 MHz.
    let t = s.trim().to_ascii_lowercase();
    let units = [("ghz", 1e9), ("mhz", 1e6), ("khz", 1e3), ("hz", 1.0), ("g", 1e9), ("m", 1e6), ("k", 1e3)];
    let (num, scale) = units
        .iter()
        .find_map(|&(unit, scale)| t.strip_suffix(unit).map(|n| (n.trim_end(), Some(scale))))
        .unwrap_or((t.as_str(), None));
    if num.chars().any(char::is_whitespace) {
        return None;
    }
    let v: f64 = num.parse().ok()?;
    let hz = v * scale.unwrap_or(if v < 10_000.0 { 1e6 } else { 1.0 });
    (24e6..=7.25e9).contains(&hz).then(|| hz.round()).filter(|&hz| hz <= f64::from(u32::MAX)).map(|hz| hz as u32)
}

/// Parse a sample-rate argument: "2M", "2.4M", "2048k", "2000000", "2.048" (MS/s below 100).
pub fn parse_rate_arg(s: &str) -> Option<u32> {
    let s = s.trim().to_ascii_lowercase();
    let s = s.trim_end_matches("sps").trim_end_matches("s/s");
    let (num, scale) = if let Some(n) = s.strip_suffix('m') {
        (n, 1e6)
    } else if let Some(n) = s.strip_suffix('k') {
        (n, 1e3)
    } else {
        (s, 1.0)
    };
    let mut v: f64 = num.parse().ok()?;
    v *= scale;
    if scale == 1.0 && v < 100.0 {
        v *= 1e6;
    }
    (100e3..=40e6).contains(&v).then(|| v.round() as u32)
}

/// The most a sidecar text file is read: Mayhem's is under a hundred bytes.
const SIDECAR_MAX_BYTES: u64 = 4096;

/// Centre frequency and sample rate from the text of a PortaPack capture's `.TXT` (Mayhem's
/// `metadata_file.cpp`): lines `center_frequency=<Hz>` and `sample_rate=<S/s>`, decimal. Other
/// lines (its `latitude`, `longitude`, …), values that are not a number above 0 and a centre below
/// 24 MHz are ignored; a byte-order mark (the file saved again by an editor) is skipped. The rate
/// is kept as written: [IqFileSpec::resolve] refuses one the pipeline cannot use. KAT adds
/// `target_frequency=<Hz>` to the ones it writes (a user-named `:record`, `recorder::write_recording_sidecar`):
/// the channel the recording was made for, which is not the centre.
pub fn parse_sidecar(text: &str) -> NameHints {
    let mut hints = NameHints::default();
    for line in text.trim_start_matches('\u{feff}').lines() {
        let Some((key, value)) = line.split_once('=') else { continue };
        let value = value.trim();
        // Location lines are signed decimals (Mayhem writes them when a GPS module is fitted); a
        // 0/0 fix is "no fix" and is ignored. These come before the u32-only frequency parse below.
        match key.trim() {
            "latitude" => hints.latitude = value.parse::<f64>().ok().filter(|v| *v != 0.0 && v.abs() <= 90.0),
            "longitude" => hints.longitude = value.parse::<f64>().ok().filter(|v| *v != 0.0 && v.abs() <= 180.0),
            _ => {}
        }
        let Some(value) = value.parse::<u32>().ok().filter(|&v| v > 0) else { continue };
        match key.trim() {
            "center_frequency" if value >= MIN_SIDECAR_CENTRE => hints.centre = Some(value),
            "sample_rate" => hints.rate = Some(value),
            "target_frequency" if value >= MIN_SIDECAR_CENTRE => hints.target = Some(value),
            _ => {}
        }
    }
    hints
}

/// What the text file beside a recording says: `<name>.TXT` (or `.txt`) next to `<name>.C16`, as
/// a PortaPack's Capture app writes it. Nothing when there is no such file.
pub fn sidecar_hints(path: &Path) -> NameHints {
    for ext in ["TXT", "txt"] {
        let Ok(file) = std::fs::File::open(path.with_extension(ext)) else { continue };
        let mut bytes = Vec::new();
        // Lossily: a file that is not UTF-8, or whose cut falls inside a character, still reads.
        if file.take(SIDECAR_MAX_BYTES).read_to_end(&mut bytes).is_ok() {
            let hints = parse_sidecar(&String::from_utf8_lossy(&bytes));
            if hints != NameHints::default() {
                return hints;
            }
        }
    }
    NameHints::default()
}

/// What to process.
#[derive(Debug, Clone)]
pub struct IqFileSpec {
    pub path: PathBuf,
    pub format: IqFormat,
    /// Centre frequency of the samples.
    pub centre_hz: u32,
    /// Channel to decode (tag for the captures); equals the centre unless the name says otherwise.
    pub target_hz: u32,
    pub sample_rate: u32,
    /// Where the recording was made, from its sidecar's `latitude`/`longitude`; stamped on every
    /// capture the file produces.
    pub location: Option<crate::capture::GpsFix>,
}

/// Reject a sample rate the pipeline cannot use (shared by [`IqFileSpec::resolve`] and
/// [`IqFileSpec::for_stream`]).
fn check_file_rate(sample_rate: u32) -> Result<(), String> {
    if sample_rate < MIN_FILE_RATE {
        return Err(format!("Sample rate {sample_rate} S/s is too low (need ≥ 200 kS/s)"));
    }
    if sample_rate > MAX_FILE_RATE {
        return Err(format!("Sample rate {sample_rate} S/s is too high (KAT takes up to 40 MS/s)"));
    }
    Ok(())
}

impl IqFileSpec {
    /// Build a spec: explicit arguments win, then the capture's sidecar text file, then
    /// file-name hints, then the defaults.
    pub fn resolve(path: PathBuf, freq: Option<u32>, rate: Option<u32>, default_freq: u32) -> Result<Self, String> {
        let format = IqFormat::from_path(&path)
            .ok_or_else(|| format!("{}: not an IQ file ({IQ_EXTENSIONS})", path.display()))?;
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        let side = sidecar_hints(&path);
        let hints = parse_name_hints(name);
        let centre = freq.or(side.centre).or(hints.centre).unwrap_or(default_freq);
        // A KAT recording names its target relative to its centre (in its name, or in the
        // sidecar of a recording the user named); keep that offset.
        let target = match (side.centre, side.target, hints.centre, hints.target) {
            (Some(c), Some(t), _, _) | (_, _, Some(c), Some(t)) => {
                (centre as i64 + t as i64 - c as i64).clamp(1, u32::MAX as i64) as u32
            }
            _ => centre,
        };
        let sample_rate = rate.or(side.rate).or(hints.rate).unwrap_or(DEFAULT_FILE_RATE);
        check_file_rate(sample_rate)?;
        let location = side.latitude.zip(side.longitude).map(|(lat, lon)| crate::capture::GpsFix {
            latitude: lat,
            longitude: lon,
            altitude_m: None,
            accuracy_m: None,
            fix_time: None,
            source: "sidecar".to_string(),
        });
        Ok(Self { path, format, centre_hz: centre, target_hz: target, sample_rate, location })
    }

    /// A spec for a raw IQ stream whose format cannot come from a file extension (stdin, a pipe or
    /// a FIFO): the format is given explicitly, and frequency and rate come from the arguments or
    /// the defaults (no sidecar, no name hints). The target equals the centre.
    pub fn for_stream(format: IqFormat, freq: Option<u32>, rate: Option<u32>, default_freq: u32) -> Result<Self, String> {
        let centre = freq.unwrap_or(default_freq);
        let sample_rate = rate.unwrap_or(DEFAULT_FILE_RATE);
        check_file_rate(sample_rate)?;
        Ok(Self { path: PathBuf::from("-"), format, centre_hz: centre, target_hz: centre, sample_rate, location: None })
    }

    /// Seconds of IQ in `bytes` bytes.
    pub fn seconds(&self, bytes: u64) -> f64 {
        bytes as f64 / self.format.bytes_per_sample() as f64 / self.sample_rate as f64
    }
}

/// Result of a finished file.
#[derive(Debug, Clone)]
pub struct IqFileSummary {
    pub bursts: u32,
    pub captures: u32,
    pub seconds: f64,
    pub elapsed: Duration,
    pub cancelled: bool,
}

/// The decoding parameters of a running IQ job, for the header: the header has no radio to read
/// them from, so a live stream would otherwise fall back to the offline HackRF defaults (wrong
/// frequency, and LNA/VGA/AMP gains that do not apply to recorded samples).
#[derive(Debug, Clone, Copy)]
pub struct IqStreamInfo {
    /// Channel being decoded (the frequency the header shows).
    pub target_hz: u32,
    pub sample_rate: u32,
    pub format: IqFormat,
}

/// A recording file or a live command stream being processed in the background.
pub struct IqFileJob {
    /// What is being read, for the status line: a file name, or the `--iq-cmd` command string.
    pub label: String,
    /// The decoding parameters, for the header (see [`IqStreamInfo`]).
    pub info: IqStreamInfo,
    progress: Arc<AtomicU32>,
    bursts: Arc<AtomicU32>,
    cancel: Arc<AtomicBool>,
    /// The current child of an `--iq-cmd` job (`None` for a file, and between an exited child and
    /// its reconnect); killed on cancel/drop so a piped source such as `ssh` does not outlive KAT.
    /// Shared with the reader thread, which replaces it each time it re-runs the command.
    child: Arc<Mutex<Option<Child>>>,
    handle: Option<JoinHandle<Result<IqFileSummary, String>>>,
}

impl IqFileJob {
    /// Start processing a recording from its file; captures go to `events` as
    /// `RadioEvent::SignalCaptured`.
    pub fn spawn(spec: IqFileSpec, events: Sender<RadioEvent>) -> Result<Self, String> {
        let label = spec.path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
        let (source, total) = open_file_source(&spec.path)?;
        Self::spawn_reader(spec, source, label, total, Arc::new(Mutex::new(None)), events)
    }

    /// Start processing the stdout of `command` (run through `sh -c`) as a raw IQ stream of
    /// `spec.format`. No file is opened; `spec` carries format, frequency and rate (build it with
    /// [`IqFileSpec::for_stream`]). The child is killed when the job is cancelled or dropped, and
    /// re-run if it exits on its own (a dropped remote source reconnects).
    pub fn spawn_command(spec: IqFileSpec, command: &str, events: Sender<RadioEvent>) -> Result<Self, String> {
        let (reader, child) = spawn_command_child(command)?;
        let child = Arc::new(Mutex::new(Some(child)));
        let source = IqSource::Command { command: command.to_string(), child: Arc::clone(&child), reader };
        Self::spawn_reader(spec, source, command.to_string(), 0, child, events)
    }

    /// Shared launcher: start the reader thread over `source` and build the job. `total` is the
    /// byte length for the progress bar, or 0 for a stream of unknown length (a FIFO or command).
    /// `child` is shared with the thread so cancel/drop can kill the current `--iq-cmd` child (and
    /// the thread can replace it on reconnect); it is empty for a file or FIFO.
    fn spawn_reader(
        spec: IqFileSpec,
        source: IqSource,
        label: String,
        total: u64,
        child: Arc<Mutex<Option<Child>>>,
        events: Sender<RadioEvent>,
    ) -> Result<Self, String> {
        let info = IqStreamInfo { target_hz: spec.target_hz, sample_rate: spec.sample_rate, format: spec.format };
        let progress = Arc::new(AtomicU32::new(0));
        let bursts = Arc::new(AtomicU32::new(0));
        let cancel = Arc::new(AtomicBool::new(false));
        let (p, b, c) = (progress.clone(), bursts.clone(), cancel.clone());
        let handle = std::thread::Builder::new()
            .name("kat-iq-file".to_string())
            .spawn(move || run(source, total, &spec, &p, &b, &c, &events))
            .map_err(|e| e.to_string())?;
        Ok(Self { label, info, progress, bursts, cancel, child, handle: Some(handle) })
    }

    /// Stop the child of an `--iq-cmd` job and reap it (no-op for a file or an already-exited
    /// child). Called from both `cancel` and `Drop`; taking the child makes it idempotent.
    fn kill_child(&self) {
        if let Ok(mut guard) = self.child.lock() {
            if let Some(mut c) = guard.take() {
                let _ = c.kill();
                let _ = c.wait();
            }
        }
    }

    /// Fraction done (0..=1).
    pub fn progress(&self) -> f32 {
        self.progress.load(Ordering::Relaxed) as f32 / 1000.0
    }

    /// Bursts found so far.
    pub fn bursts(&self) -> u32 {
        self.bursts.load(Ordering::Relaxed)
    }

    pub fn is_finished(&self) -> bool {
        match &self.handle {
            Some(h) => h.is_finished(),
            None => true,
        }
    }

    pub fn cancel(&self) {
        self.cancel.store(true, Ordering::Relaxed);
        self.kill_child();
    }

    /// Wait for the thread and return its result.
    pub fn join(mut self) -> Result<IqFileSummary, String> {
        match self.handle.take().map(|h| h.join()) {
            Some(Ok(r)) => r,
            Some(Err(_)) => Err("IQ file thread panicked".to_string()),
            None => Err("IQ file job already joined".to_string()),
        }
    }
}

impl Drop for IqFileJob {
    fn drop(&mut self) {
        self.cancel.store(true, Ordering::Relaxed);
        self.kill_child();
    }
}

/// Spawn an `--iq-cmd` command through `sh -c` and return its stdout and child handle.
fn spawn_command_child(command: &str) -> Result<(std::process::ChildStdout, Child), String> {
    let mut child = Command::new("sh")
        .arg("-c")
        .arg(command)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .spawn()
        .map_err(|e| format!("could not start `{command}`: {e}"))?;
    let stdout = child.stdout.take().ok_or_else(|| "the command produced no stdout".to_string())?;
    Ok((stdout, child))
}

/// Open an `--iq <path>` source for the reader. A named FIFO is opened non-blocking so the reader
/// keeps the descriptor open across a writer disconnecting and reconnecting (its length is unknown,
/// so no progress bar); a regular file is read to EOF, with its length driving the progress bar.
fn open_file_source(path: &Path) -> Result<(IqSource, u64), String> {
    let meta = std::fs::metadata(path).map_err(|e| format!("{}: {e}", path.display()))?;
    #[cfg(unix)]
    if std::os::unix::fs::FileTypeExt::is_fifo(&meta.file_type()) {
        use std::os::unix::fs::OpenOptionsExt;
        let file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(path)
            .map_err(|e| format!("{}: {e}", path.display()))?;
        return Ok((IqSource::Fifo(file), 0));
    }
    let file = std::fs::File::open(path).map_err(|e| format!("{}: {e}", path.display()))?;
    Ok((IqSource::File(file), meta.len()))
}

/// Sleep up to `total`, waking every [`POLL_INTERVAL`] to check `cancel`. Returns `false` as soon
/// as the job is cancelled (so the caller stops waiting), `true` if the whole delay elapsed.
fn interruptible_wait(total: Duration, cancel: &AtomicBool) -> bool {
    let mut left = total;
    while !left.is_zero() {
        if cancel.load(Ordering::Relaxed) {
            return false;
        }
        let step = left.min(POLL_INTERVAL);
        std::thread::sleep(step);
        left -= step;
    }
    !cancel.load(Ordering::Relaxed)
}

/// Re-run an `--iq-cmd` command after its previous child exited, after waiting [`RECONNECT_DELAY`]
/// (polling `cancel`). The new child is stored in `child` so cancel/drop can kill it. Returns the
/// new stdout, or `None` if the job was cancelled before the new child was ready.
fn respawn_command(
    command: &str,
    child: &Arc<Mutex<Option<Child>>>,
    cancel: &AtomicBool,
) -> Result<Option<std::process::ChildStdout>, String> {
    // Reap the exited child still recorded in the shared slot, if any.
    if let Ok(mut guard) = child.lock() {
        if let Some(mut old) = guard.take() {
            let _ = old.kill();
            let _ = old.wait();
        }
    }
    if !interruptible_wait(RECONNECT_DELAY, cancel) {
        return Ok(None);
    }
    let (stdout, new_child) = spawn_command_child(command)?;
    // Publish the new child, unless the job was cancelled while it was starting: then kill it here
    // so no process is left behind (the reader thread owns this between-children window).
    match child.lock() {
        Ok(mut guard) if !cancel.load(Ordering::Relaxed) => *guard = Some(new_child),
        _ => {
            let mut new_child = new_child;
            let _ = new_child.kill();
            let _ = new_child.wait();
            return Ok(None);
        }
    }
    Ok(Some(stdout))
}

/// Where an [`IqFileJob`] reads bytes, and what the end of the current source means.
enum IqSource {
    /// A recording file: end-of-file means the recording is fully processed.
    File(std::fs::File),
    /// A named FIFO opened non-blocking: a writer closing is not the end — the reader keeps the
    /// same descriptor and picks up whatever the next writer sends (`kat --iq <fifo>`).
    #[cfg(unix)]
    Fifo(std::fs::File),
    /// An `--iq-cmd` command: when the child exits the command is re-run through `sh -c`, so a
    /// dropped remote source (e.g. `ssh` losing its link) reconnects on its own.
    Command { command: String, child: Arc<Mutex<Option<Child>>>, reader: std::process::ChildStdout },
}

/// The result of one read from an [`IqSource`].
enum ReadOutcome {
    /// `n` bytes were read into the buffer.
    Data(usize),
    /// No bytes right now, but the same stream continues (keep any carried partial sample).
    Wait,
    /// The source ended and a new one began (a FIFO writer reconnected, or the command was
    /// re-run): the carried partial sample must be dropped so the new bytes stay I/Q-aligned.
    Boundary,
    /// The source is finished for good: a file reached EOF, or the job was cancelled.
    Done,
}

impl IqSource {
    /// Read the next chunk into `buf`. For a live source (FIFO or command) a temporary gap yields
    /// `Wait`/`Boundary` rather than `Done`, so the reader resumes when the source comes back.
    fn next(&mut self, buf: &mut [u8], cancel: &AtomicBool) -> Result<ReadOutcome, String> {
        match self {
            IqSource::File(f) => match f.read(buf).map_err(|e| e.to_string())? {
                0 => Ok(ReadOutcome::Done),
                n => Ok(ReadOutcome::Data(n)),
            },
            #[cfg(unix)]
            IqSource::Fifo(f) => match f.read(buf) {
                Ok(0) => Ok(ReadOutcome::Boundary), // no writer attached right now
                Ok(n) => Ok(ReadOutcome::Data(n)),
                Err(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted) => {
                    Ok(ReadOutcome::Wait)
                }
                Err(e) => Err(e.to_string()),
            },
            IqSource::Command { command, child, reader } => match reader.read(buf) {
                Ok(0) => {
                    // The child's stdout closed: it exited. Reconnect unless the job is stopping.
                    if cancel.load(Ordering::Relaxed) {
                        return Ok(ReadOutcome::Done);
                    }
                    match respawn_command(command, child, cancel)? {
                        Some(new_reader) => {
                            *reader = new_reader;
                            Ok(ReadOutcome::Boundary)
                        }
                        None => Ok(ReadOutcome::Done),
                    }
                }
                Ok(n) => Ok(ReadOutcome::Data(n)),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => Ok(ReadOutcome::Wait),
                Err(e) => Err(e.to_string()),
            },
        }
    }
}

fn run(
    mut source: IqSource,
    total: u64,
    spec: &IqFileSpec,
    progress: &AtomicU32,
    bursts_found: &AtomicU32,
    cancel: &AtomicBool,
    events: &Sender<RadioEvent>,
) -> Result<IqFileSummary, String> {
    let t0 = Instant::now();
    let offset = spec.target_hz as f64 - spec.centre_hz as f64;
    if offset.abs() > 0.45 * spec.sample_rate as f64 {
        return Err(format!(
            "target {} Hz is outside the recording ({} Hz ± {} S/s / 2)",
            spec.target_hz, spec.centre_hz, spec.sample_rate
        ));
    }
    let mut pipeline = RxPipeline::new(spec.sample_rate, offset, spec.target_hz);
    let mut buf = vec![0u8; 1 << 20];
    let mut done = 0u64;
    let (mut n_bursts, mut n_caps) = (0u32, 0u32);
    let fs = spec.sample_rate as f64;
    let session = super::rx::new_session();
    let mut emit = |bs: Vec<super::pipeline::Burst>| -> bool {
        for b in bs {
            n_bursts += 1;
            tracing::debug!(
                "IQ file burst at {:.3} s: {:.1} ms, SNR {:.1} dB, offset {:.1} kHz, dev {:?}",
                b.start_sample as f64 / fs,
                b.duration_us as f64 / 1e3,
                b.snr_db,
                b.offset_hz / 1e3,
                b.deviation_hz
            );
            for mut cap in burst_captures(&b, session, fs) {
                n_caps += 1;
                cap.location = spec.location.clone();
                if events.send(RadioEvent::SignalCaptured(cap)).is_err() {
                    return false;
                }
            }
        }
        bursts_found.store(n_bursts, Ordering::Relaxed);
        true
    };
    // A FIFO or pipe (`kat --iq <fifo>`, `--iq-cmd`) returns arbitrary byte counts, so regroup the
    // stream into whole samples before the pipeline; a regular file reads on sample boundaries and
    // is a no-op.
    let mut aligner = IqAligner::new(spec.format.bytes_per_sample());
    // Set on every path that leaves the loop: true when the job was cancelled (then the pipeline is
    // not flushed), false only when a file reached its natural EOF.
    let cancelled;
    loop {
        if cancel.load(Ordering::Relaxed) {
            cancelled = true;
            break;
        }
        match source.next(&mut buf, cancel)? {
            // EOF of a file, or a cancelled live source: stop (cancel decides whether to flush).
            ReadOutcome::Done => {
                cancelled = cancel.load(Ordering::Relaxed);
                break;
            }
            // Live source idle but still connected: keep the carried partial sample and poll again.
            ReadOutcome::Wait => {
                std::thread::sleep(POLL_INTERVAL);
                continue;
            }
            // Live source restarted (new FIFO writer or re-run command): the carried bytes belong
            // to the old stream, so drop them before reading the new one.
            ReadOutcome::Boundary => {
                aligner.reset();
                std::thread::sleep(POLL_INTERVAL);
                continue;
            }
            ReadOutcome::Data(n) => {
                done += n as u64;
                let mut stopped = false;
                aligner.feed(&buf[..n], |samples| {
                    if stopped {
                        return;
                    }
                    let bs = pipeline.process(samples, spec.format);
                    if !emit(bs) {
                        stopped = true;
                    }
                });
                if stopped {
                    cancelled = true;
                    break;
                }
                if total > 0 {
                    progress.store(((done as f64 / total as f64) * 1000.0).min(1000.0) as u32, Ordering::Relaxed);
                }
            }
        }
    }
    if !cancelled {
        let bs = pipeline.flush();
        emit(bs);
        progress.store(1000, Ordering::Relaxed);
    }
    Ok(IqFileSummary {
        bursts: n_bursts,
        captures: n_caps,
        seconds: spec.seconds(done),
        elapsed: t0.elapsed(),
        cancelled,
    })
}

/// Resolve a user path: as given (with `~/`), else relative to each of `dirs` in turn.
pub fn find_file(user: &str, dirs: &[&Path]) -> Option<PathBuf> {
    let expanded = if let Some(rest) = user.strip_prefix("~/") {
        dirs::home_dir().map(|h| h.join(rest)).unwrap_or_else(|| PathBuf::from(user))
    } else {
        PathBuf::from(user)
    };
    if expanded.is_file() {
        return Some(expanded);
    }
    if expanded.is_relative() {
        for d in dirs {
            let p = d.join(&expanded);
            if p.is_file() {
                return Some(p);
            }
        }
    }
    None
}

/// True for file names the IQ input understands.
pub fn is_iq_path(path: &Path) -> bool {
    IqFormat::from_path(path).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The IQ chunk reassembler never loses or misaligns a sample, whatever the read sizes a pipe
    /// hands back (a regular file always reads on a boundary; a pipe or FIFO does not).
    #[test]
    fn iq_aligner_keeps_samples_aligned_across_chunks() {
        for bps in [2usize, 4, 8] {
            // 251 bytes: not a multiple of any of the sample sizes, so there is always a tail.
            let data: Vec<u8> = (0..251u32).map(|b| b as u8).collect();
            for chunk in [1usize, 2, 3, 5, 7, 64, 251] {
                let mut aligner = IqAligner::new(bps);
                let mut seen: Vec<u8> = Vec::new();
                for part in data.chunks(chunk) {
                    aligner.feed(part, |s| {
                        assert_eq!(s.len() % bps, 0, "span not sample-aligned (bps {bps}, chunk {chunk})");
                        seen.extend_from_slice(s);
                    });
                }
                let whole = data.len() - data.len() % bps;
                assert_eq!(seen, data[..whole], "bps {bps}, chunk {chunk}");
            }
        }
    }

    /// The point of the FIFO source: when a writer disconnects and a later writer reconnects, the
    /// reader keeps the same descriptor and resumes, rather than ending as it would for a file.
    #[cfg(unix)]
    #[test]
    fn fifo_source_resumes_when_a_writer_reconnects() {
        use std::io::Write;
        use std::os::unix::ffi::OsStrExt;

        let path = std::env::temp_dir().join(format!(
            "kat-iq-fifo-{}-{}.cs8",
            std::process::id(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
        ));
        let c_path = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
        // SAFETY: c_path is a valid NUL-terminated path; mkfifo only reads it and creates the FIFO.
        let rc = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
        assert_eq!(rc, 0, "mkfifo({}) failed", path.display());

        // Read next() until it yields Data (the FIFO is non-blocking, so the write may not be
        // visible on the very first poll), bounded so a bug cannot hang the test.
        fn read_data(source: &mut IqSource, buf: &mut [u8], cancel: &AtomicBool) -> usize {
            for _ in 0..200 {
                match source.next(buf, cancel).unwrap() {
                    ReadOutcome::Data(n) => return n,
                    _ => std::thread::sleep(Duration::from_millis(1)),
                }
            }
            panic!("no data from the FIFO");
        }

        let (mut source, total) = open_file_source(&path).expect("open fifo");
        assert_eq!(total, 0, "a FIFO has no length for the progress bar");
        assert!(matches!(source, IqSource::Fifo(_)));
        let cancel = AtomicBool::new(false);
        let mut buf = [0u8; 64];

        // No writer yet: a boundary (wait for one), never Done.
        assert!(matches!(source.next(&mut buf, &cancel).unwrap(), ReadOutcome::Boundary));

        {
            let mut w = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            w.write_all(&[1, 2, 3, 4]).unwrap();
            w.flush().unwrap();
            let n = read_data(&mut source, &mut buf, &cancel);
            assert_eq!(&buf[..n], &[1, 2, 3, 4]);
        } // first writer closes

        // Writer gone, but the stream is not over: a boundary again.
        assert!(matches!(source.next(&mut buf, &cancel).unwrap(), ReadOutcome::Boundary));

        {
            let mut w = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            w.write_all(&[5, 6, 7, 8]).unwrap();
            w.flush().unwrap();
            let n = read_data(&mut source, &mut buf, &cancel);
            assert_eq!(&buf[..n], &[5, 6, 7, 8], "reader resumed on the reconnected writer");
        }

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn name_hints() {
        let h = parse_name_hints("kat_433670000Hz_2000000sps_rx433920000Hz_20261104-153000.cs8");
        assert_eq!(h, NameHints { centre: Some(433_670_000), rate: Some(2_000_000), target: Some(433_920_000), latitude: None, longitude: None });
        let h = parse_name_hints("g001_433.92M_250k.cu8");
        assert_eq!(h, NameHints { centre: Some(433_920_000), rate: Some(250_000), target: None, latitude: None, longitude: None });
        let h = parse_name_hints("gqrx_20231104_120000_433920000_2000000_fc.raw");
        assert_eq!((h.centre, h.rate), (Some(433_920_000), Some(2_000_000)));
        let h = parse_name_hints("fob 315MHz 2.4M.cs8");
        assert_eq!((h.centre, h.rate), (Some(315_000_000), Some(2_400_000)));
        assert_eq!(parse_name_hints("capture.cs8"), NameHints::default());
        let h = parse_name_hints("hcs362-pwm-button2-868.3M_1000k.cu8");
        assert_eq!((h.centre, h.rate), (Some(868_300_000), Some(1_000_000)));
        // A unit-bearing token wins over a bare 10-digit field whatever the order (rtl_433_tests
        // names like Doitrand's and GM TPMS's; the bare number used to beat the real rate/freq).
        let h = parse_name_hints("doitrand_0001001010_433.92M_250k.cu8");
        assert_eq!((h.centre, h.rate), (Some(433_920_000), Some(250_000)));
        let h = parse_name_hints("gm_1111111111_315M_1000k.cu8");
        assert_eq!((h.centre, h.rate), (Some(315_000_000), Some(1_000_000)));
        // With no unit-bearing token, bare numbers still fill both (gqrx order: freq then rate).
        let h = parse_name_hints("gqrx_433920000_2000000.raw");
        assert_eq!((h.centre, h.rate), (Some(433_920_000), Some(2_000_000)));
    }

    #[test]
    fn frequency_arguments_take_any_unit() {
        // Any unit case, spaces, Hz / kHz / GHz; a bare number is MHz below 10 000.
        for s in ["433.92MHz", "433.92mhz", "433.92 MHz", " 433.92 mhz ", "433.92m", "433920000Hz", "433920 kHz", "433920K", "0.43392GHz"] {
            assert_eq!(parse_frequency_arg(s), Some(433_920_000), "{s}");
        }
        assert_eq!(parse_frequency_arg("315"), Some(315_000_000));
        assert_eq!(parse_frequency_arg("868350000"), Some(868_350_000));
        assert_eq!(parse_frequency_arg("4.29GHz"), Some(4_290_000_000));
        // Units mean what they say ("433.92Hz" is 433.92 Hz); out of range (9999 MHz, 4.3 GHz no
        // longer fits a u32 in Hz) or junk is None.
        // Two numbers are no frequency ("433.92 315" was read as 433.92315 MHz).
        for s in ["433.92Hz", "5", "5M", "9999", "4.3GHz", "", "MHz", "433.92 MHz MHz", "-433.92", "NaN", "inf", "433,92", "433.92 315", "433 920 000"] {
            assert_eq!(parse_frequency_arg(s), None, "{s}");
        }
    }

    #[test]
    fn arguments() {
        assert_eq!(parse_frequency_arg("433.92"), Some(433_920_000));
        assert_eq!(parse_frequency_arg("433920000"), Some(433_920_000));
        assert_eq!(parse_frequency_arg("433.92M"), Some(433_920_000));
        assert_eq!(parse_frequency_arg("x"), None);
        assert_eq!(parse_rate_arg("2M"), Some(2_000_000));
        assert_eq!(parse_rate_arg("2.4"), Some(2_400_000));
        assert_eq!(parse_rate_arg("2048k"), Some(2_048_000));
        assert_eq!(parse_rate_arg("250000"), Some(250_000));
        assert_eq!(parse_rate_arg("2e6"), Some(2_000_000));
        assert_eq!(parse_rate_arg("fast"), None);
    }

    #[test]
    fn spec_resolution() {
        let s = IqFileSpec::resolve(PathBuf::from("kat_433670000Hz_2000000sps_rx433920000Hz_x.cs8"), None, None, 315_000_000).unwrap();
        assert_eq!((s.centre_hz, s.target_hz, s.sample_rate), (433_670_000, 433_920_000, 2_000_000));
        // An explicit centre keeps the recorded target offset.
        let s = IqFileSpec::resolve(PathBuf::from("kat_433670000Hz_2000000sps_rx433920000Hz_x.cs8"), Some(433_680_000), None, 0).unwrap();
        assert_eq!(s.target_hz, 433_930_000);
        let s = IqFileSpec::resolve(PathBuf::from("fob.cu8"), None, Some(2_048_000), 868_350_000).unwrap();
        assert_eq!((s.format, s.centre_hz, s.target_hz, s.sample_rate), (IqFormat::Cu8, 868_350_000, 868_350_000, 2_048_000));
        assert!(IqFileSpec::resolve(PathBuf::from("fob.sub"), None, None, 0).is_err());
    }

    /// A PortaPack capture: `.C8` / `.C16` with the `.TXT` its Capture app writes beside it.
    #[test]
    fn portapack_captures() {
        // Mayhem's file, with the lines it adds when it has a position.
        let text = "center_frequency=433650000\nsample_rate=1000000\nlatitude=1.2345678\nlongitude=2.3456789\n";
        assert_eq!(parse_sidecar(text), NameHints { centre: Some(433_650_000), rate: Some(1_000_000), target: None, latitude: Some(1.2345678), longitude: Some(2.3456789) });
        assert_eq!(parse_sidecar("sample_rate = 500000 \r\n"), NameHints { centre: None, rate: Some(500_000), target: None, latitude: None, longitude: None });
        for junk in ["", "notes about this fob", "center_frequency=\nsample_rate=0\n", "sample_rate=fast", "sample_rate=-5"] {
            assert_eq!(parse_sidecar(junk), NameHints::default(), "{junk:?}");
        }
        // Saved again by an editor (a byte-order mark first); a centre no radio tunes is ignored.
        let bom = "\u{feff}center_frequency=433650000\r\nsample_rate=1000000\r\n";
        assert_eq!(parse_sidecar(bom), NameHints { centre: Some(433_650_000), rate: Some(1_000_000), target: None, latitude: None, longitude: None });
        assert_eq!(parse_sidecar("center_frequency=1\nsample_rate=1000000\n"), NameHints { centre: None, rate: Some(1_000_000), target: None, latitude: None, longitude: None });

        let dir = std::env::temp_dir().join(format!("kat-portapack-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        // No sidecar: the formats alone, the name's hints and the defaults as for any recording.
        let s = IqFileSpec::resolve(dir.join("BBD_0001.C16"), None, None, 315_000_000).unwrap();
        assert_eq!((s.format, s.centre_hz, s.sample_rate), (IqFormat::Cs16, 315_000_000, DEFAULT_FILE_RATE));
        let s = IqFileSpec::resolve(dir.join("fob_433.92M_250k.c8"), None, None, 0).unwrap();
        assert_eq!((s.format, s.centre_hz, s.sample_rate), (IqFormat::Cs8, 433_920_000, 250_000));
        // With it: the sidecar wins over the name, the command over both.
        std::fs::write(dir.join("BBD_0001.TXT"), "center_frequency=433650000\nsample_rate=1000000\n").unwrap();
        let s = IqFileSpec::resolve(dir.join("BBD_0001.C16"), None, None, 315_000_000).unwrap();
        assert_eq!((s.centre_hz, s.target_hz, s.sample_rate), (433_650_000, 433_650_000, 1_000_000));
        let s = IqFileSpec::resolve(dir.join("BBD_0001.C16"), Some(433_920_000), Some(500_000), 0).unwrap();
        assert_eq!((s.centre_hz, s.sample_rate), (433_920_000, 500_000));
        std::fs::write(dir.join("fob_433.92M_250k.txt"), "sample_rate=2000000\n").unwrap();
        let s = IqFileSpec::resolve(dir.join("fob_433.92M_250k.c8"), None, None, 0).unwrap();
        assert_eq!((s.centre_hz, s.sample_rate), (433_920_000, 2_000_000), "lower-case .txt; the name's frequency stays");
        // A rate the pipeline cannot decode is refused as for any file, too low or too high.
        std::fs::write(dir.join("slow.TXT"), "center_frequency=433920000\nsample_rate=100000\n").unwrap();
        assert!(IqFileSpec::resolve(dir.join("slow.C16"), None, None, 0).is_err());
        std::fs::write(dir.join("huge.TXT"), "center_frequency=433920000\nsample_rate=4000000000\n").unwrap();
        assert!(IqFileSpec::resolve(dir.join("huge.C16"), None, None, 0).is_err());
        // A sidecar that is not UTF-8 (or cut inside a character) still gives its numbers.
        std::fs::write(dir.join("latin.TXT"), b"center_frequency=433650000\nsample_rate=1000000\nnote=caf\xe9\n").unwrap();
        let s = IqFileSpec::resolve(dir.join("latin.C8"), None, None, 0).unwrap();
        assert_eq!((s.centre_hz, s.sample_rate), (433_650_000, 1_000_000));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
