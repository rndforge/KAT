//! rtl_433 as a separate program: KAT hands it one capture as pulse data on stdin ([super::ook])
//! and reads the messages its decoders print, one JSON object per line on stdout.
//!
//! [Rtl433::open] checks a program before KAT relies on it: its version must be at least
//! [MIN_VERSION], and it must decode a known sensor message (the self-test). The self-test is
//! there because rtl_433 fails quietly: input it cannot read (a wrong format, a missing file)
//! gives no message and exit status 0, the same as a capture no decoder knows. So a working
//! rtl_433 is proven once, and after that a run that fails, does not end within its timeout or
//! prints a line that is no message is an error, never "no message".
//!
//! Each [Rtl433::decode] starts its own rtl_433 (a few ms), so its messages belong to one capture
//! without any bookkeeping.

use std::fmt;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::ook::to_ook;
use crate::capture::StoredLevelDuration;

/// The oldest rtl_433 KAT runs: releases up to 25.02 have CVE-2025-34450 (in `parse_rfraw()`), and
/// [super::ook] follows 25.12's pulse-data reader and package rules.
pub const MIN_VERSION: Version = Version { year: 25, month: 12 };

/// How [Rtl433::decode] runs rtl_433:
/// - `-c null`: no rtl_433.conf (a user's default one could add decoders or outputs);
/// - `-r ook:-`: pulse data on stdin;
/// - `-s 1000k`: one sample per µs, so the pulse data is not rounded;
/// - `-F json`: each message as one JSON object per line on stdout;
/// - `-M time:off`: no time in the messages (pulse data has none of its own);
/// - `-M protocol`: the decoder's number in each message.
const DECODE_ARGS: &[&str] =
    &["-c", "null", "-r", "ook:-", "-s", "1000k", "-F", "json", "-M", "time:off", "-M", "protocol"];
/// `-V`: print the version banner on stderr and exit (`-c null` as above).
const VERSION_ARGS: &[&str] = &["-c", "null", "-V"];
/// How long one run of rtl_433 may take; a capture needs a few ms.
const TIMEOUT: Duration = Duration::from_secs(10);
/// How often a running rtl_433 is checked for its end.
const POLL_INTERVAL: Duration = Duration::from_millis(2);
/// The most one run may print on stdout, and on stderr: a capture's messages take a few KB (3000
/// real messages took 0.5 MB), so more means the program is not rtl_433 or is broken.
const MAX_OUTPUT_BYTES: u64 = 16 << 20;

/// The self-test message: the example payload in rtl_433's inFactory-TH decoder
/// (src/devices/infactory.c, `0f 30 5c e7 61`), 40 bits with a valid CRC: id 15, channel 1.
const SELF_TEST_BITS: u64 = 0x0f_30_5c_e7_61;
const SELF_TEST_BIT_COUNT: u32 = 40;
const SELF_TEST_MODEL: &str = "inFactory-TH";
const SELF_TEST_ID: u64 = 15;
/// inFactory-TH timing: 500 µs pulses, a 2000 µs gap after one is a 0, a 4000 µs gap a 1.
const SELF_TEST_PULSE_US: u32 = 500;
const SELF_TEST_ZERO_GAP_US: u32 = 2000;
const SELF_TEST_ONE_GAP_US: u32 = 4000;
const SELF_TEST_FREQ_HZ: u32 = 433_920_000;

/// An rtl_433 release, `25.12` (year and month).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Version {
    pub year: u16,
    pub month: u16,
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{:02}", self.year, self.month)
    }
}

/// One message rtl_433 decoded. A capture keeps its messages in the session file.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Message {
    /// The decoder's number (rtl_433's `-R`), e.g. 91 for inFactory-TH.
    pub protocol: u16,
    /// The device model, e.g. `inFactory-TH`.
    pub model: String,
    /// The message's other fields as rtl_433 printed them (id, channel, readings, `mic`, ...).
    pub fields: Map<String, Value>,
    /// Decoded from the capture's pulses with their levels swapped ([super::ook::to_ook_inverted]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub inverted: bool,
}

/// An rtl_433 program that passed [Rtl433::open]'s checks.
#[derive(Debug, Clone)]
pub struct Rtl433 {
    program: PathBuf,
    version: Version,
    timeout: Duration,
}

impl Rtl433 {
    /// Check `program` (a path, or a name such as `rtl_433` looked up in PATH): its version must
    /// be at least [MIN_VERSION], and it must decode the self-test message from pulse data.
    /// `program` is rtl_433 itself or a script that ends when its rtl_433 ends: once the script
    /// has ended, a run waits for its pipes to close. (A run past its timeout is stopped with
    /// everything it started, on Unix.)
    pub fn open(program: &Path) -> Result<Self> {
        Self::open_with_timeout(program, TIMEOUT)
    }

    fn open_with_timeout(program: &Path, timeout: Duration) -> Result<Self> {
        let name = program.display();
        let banner = run(program, VERSION_ARGS, "", timeout)?.stderr;
        let version = parse_version(&banner).with_context(|| format!("{name} -V"))?;
        if version < MIN_VERSION {
            bail!("{name} is rtl_433 {version}; KAT needs {MIN_VERSION} or newer");
        }
        let rtl433 = Self { program: program.to_path_buf(), version, timeout };
        rtl433.self_test()?;
        Ok(rtl433)
    }

    pub fn version(&self) -> Version {
        self.version
    }

    /// The messages rtl_433 decodes from `ook`, pulse data as [to_ook] writes it; none when no
    /// decoder knows the signal.
    pub fn decode(&self, ook: &str) -> Result<Vec<Message>> {
        let output = run(&self.program, DECODE_ARGS, ook, self.timeout)?;
        parse_messages(&output.stdout).with_context(|| self.program.display().to_string())
    }

    fn self_test(&self) -> Result<()> {
        let name = self.program.display();
        let ook = to_ook(&self_test_pairs(), SELF_TEST_FREQ_HZ);
        let messages = self.decode(&ook).with_context(|| format!("{name} self-test"))?;
        let id = Value::from(SELF_TEST_ID);
        if !messages.iter().any(|m| m.model == SELF_TEST_MODEL && m.fields.get("id") == Some(&id)) {
            bail!(
                "{name} failed its self-test: it did not decode a known {SELF_TEST_MODEL} message \
                 from pulse data on stdin ({} other message(s))",
                messages.len()
            );
        }
        Ok(())
    }
}

/// The self-test message as a capture's pairs: a pulse and a gap per bit, then a closing pulse.
fn self_test_pairs() -> Vec<StoredLevelDuration> {
    let pulse = StoredLevelDuration { level: true, duration_us: SELF_TEST_PULSE_US };
    let mut pairs = Vec::new();
    for bit in (0..SELF_TEST_BIT_COUNT).rev() {
        let one = (SELF_TEST_BITS >> bit) & 1 == 1;
        let gap_us = if one { SELF_TEST_ONE_GAP_US } else { SELF_TEST_ZERO_GAP_US };
        pairs.push(pulse);
        pairs.push(StoredLevelDuration { level: false, duration_us: gap_us });
    }
    pairs.push(pulse);
    pairs
}

/// The version in rtl_433's banner: `rtl_433 version 25.12 (2025-12-12) inputs ...` for a
/// release, `rtl_433 version 25.12-14-gabcdef0 branch master at ...` for a Git build.
fn parse_version(banner: &str) -> Result<Version> {
    let stated = banner
        .lines()
        .find_map(|line| line.trim().strip_prefix("rtl_433 version "))
        .with_context(|| format!("rtl_433 does not state its version: {:?}", banner.trim()))?;
    let number = stated.split_whitespace().next().unwrap_or_default();
    let version = number.split_once('.').and_then(|(year, rest)| {
        let month_end = rest.find(|c: char| !c.is_ascii_digit()).unwrap_or(rest.len());
        Some(Version { year: year.parse().ok()?, month: rest[..month_end].parse().ok()? })
    });
    version.with_context(|| format!("rtl_433 version {number:?} is not a release number like 25.12"))
}

/// The messages in rtl_433's stdout (`-F json`: one JSON object per line).
fn parse_messages(stdout: &str) -> Result<Vec<Message>> {
    stdout.lines().filter(|line| !line.trim().is_empty()).map(parse_message).collect()
}

fn parse_message(line: &str) -> Result<Message> {
    let value: Value =
        serde_json::from_str(line).with_context(|| format!("rtl_433 printed a line that is no JSON: {line}"))?;
    let Value::Object(mut fields) = value else {
        bail!("rtl_433 printed JSON that is no message: {line}");
    };
    let Some(Value::String(model)) = fields.remove("model") else {
        bail!("rtl_433 printed a message without its model: {line}");
    };
    let protocol = fields
        .remove("protocol")
        .and_then(|p| p.as_u64())
        .and_then(|p| u16::try_from(p).ok())
        .with_context(|| format!("rtl_433 printed a message without its protocol number: {line}"))?;
    Ok(Message { protocol, model, fields, inverted: false })
}

/// What a finished run printed.
struct Output {
    stdout: String,
    stderr: String,
}

/// Run `program args` with `input` on stdin, wait for its end (at most `timeout`; then it is
/// stopped, see [stop]) and return what it printed. stdin, stdout and stderr are served by
/// threads of their own, so neither side blocks on a full pipe. Err: it did not start, printed
/// more than [MAX_OUTPUT_BYTES] on stdout or stderr, did not end in time, exited unsuccessfully
/// ([stderr_cause] in the message), or closed its stdin before taking all of `input` (noticed
/// only while the write was still running; the self-test is what proves rtl_433 reads it).
fn run(program: &Path, args: &[&str], input: &str, timeout: Duration) -> Result<Output> {
    let name = program.display();
    let mut command = Command::new(program);
    command.args(args).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
    // A process group of its own, so that stopping it stops what it started too (see stop).
    #[cfg(unix)]
    std::os::unix::process::CommandExt::process_group(&mut command, 0);
    let mut child = command.spawn().with_context(|| format!("could not start {name}"))?;
    let pipes = (child.stdin.take(), child.stdout.take(), child.stderr.take());
    let (Some(mut stdin), Some(mut stdout), Some(mut stderr)) = pipes else {
        stop(&mut child);
        bail!("{name} started without its stdin, stdout and stderr");
    };
    let (status, written, stdout, stderr) = std::thread::scope(|scope| {
        // Writing all, then dropping stdin, closes it: rtl_433 reads to its end.
        let writer = scope.spawn(move || stdin.write_all(input.as_bytes()));
        let out = scope.spawn(move || read_limited(&mut stdout));
        let err = scope.spawn(move || read_limited(&mut stderr));
        // The pipes close when the program ends or is stopped, so the threads end after this.
        let status = wait(&mut child, timeout);
        (status, writer.join(), out.join(), err.join())
    });
    let (Ok(written), Ok(stdout), Ok(stderr)) = (written, stdout, stderr) else {
        bail!("{name}: a thread serving its pipes panicked");
    };
    let stdout = stdout.with_context(|| format!("could not read the stdout of {name}"))?;
    let stderr = stderr.with_context(|| format!("could not read the stderr of {name}"))?;
    let status = status.with_context(|| name.to_string())?;
    if !status.success() {
        bail!("{name} exited with {status}: {}", stderr_cause(&stderr));
    }
    written.with_context(|| format!("{name} did not read all its input"))?;
    Ok(Output { stdout, stderr })
}

/// All of `pipe` as text, at most [MAX_OUTPUT_BYTES]. More is an error, and is read on to the
/// end and dropped, so the program is not left blocked on a full pipe until its timeout. Bytes
/// that are no UTF-8 become U+FFFD (rtl_433 prints device strings as it decoded them).
fn read_limited(pipe: &mut impl Read) -> io::Result<String> {
    let mut bytes = Vec::new();
    pipe.by_ref().take(MAX_OUTPUT_BYTES + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_OUTPUT_BYTES {
        io::copy(pipe, &mut io::sink())?;
        return Err(io::Error::other(format!("it printed more than {} MiB", MAX_OUTPUT_BYTES >> 20)));
    }
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

/// What a failed run said on stderr, without the lines rtl_433 prints in every run (its banner,
/// and a hint that its messages need `-F log`).
fn stderr_cause(stderr: &str) -> String {
    let said: Vec<&str> = stderr
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .filter(|line| !line.starts_with("rtl_433 version ") && !line.starts_with("Use \"-F log\""))
        .collect();
    if said.is_empty() {
        "nothing on stderr (rtl_433 prints its errors only with -F log)".to_string()
    } else {
        said.join("; ")
    }
}

/// Wait for `child` to end, at most `timeout`; a child still running then is stopped.
fn wait(child: &mut Child, timeout: Duration) -> Result<ExitStatus> {
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return Ok(status),
            Ok(None) if Instant::now() >= deadline => {
                stop(child);
                bail!("did not finish within {} ms; stopped", timeout.as_millis());
            }
            Ok(None) => std::thread::sleep(POLL_INTERVAL),
            Err(e) => {
                stop(child);
                return Err(e).context("could not wait for it to finish");
            }
        }
    }
}

/// Kill and reap `child`, which has not been reaped yet; on Unix with every process of its group.
/// When `program` is a script that runs rtl_433 without `exec`, that rtl_433 holds the pipes, and
/// the threads serving them would wait for it. Errors are ignored: stop runs on an error path
/// that reports an error of its own, and a kill that fails finds the process ended already.
fn stop(child: &mut Child) {
    #[cfg(unix)]
    if let Ok(group) = libc::pid_t::try_from(child.id()) {
        // SAFETY: kill(2) takes two integers and touches no memory. The child is not reaped yet
        // (wait below reaps it; KAT does not ignore SIGCHLD, which would reap it early), so its
        // pid, since process_group(0) also its group's id, cannot name another process group.
        unsafe { libc::kill(-group, libc::SIGKILL) };
    }
    let _ = child.kill();
    let _ = child.wait();
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A file in testdata/rtl433/.
    fn testdata(name: &str) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("testdata/rtl433").join(name)
    }

    fn read_testdata(name: &str) -> String {
        std::fs::read_to_string(testdata(name)).expect("testdata file")
    }

    #[test]
    fn reads_the_version_of_a_release() {
        let banner = "rtl_433 version 25.12 (2025-12-12) inputs file rtl_tcp\n";
        assert_eq!(parse_version(banner).unwrap(), Version { year: 25, month: 12 });
    }

    #[test]
    fn reads_the_version_of_a_git_build() {
        let banner = "rtl_433 version 26.02-7-gabcdef0 branch master at 202602101200 inputs file rtl_tcp\n";
        assert_eq!(parse_version(banner).unwrap(), Version { year: 26, month: 2 });
    }

    #[test]
    fn rejects_a_banner_without_a_version() {
        assert!(parse_version("rtl_433 inputs file rtl_tcp\n").is_err());
        assert!(parse_version("").is_err());
        assert!(parse_version("rtl_433 version unknown inputs file rtl_tcp\n").is_err());
    }

    #[test]
    fn orders_versions_by_year_then_month() {
        assert!(Version { year: 25, month: 2 } < MIN_VERSION);
        assert!(Version { year: 26, month: 1 } > MIN_VERSION);
    }

    #[test]
    fn writes_a_version_with_a_two_digit_month() {
        assert_eq!(Version { year: 26, month: 1 }.to_string(), "26.01");
    }

    #[test]
    fn parses_the_messages_rtl_433_printed() {
        let messages = parse_messages(&read_testdata("selftest.jsonl")).unwrap();
        assert_eq!(messages.len(), 1);
        let m = &messages[0];
        assert_eq!((m.protocol, m.model.as_str()), (91, "inFactory-TH"));
        assert_eq!(m.fields.get("id"), Some(&Value::from(15)));
        assert_eq!(m.fields.get("mic"), Some(&Value::from("CRC")));
        assert!(!m.fields.contains_key("model") && !m.fields.contains_key("protocol"));
    }

    #[test]
    fn no_output_is_no_message() {
        assert!(parse_messages("").unwrap().is_empty());
        assert!(parse_messages("\n\n").unwrap().is_empty());
    }

    #[test]
    fn rejects_lines_that_are_no_message() {
        assert!(parse_messages("Input: Test mode active.\n").is_err());
        assert!(parse_messages("[1, 2]\n").is_err());
        assert!(parse_messages("{\"protocol\" : 91, \"id\" : 15}\n").is_err());
        assert!(parse_messages("{\"model\" : \"inFactory-TH\", \"id\" : 15}\n").is_err());
        assert!(parse_messages("{\"protocol\" : 70000, \"model\" : \"inFactory-TH\"}\n").is_err());
    }

    #[test]
    fn the_self_test_input_is_the_pulse_data_rtl_433_was_checked_with() {
        let ook = to_ook(&self_test_pairs(), SELF_TEST_FREQ_HZ);
        assert_eq!(ook, read_testdata("selftest.ook"));
    }

    #[test]
    fn reads_output_as_text_and_replaces_bytes_that_are_no_utf8() {
        let text = read_limited(&mut &b"{\"id\" : \"a\xffb\"}\n"[..]).unwrap();
        assert_eq!(text, "{\"id\" : \"a\u{FFFD}b\"}\n");
    }

    #[test]
    fn reads_output_up_to_the_limit() {
        let text = read_limited(&mut io::repeat(b'x').take(MAX_OUTPUT_BYTES)).unwrap();
        assert_eq!(text.len() as u64, MAX_OUTPUT_BYTES);
    }

    #[test]
    fn output_over_the_limit_is_an_error_and_is_read_to_its_end() {
        let mut pipe = io::repeat(b'x').take(MAX_OUTPUT_BYTES + 100);
        let err = read_limited(&mut pipe).unwrap_err();
        assert!(err.to_string().contains("more than 16 MiB"), "{err}");
        assert_eq!(pipe.limit(), 0, "the rest was not read");
    }

    #[test]
    fn a_failure_cause_leaves_out_what_rtl_433_prints_in_every_run() {
        let stderr = "rtl_433 version 25.12 (2025-12-12) inputs file rtl_tcp\nUse \"-F log\" if you want any messages, warnings, and errors in the console.\nfake failure\n";
        assert_eq!(stderr_cause(stderr), "fake failure");
    }

    #[test]
    fn a_failure_without_a_cause_says_where_rtl_433_prints_errors() {
        let stderr = "rtl_433 version 25.12 (2025-12-12) inputs file rtl_tcp\nUse \"-F log\" if you want any messages, warnings, and errors in the console.\n";
        assert!(stderr_cause(stderr).contains("only with -F log"));
    }

    #[test]
    fn a_missing_program_is_an_error() {
        let err = Rtl433::open(&testdata("no-such-program")).unwrap_err();
        assert!(format!("{err:#}").contains("could not start"), "{err:#}");
    }

    #[cfg(unix)]
    mod program {
        use super::*;

        #[test]
        fn opens_a_working_rtl_433_and_decodes_with_it() {
            let rtl433 = Rtl433::open(&testdata("fake-rtl_433-ok")).unwrap();
            assert_eq!(rtl433.version(), MIN_VERSION);
            let messages = rtl433.decode(&read_testdata("selftest.ook")).unwrap();
            assert_eq!(messages, parse_messages(&read_testdata("selftest.jsonl")).unwrap());
        }

        #[test]
        fn serves_stdin_and_stdout_beyond_their_pipe_buffers() {
            // The fake prints about 160 KB before it reads the 1 MB input.
            let rtl433 = Rtl433::open(&testdata("fake-rtl_433-chatty")).unwrap();
            let ook = read_testdata("selftest.ook").repeat(10_000);
            assert!(ook.len() > 1 << 20);
            assert_eq!(rtl433.decode(&ook).unwrap().len(), 1000);
        }

        #[test]
        fn an_old_version_is_an_error() {
            let err = Rtl433::open(&testdata("fake-rtl_433-old")).unwrap_err();
            assert!(format!("{err:#}").contains("is rtl_433 21.12; KAT needs 25.12"), "{err:#}");
        }

        #[test]
        fn a_program_that_decodes_nothing_fails_the_self_test() {
            let err = Rtl433::open(&testdata("fake-rtl_433-silent")).unwrap_err();
            assert!(format!("{err:#}").contains("failed its self-test"), "{err:#}");
        }

        #[test]
        fn a_failed_run_is_an_error_with_its_cause() {
            let err = Rtl433::open(&testdata("fake-rtl_433-fails")).unwrap_err();
            let text = format!("{err:#}");
            assert!(text.contains("exited with exit status: 3: fake failure"), "{text}");
        }

        #[test]
        fn a_program_that_does_not_read_its_input_is_an_error() {
            let input = read_testdata("selftest.ook").repeat(10_000);
            let program = testdata("fake-rtl_433-ignores-input");
            let err = run(&program, DECODE_ARGS, &input, TIMEOUT).err().expect("an error");
            assert!(format!("{err:#}").contains("did not read all its input"), "{err:#}");
        }

        #[test]
        fn a_run_past_its_timeout_is_stopped_and_an_error() {
            let timeout = Duration::from_millis(300);
            let started = Instant::now();
            let err = Rtl433::open_with_timeout(&testdata("fake-rtl_433-hangs"), timeout).unwrap_err();
            assert!(format!("{err:#}").contains("did not finish within 300 ms"), "{err:#}");
            assert!(started.elapsed() < Duration::from_secs(10));
        }

        #[test]
        fn a_script_past_its_timeout_is_stopped_with_what_it_started() {
            // Without the process group, the script's sleep would hold the pipes for 60 s.
            let timeout = Duration::from_millis(300);
            let started = Instant::now();
            let err = Rtl433::open_with_timeout(&testdata("fake-rtl_433-wraps"), timeout).unwrap_err();
            assert!(format!("{err:#}").contains("did not finish within 300 ms"), "{err:#}");
            assert!(started.elapsed() < Duration::from_secs(10));
        }
    }
}
