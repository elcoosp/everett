//! Handler logic for guestd. Pure decision logic is separated from process
//! spawning via the `Runner` trait so handlers are unit-testable without a
//! real process.
//!
//! Operations: exec, health, reseed, clock.

use crate::protocol::{
    ClockAction, ClockResult, ExecResult, HealthResult, Request, Response, ReseedResult,
};
use anyhow::{anyhow, Result};
use std::io::{Read, Write};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

/// Exec request passed to a Runner.
pub struct ExecReq {
    pub argv: Vec<String>,
    pub env: std::collections::BTreeMap<String, String>,
    pub cwd: Option<String>,
    pub timeout_ms: Option<u64>,
}

/// Executes commands and exposes guest identity/health.
pub trait Runner: Send + Sync {
    fn exec(&self, req: &ExecReq) -> Result<ExecResult>;
    fn reseed(&self, seed: u64);
    fn pid(&self) -> u32;
    fn uptime_ns(&self) -> u64;
}

/// Production runner: spawns the process with a wall-clock timeout.
pub struct SystemRunner {
    started: Instant,
    pid: u32,
    reseed_seed: AtomicU64,
}

impl SystemRunner {
    pub fn new() -> Arc<Self> {
        Arc::new(SystemRunner {
            started: Instant::now(),
            pid: std::process::id(),
            reseed_seed: AtomicU64::new(0),
        })
    }
}

impl Runner for SystemRunner {
    fn exec(&self, req: &ExecReq) -> Result<ExecResult> {
        if req.argv.is_empty() {
            return Err(anyhow!("exec: empty argv"));
        }
        let mut cmd = std::process::Command::new(&req.argv[0]);
        cmd.args(&req.argv[1..]);
        cmd.stdin(Stdio::null());
        cmd.stdout(Stdio::piped());
        cmd.stderr(Stdio::piped());
        for (k, v) in &req.env {
            cmd.env(k, v);
        }
        if let Some(cwd) = &req.cwd {
            cmd.current_dir(cwd);
        }

        let timeout = req.timeout_ms.map(|ms| std::time::Duration::from_millis(ms));
        let mut child = cmd.spawn()?;
        let mut stdout = child.stdout.take().expect("stdout piped");
        let mut stderr = child.stderr.take().expect("stderr piped");
        let start = std::time::Instant::now();
        let out_handle = std::thread::spawn(move || {
            let mut v = Vec::new();
            let _ = stdout.read_to_end(&mut v);
            v
        });
        let err_handle = std::thread::spawn(move || {
            let mut v = Vec::new();
            let _ = stderr.read_to_end(&mut v);
            v
        });
        let status = loop {
            if let Some(st) = child.try_wait()? {
                break st;
            }
            if let Some(d) = timeout {
                if start.elapsed() >= d {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(anyhow!("exec: timeout after {:?}ms", req.timeout_ms));
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        };
        let out = out_handle.join().unwrap_or_default();
        let err = err_handle.join().unwrap_or_default();
        Ok(ExecResult {
            exit_code: status.code().unwrap_or(-1),
            stdout: String::from_utf8_lossy(&out).into_owned(),
            stderr: String::from_utf8_lossy(&err).into_owned(),
        })
    }

    fn reseed(&self, seed: u64) {
        self.reseed_seed.store(seed, Ordering::SeqCst);
        // v1 records the seed; forwarding it to child PRNGs is a later milestone.
        eprintln!("guestd: reseed seed={seed}");
    }

    fn pid(&self) -> u32 {
        self.pid
    }

    fn uptime_ns(&self) -> u64 {
        self.started.elapsed().as_nanos() as u64
    }
}

/// Dispatch a request to a response using the given runner.
pub fn handle_request(req: &Request, runner: &dyn Runner) -> Response {
    match req {
        Request::Exec {
            id,
            argv,
            env,
            cwd,
            timeout_ms,
        } => {
            let ereq = ExecReq {
                argv: argv.clone(),
                env: env.clone(),
                cwd: cwd.clone(),
                timeout_ms: *timeout_ms,
            };
            match runner.exec(&ereq) {
                Ok(r) => Response::ok(*id, r),
                Err(e) => Response::err(*id, format!("exec: {e}")),
            }
        }
        Request::Health { id } => Response::ok(
            *id,
            HealthResult {
                ok: true,
                pid: runner.pid(),
                uptime_ns: runner.uptime_ns(),
            },
        ),
        Request::Reseed { id, seed } => {
            runner.reseed(*seed);
            Response::ok(*id, ReseedResult { ok: true })
        }
        Request::Clock {
            id,
            action,
            value_ns,
        } => match action {
            ClockAction::Read => Response::ok(
                *id,
                ClockResult {
                    monotonic_ns: runner.uptime_ns(),
                },
            ),
            ClockAction::SetMonotonic => {
                let Some(v) = value_ns else {
                    return Response::err(*id, "clock set: missing value_ns");
                };
                let rc = unsafe { libc::clock_settime(libc::CLOCK_MONOTONIC, &to_timespec(*v)) };
                if rc == 0 {
                    Response::ok(*id, ClockResult { monotonic_ns: *v })
                } else {
                    Response::err(*id, format!("clock set: {}", std::io::Error::last_os_error()))
                }
            }
        },
    }
}

fn to_timespec(ns: u64) -> libc::timespec {
    libc::timespec {
        tv_sec: (ns / 1_000_000_000) as libc::time_t,
        tv_nsec: (ns % 1_000_000_000) as libc::c_long,
    }
}

// ---------------------------------------------------------------- framed IO

/// Max allowed frame payload (16 MiB), matching `protocol::MAX_FRAME`.
pub const MAX_FRAME: usize = 16 * 1024 * 1024;

pub fn read_frame<R: Read>(r: &mut R) -> std::io::Result<Option<Vec<u8>>> {
    let mut len_buf = [0u8; 4];
    match r.read_exact(&mut len_buf) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }
    let len = u32::from_le_bytes(len_buf) as usize;
    if len > MAX_FRAME {
        return Err(std::io::Error::other("frame too large"));
    }
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf)?;
    Ok(Some(buf))
}

pub fn write_frame<W: Write>(w: &mut W, bytes: &[u8]) -> std::io::Result<()> {
    if bytes.len() > MAX_FRAME {
        return Err(std::io::Error::other("frame too large"));
    }
    w.write_all(&(bytes.len() as u32).to_le_bytes())?;
    w.write_all(bytes)?;
    w.flush()
}

/// Read and decode one request. Returns None on clean EOF.
pub fn read_request<R: Read>(r: &mut R) -> std::io::Result<Option<Request>> {
    match read_frame(r)? {
        None => Ok(None),
        Some(bytes) => {
            let req: Request = serde_json::from_slice(&bytes)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
            Ok(Some(req))
        }
    }
}

/// Encode and write one response.
pub fn write_response<W: Write>(w: &mut W, res: &Response) -> std::io::Result<()> {
    let bytes = serde_json::to_vec(res).map_err(std::io::Error::other)?;
    write_frame(w, &bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;
    use std::sync::atomic::AtomicU64;

    struct FakeRunner {
        seed: AtomicU64,
    }

    impl Runner for FakeRunner {
        fn exec(&self, req: &ExecReq) -> Result<ExecResult> {
            if req.argv.first().map(String::as_str) == Some("fail") {
                return Err(anyhow!("boom"));
            }
            Ok(ExecResult {
                exit_code: 0,
                stdout: format!("ran {:?}", req.argv),
                stderr: String::new(),
            })
        }
        fn reseed(&self, seed: u64) {
            self.seed.store(seed, Ordering::SeqCst);
        }
        fn pid(&self) -> u32 {
            4242
        }
        fn uptime_ns(&self) -> u64 {
            12345
        }
    }

    fn runner() -> FakeRunner {
        FakeRunner {
            seed: AtomicU64::new(0),
        }
    }

    #[test]
    fn exec_success() {
        let r = runner();
        let res = handle_request(
            &Request::Exec {
                id: 1,
                argv: vec!["echo".into(), "hi".into()],
                env: Default::default(),
                cwd: None,
                timeout_ms: None,
            },
            &r,
        );
        assert!(res.ok);
        let out: ExecResult = serde_json::from_value(res.result.unwrap()).unwrap();
        assert_eq!(out.exit_code, 0);
        assert!(out.stdout.contains("echo"));
    }

    #[test]
    fn exec_error() {
        let r = runner();
        let res = handle_request(
            &Request::Exec {
                id: 2,
                argv: vec!["fail".into()],
                env: Default::default(),
                cwd: None,
                timeout_ms: None,
            },
            &r,
        );
        assert!(!res.ok);
        assert!(res.error.unwrap().contains("boom"));
    }

    #[test]
    fn health() {
        let r = runner();
        let res = handle_request(&Request::Health { id: 3 }, &r);
        assert!(res.ok);
        let h: HealthResult = serde_json::from_value(res.result.unwrap()).unwrap();
        assert_eq!(h.pid, 4242);
        assert_eq!(h.uptime_ns, 12345);
    }

    #[test]
    fn reseed() {
        let r = runner();
        let res = handle_request(&Request::Reseed { id: 4, seed: 99 }, &r);
        assert!(res.ok);
        assert_eq!(r.seed.load(Ordering::SeqCst), 99);
    }

    #[test]
    fn clock_read() {
        let r = runner();
        let res = handle_request(
            &Request::Clock {
                id: 5,
                action: ClockAction::Read,
                value_ns: None,
            },
            &r,
        );
        assert!(res.ok);
        let c: ClockResult = serde_json::from_value(res.result.unwrap()).unwrap();
        assert_eq!(c.monotonic_ns, 12345);
    }

    #[test]
    fn clock_set_missing_value() {
        let r = runner();
        let res = handle_request(
            &Request::Clock {
                id: 6,
                action: ClockAction::SetMonotonic,
                value_ns: None,
            },
            &r,
        );
        assert!(!res.ok);
        assert!(res.error.unwrap().contains("missing"));
    }

    #[test]
    fn frame_roundtrip() {
        let original = br#"{"op":"health","id":7}"#.to_vec();
        let mut buf: Vec<u8> = Vec::new();
        write_frame(&mut buf, &original).unwrap();
        let mut cur = Cursor::new(buf);
        let got = read_frame(&mut cur).unwrap().unwrap();
        assert_eq!(got, original);
        assert!(read_frame(&mut cur).unwrap().is_none());
    }

    #[test]
    fn frame_oversize_rejected() {
        let mut buf: Vec<u8> = Vec::new();
        buf.extend_from_slice(&(MAX_FRAME as u32 + 1).to_le_bytes());
        let mut cur = Cursor::new(buf);
        assert!(read_frame(&mut cur).is_err());
    }

    #[test]
    fn malformed_json_rejected() {
        let mut buf: Vec<u8> = Vec::new();
        write_frame(&mut buf, b"not json").unwrap();
        let mut cur = Cursor::new(buf);
        assert!(read_request(&mut cur).is_err());
    }
}
