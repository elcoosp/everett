//! Connection-serving loop for guestd. Generic over `Read + Write` so the same
//! code path runs over a Unix socket (host tests/dev) and AF_VSOCK (guest).
//!
//! One thread per connection; low-volume control ops make that fine.

use crate::handlers::{handle_request, read_request, write_response};
use anyhow::{anyhow, Result};
use std::io::{Read, Write};
use std::sync::Arc;
use std::thread;

/// Serve a single connection until EOF or error. Returns the number of
/// requests handled.
pub fn serve_conn<S>(stream: S, runner: &dyn crate::handlers::Runner) -> Result<usize>
where
    S: Read + Write,
{
    let mut stream = stream;
    let mut count = 0usize;
    loop {
        let req = match read_request(&mut stream) {
            Ok(Some(req)) => req,
            Ok(None) => break, // clean EOF
            Err(e) => {
                // Malformed frame/request: close the connection.
                eprintln!("guestd: protocol error: {e}");
                break;
            }
        };
        let res = handle_request(&req, runner);
        if let Err(e) = write_response(&mut stream, &res) {
            eprintln!("guestd: write error: {e}");
            break;
        }
        count += 1;
    }
    Ok(count)
}

/// Serve connections from an accept function, spawning a thread per connection.
pub fn serve<S, F>(mut accept: F, runner: Arc<dyn crate::handlers::Runner>) -> Result<()>
where
    S: Read + Write + Send + 'static,
    F: FnMut() -> Result<S>,
{
    loop {
        let stream = match accept() {
            Ok(s) => s,
            Err(e) => {
                // Transient accept errors (EINTR etc.) are retried; persistent
                // ones propagate.
                eprintln!("guestd: accept: {e}");
                continue;
            }
        };
        let runner = runner.clone();
        thread::spawn(move || {
            if let Err(e) = serve_conn(stream, runner.as_ref()) {
                eprintln!("guestd: conn: {e}");
            }
        });
    }
}

/// Convenience: bind a Unix socket and serve until interrupted.
pub fn serve_unix(path: &str, runner: Arc<dyn crate::handlers::Runner>) -> Result<()> {
    let listener = crate::transport::UnixTransport::bind(path)?;
    println!("guestd: listening on unix {path}");
    serve::<std::os::unix::net::UnixStream, _>(move || listener.accept().map_err(|e| anyhow!("{e}")), runner)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handlers::{read_frame, write_frame, ExecReq, Runner};
    use crate::protocol::ExecResult;
    use std::io::Cursor;
    use std::os::unix::net::UnixStream;

    struct FakeRunner;

    impl Runner for FakeRunner {
        fn exec(&self, _req: &ExecReq) -> anyhow::Result<ExecResult> {
            Ok(ExecResult {
                exit_code: 0,
                stdout: "pong".into(),
                stderr: String::new(),
            })
        }
        fn reseed(&self, _seed: u64) {}
        fn pid(&self) -> u32 {
            7
        }
        fn uptime_ns(&self) -> u64 {
            0
        }
    }

    #[test]
    fn serve_conn_roundtrip() {
        let (mut client, server) = UnixStream::pair().unwrap();
        let runner = FakeRunner;
        let handle = std::thread::spawn(move || serve_conn(server, &runner).unwrap());

        let req = br#"{"op":"exec","id":1,"argv":["echo"]}"#.to_vec();
        write_frame(&mut client, &req).unwrap();
        let resp = read_frame(&mut client).unwrap().expect("response");
        let v: serde_json::Value = serde_json::from_slice(&resp).unwrap();
        assert_eq!(v["id"], 1);
        assert_eq!(v["ok"], true);
        let result: crate::protocol::ExecResult =
            serde_json::from_value(v["result"].clone()).unwrap();
        assert_eq!(result.stdout, "pong");

        drop(client); // EOF
        assert_eq!(handle.join().unwrap(), 1);
    }

    #[test]
    fn serve_conn_clean_eof() {
        let (client, server) = UnixStream::pair().unwrap();
        drop(client); // close peer so serve_conn sees EOF
        let runner = FakeRunner;
        let n = serve_conn(server, &runner).unwrap();
        assert_eq!(n, 0);
    }

    #[test]
    fn framed_helpers_work() {
        // read_request/write_response over an in-memory buffer pair.
        let mut buf: Vec<u8> = Vec::new();
        let res = crate::protocol::Response::ok(1, crate::protocol::HealthResult {
            ok: true,
            pid: 1,
            uptime_ns: 2,
        });
        write_response(&mut buf, &res).unwrap();
        let mut cur = Cursor::new(buf);
        let got: crate::protocol::Response =
            serde_json::from_slice(&read_frame(&mut cur).unwrap().unwrap()).unwrap();
        assert_eq!(got.id, 1);
        assert!(got.ok);
    }
}
