//! guestd: the Everett guest agent.
//!
//! Listens on an AF_VSOCK port (guest side) or a Unix socket (host-side
//! tests/dev) and serves framed JSON requests: exec, health, reseed, clock.

use anyhow::{anyhow, Result};
use guestd::handlers;
use guestd::server;
use guestd::transport;
use std::sync::Arc;

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut unix: Option<String> = None;
    let mut vsock: Option<u32> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--unix" => {
                i += 1;
                unix = Some(args.get(i).ok_or_else(|| anyhow!("--unix needs a path"))?.clone());
            }
            "--vsock" => {
                i += 1;
                vsock = Some(args.get(i).ok_or_else(|| anyhow!("--vsock needs a port"))?.parse()?);
            }
            "-h" | "--help" => {
                println!("usage: guestd [--unix PATH | --vsock PORT]");
                return Ok(());
            }
            other => return Err(anyhow!("unknown argument: {other}")),
        }
        i += 1;
    }

    let runner: Arc<dyn handlers::Runner> = handlers::SystemRunner::new();

    match (unix, vsock) {
        (Some(path), None) => server::serve_unix(&path, runner),
        (None, Some(port)) => {
            let listener = transport::VsockListener::bind(port)?;
            println!("guestd: listening on vsock port {port}");
            server::serve::<transport::VsockStream, _>(move || listener.accept(), runner)
        }
        _ => Err(anyhow!("specify exactly one of --unix PATH or --vsock PORT")),
    }
}
