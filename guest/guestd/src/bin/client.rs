//! guestd-client: minimal host-side client for guestd (Unix socket or AF_VSOCK).
//!
//! usage: guestd-client --unix PATH '<json request>'
//!        guestd-client --vsock CID PORT '<json request>'

use anyhow::{anyhow, Result};
use guestd::handlers::{read_frame, write_frame};
use guestd::transport::vsock_addr;
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::net::UnixStream;

const AF_VSOCK: libc::c_int = 40;
const SOCK_STREAM: libc::c_int = 1;

fn vsock_connect(cid: u32, port: u32) -> Result<std::os::fd::OwnedFd> {
    let fd = unsafe { libc::socket(AF_VSOCK, SOCK_STREAM, 0) };
    if fd < 0 {
        return Err(anyhow!("vsock socket: {}", std::io::Error::last_os_error()));
    }
    let addr = vsock_addr(cid, port);
    let rc = unsafe {
        libc::connect(
            fd,
            &addr as *const _ as *const libc::sockaddr,
            std::mem::size_of::<libc::sockaddr_vm>() as libc::socklen_t,
        )
    };
    if rc != 0 {
        let e = std::io::Error::last_os_error();
        unsafe { libc::close(fd) };
        return Err(anyhow!("vsock connect: {e}"));
    }
    // SAFETY: fd is an owned, connected socket.
    Ok(unsafe { std::os::fd::OwnedFd::from_raw_fd(fd) })
}

struct FrameStream {
    fd: std::os::fd::OwnedFd,
}

impl std::io::Read for FrameStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = unsafe { libc::read(self.fd.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) };
        if n < 0 {
            Err(std::io::Error::last_os_error())
        } else {
            Ok(n as usize)
        }
    }
}

impl std::io::Write for FrameStream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = unsafe { libc::write(self.fd.as_raw_fd(), buf.as_ptr().cast(), buf.len()) };
        if n < 0 {
            Err(std::io::Error::last_os_error())
        } else {
            Ok(n as usize)
        }
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut unix: Option<String> = None;
    let mut vsock: Option<(u32, u32)> = None;
    let mut request: Option<String> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--unix" => {
                i += 1;
                unix = Some(args.get(i).ok_or_else(|| anyhow!("--unix needs a path"))?.clone());
            }
            "--vsock" => {
                i += 1;
                let cid: u32 = args.get(i).ok_or_else(|| anyhow!("--vsock needs a CID"))?.parse()?;
                i += 1;
                let port: u32 = args.get(i).ok_or_else(|| anyhow!("--vsock needs a port"))?.parse()?;
                vsock = Some((cid, port));
            }
            "-h" | "--help" => {
                println!("usage: guestd-client --unix PATH | --vsock CID PORT '<json request>'");
                return Ok(());
            }
            other if other.starts_with('-') => return Err(anyhow!("unknown flag: {other}")),
            other => request = Some(other.to_string()),
        }
        i += 1;
    }

    let request = request.ok_or_else(|| anyhow!("missing JSON request"))?;
    let bytes = request.as_bytes();

    match (unix, vsock) {
        (Some(path), None) => {
            let mut stream = UnixStream::connect(path)?;
            write_frame(&mut stream, bytes)?;
            let resp = read_frame(&mut stream)?
                .ok_or_else(|| anyhow!("closed by peer before response"))?;
            print!("{}", String::from_utf8_lossy(&resp));
            println!();
            Ok(())
        }
        (None, Some((cid, port))) => {
            let fd = vsock_connect(cid, port)?;
            let mut stream = FrameStream { fd };
            write_frame(&mut stream, bytes)?;
            let resp = read_frame(&mut stream)?
                .ok_or_else(|| anyhow!("closed by peer before response"))?;
            print!("{}", String::from_utf8_lossy(&resp));
            println!();
            Ok(())
        }
        _ => Err(anyhow!("specify exactly one of --unix PATH or --vsock CID PORT")),
    }
}
