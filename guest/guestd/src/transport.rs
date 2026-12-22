//! Blocking transports for guestd (control daemon: low-volume, per-connection
//! threads are ideal). Supports a Unix socket (host-side tests/dev) and an
//! AF_VSOCK listener (guest side, libc).
//!
//! The connection handler (`server::serve_conn`) is generic over `Read + Write`,
//! so the same code path is exercised by the Unix integration test and the real
//! guest.

use anyhow::{anyhow, Result};
use std::io::{Read, Write};
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::net::{UnixListener, UnixStream};

// ---------------------------------------------------------------- unix

pub struct UnixTransport {
    listener: UnixListener,
}

impl UnixTransport {
    pub fn bind(path: &str) -> Result<Self> {
        let _ = std::fs::remove_file(path);
        let listener = UnixListener::bind(path).map_err(|e| anyhow!("bind {path}: {e}"))?;
        Ok(UnixTransport { listener })
    }

    pub fn accept(&self) -> Result<UnixStream> {
        let (stream, _) = self
            .listener
            .accept()
            .map_err(|e| anyhow!("unix accept: {e}"))?;
        Ok(stream)
    }
}

// ---------------------------------------------------------------- vsock

const AF_VSOCK: libc::c_int = 40;
const SOCK_STREAM: libc::c_int = 1;
const VMADDR_CID_ANY: u32 = 0xFFFF_FFFF;
const BACKLOG: i32 = 128;

pub fn vsock_addr(cid: u32, port: u32) -> libc::sockaddr_vm {
    #[cfg(target_os = "linux")]
    {
        libc::sockaddr_vm {
            svm_family: AF_VSOCK as libc::sa_family_t,
            svm_reserved1: 0,
            svm_port: port,
            svm_cid: cid,
            svm_zero: [0; 4],
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let mut a: libc::sockaddr_vm = unsafe { std::mem::zeroed() };
        a.svm_family = AF_VSOCK as libc::sa_family_t;
        a.svm_reserved1 = 0;
        a.svm_port = port;
        a.svm_cid = cid;
        a.svm_len = std::mem::size_of::<libc::sockaddr_vm>() as u8;
        a
    }
}

/// Listener on AF_VSOCK (guest side). Accepts in a loop; the caller spawns a
/// thread per connection into `serve_conn`.
pub struct VsockListener {
    fd: libc::c_int,
}

/// An accepted vsock stream: a plain owned fd implementing Read+Write so it
/// can be handed to the generic `server::serve_conn`.
pub struct VsockStream {
    fd: std::os::fd::OwnedFd,
}

impl VsockStream {
    fn from_raw(cfd: libc::c_int) -> Self {
        // SAFETY: cfd is an owned, valid socket descriptor.
        VsockStream {
            fd: unsafe { std::os::fd::OwnedFd::from_raw_fd(cfd) },
        }
    }
}

impl Read for VsockStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = unsafe { libc::read(self.fd.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) };
        if n < 0 {
            Err(std::io::Error::last_os_error())
        } else {
            Ok(n as usize)
        }
    }
}

impl Write for VsockStream {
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

impl VsockListener {
    pub fn bind(port: u32) -> Result<Self> {
        // SAFETY: fresh socket, validated below.
        let fd = unsafe { libc::socket(AF_VSOCK, SOCK_STREAM, 0) };
        if fd < 0 {
            return Err(anyhow!("vsock socket: {}", std::io::Error::last_os_error()));
        }
        let addr = vsock_addr(VMADDR_CID_ANY, port);
        let rc = unsafe {
            libc::bind(
                fd,
                &addr as *const _ as *mut libc::sockaddr,
                std::mem::size_of::<libc::sockaddr_vm>() as libc::socklen_t,
            )
        };
        if rc != 0 {
            let e = std::io::Error::last_os_error();
            unsafe { libc::close(fd) };
            return Err(anyhow!("vsock bind: {e}"));
        }
        let rc = unsafe { libc::listen(fd, BACKLOG) };
        if rc != 0 {
            let e = std::io::Error::last_os_error();
            unsafe { libc::close(fd) };
            return Err(anyhow!("vsock listen: {e}"));
        }
        Ok(VsockListener { fd })
    }

    /// Accept the next connection as an owned stream wrapper.
    pub fn accept(&self) -> Result<VsockStream> {
        // SAFETY: fd is a valid listening socket; addr/addrlen are outputs.
        let mut addr: libc::sockaddr_vm = unsafe { std::mem::zeroed() };
        let mut addrlen = std::mem::size_of::<libc::sockaddr_vm>() as libc::socklen_t;
        let cfd = unsafe {
            libc::accept(
                self.fd,
                &mut addr as *mut _ as *mut libc::sockaddr,
                &mut addrlen,
            )
        };
        if cfd < 0 {
            return Err(anyhow!("vsock accept: {}", std::io::Error::last_os_error()));
        }
        // SAFETY: cfd is an owned, valid socket descriptor.
        Ok(VsockStream::from_raw(cfd))
    }
}

impl Drop for VsockListener {
    fn drop(&mut self) {
        unsafe { libc::close(self.fd) };
    }
}
