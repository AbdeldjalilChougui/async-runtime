//! Async TCP on top of mio sockets registered with the current reactor.

use crate::context;
use crate::reactor::{Direction, Reactor, ScheduledIo};
use mio::Interest;
use std::future::poll_fn;
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, ToSocketAddrs};
use std::sync::Arc;
use std::task::{Context, Poll};

/// Retry `op` until it stops returning `WouldBlock`, parking the task on the reactor.
fn poll_io<R>(
    io: &ScheduledIo,
    d: Direction,
    cx: &mut Context<'_>,
    mut op: impl FnMut() -> io::Result<R>,
) -> Poll<io::Result<R>> {
    loop {
        io.clear(d);
        match op() {
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                #[cfg(test)]
                io.before_park.call(d);
                if io.park(d, cx.waker()) {
                    continue; // readiness raced with us; try again
                }
                return Poll::Pending;
            }
            r => return Poll::Ready(r),
        }
    }
}

pub struct TcpListener {
    inner: mio::net::TcpListener,
    io: Arc<ScheduledIo>,
    token: usize,
    reactor: Arc<Reactor>,
}

impl TcpListener {
    /// Bind and register with the current runtime's reactor. Must be called inside a runtime.
    pub fn bind(addr: impl ToSocketAddrs) -> io::Result<Self> {
        let std = std::net::TcpListener::bind(addr)?;
        std.set_nonblocking(true)?;
        let mut inner = mio::net::TcpListener::from_std(std);
        let reactor = context::reactor();
        let (token, io) = reactor.register(&mut inner, Interest::READABLE)?;
        Ok(TcpListener { inner, io, token, reactor })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }

    #[cfg(test)]
    pub(crate) fn scheduled_io(&self) -> &Arc<ScheduledIo> {
        &self.io
    }

    pub async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        let (s, addr) = poll_fn(|cx| poll_io(&self.io, Direction::Read, cx, || self.inner.accept())).await?;
        Ok((TcpStream::from_mio(s, self.reactor.clone())?, addr))
    }
}

impl Drop for TcpListener {
    fn drop(&mut self) {
        self.reactor.deregister(&mut self.inner, self.token);
    }
}

/// A non-blocking TCP stream. Methods take `&self`, so one task can read while another
/// writes through an `Arc<TcpStream>`.
pub struct TcpStream {
    inner: mio::net::TcpStream,
    io: Arc<ScheduledIo>,
    token: usize,
    reactor: Arc<Reactor>,
}

impl TcpStream {
    fn from_mio(mut inner: mio::net::TcpStream, reactor: Arc<Reactor>) -> io::Result<Self> {
        let (token, io) = reactor.register(&mut inner, Interest::READABLE | Interest::WRITABLE)?;
        Ok(TcpStream { inner, io, token, reactor })
    }

    pub async fn connect(addr: SocketAddr) -> io::Result<Self> {
        let s = TcpStream::from_mio(mio::net::TcpStream::connect(addr)?, context::reactor())?;
        // A non-blocking connect completes when the socket becomes writable.
        poll_fn(|cx| {
            poll_io(&s.io, Direction::Write, cx, || {
                if let Some(e) = s.inner.take_error()? {
                    return Err(e);
                }
                match s.inner.peer_addr() {
                    Ok(_) => Ok(()),
                    Err(e) if e.kind() == io::ErrorKind::NotConnected => {
                        Err(io::ErrorKind::WouldBlock.into())
                    }
                    Err(e) => Err(e),
                }
            })
        })
        .await?;
        Ok(s)
    }

    pub async fn read(&self, buf: &mut [u8]) -> io::Result<usize> {
        poll_fn(|cx| poll_io(&self.io, Direction::Read, cx, || (&self.inner).read(buf))).await
    }

    pub async fn write(&self, buf: &[u8]) -> io::Result<usize> {
        poll_fn(|cx| poll_io(&self.io, Direction::Write, cx, || (&self.inner).write(buf))).await
    }

    pub async fn write_all(&self, mut buf: &[u8]) -> io::Result<()> {
        while !buf.is_empty() {
            match self.write(buf).await? {
                0 => return Err(io::ErrorKind::WriteZero.into()),
                n => buf = &buf[n..],
            }
        }
        Ok(())
    }

    pub async fn read_exact(&self, mut buf: &mut [u8]) -> io::Result<()> {
        while !buf.is_empty() {
            match self.read(buf).await? {
                0 => return Err(io::ErrorKind::UnexpectedEof.into()),
                n => buf = &mut buf[n..],
            }
        }
        Ok(())
    }

    pub fn shutdown_write(&self) -> io::Result<()> {
        self.inner.shutdown(Shutdown::Write)
    }

    pub fn set_nodelay(&self, on: bool) -> io::Result<()> {
        self.inner.set_nodelay(on)
    }

    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.inner.peer_addr()
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }
}

impl Drop for TcpStream {
    fn drop(&mut self) {
        self.reactor.deregister(&mut self.inner, self.token);
    }
}
