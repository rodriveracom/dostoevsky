//! The sockets the server listens on and talks over: TCP and unix, blocking, with the deadlines Go's `net.Conn`
//! has. No Go file is mirrored; `wireserver` uses `net.Listener` and `net.Conn` where this is used.
//!
//! Go sets a deadline, an instant, on a connection. The system has a time-out for each call. A read or a write
//! here is given its deadline and asks the system for what is left until then.

use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::time::{Duration, Instant};

use crate::tls::Secure;

/// A connection.
#[derive(Debug)]
pub enum Sock {
    Tcp(TcpStream),
    Unix(UnixStream),
    /// One of the two above with a TLS session over it.
    Tls(Box<Secure>),
}

/// Whether a read or a write ended because its time was up.
pub fn timed_out(e: &io::Error) -> bool {
    matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut)
}

/// Whether a read or a write of a connection that does not block found nothing to do now.
pub(crate) fn would_wait(e: &io::Error) -> bool {
    e.kind() == io::ErrorKind::WouldBlock
}

/// What setting a time-out gave, where a refusal that the system gives for a connection whose other side has
/// gone is no error: macOS refuses the option then (`EINVAL`), and a read or a write of such a connection
/// returns at once, with what is still to be read, the end, or the refusal of the write.
fn set(gave: io::Result<()>) -> io::Result<()> {
    match gave {
        Err(e) if e.kind() == io::ErrorKind::InvalidInput => Ok(()),
        gave => gave,
    }
}

fn late() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "i/o timeout")
}

impl Sock {
    /// Closes one side or both. With TLS, closing the writing side first tells the other side that the session
    /// is closed.
    pub fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        match self {
            Sock::Tcp(s) => s.shutdown(how),
            Sock::Unix(s) => s.shutdown(how),
            Sock::Tls(s) => s.shutdown(how),
        }
    }

    /// Closes both sides and writes nothing, whatever is over the connection. A server that is closing does
    /// this to each of its connections, as Go's closes the accepted connection and not the session over it.
    pub fn cut(&self) {
        let _ = match self {
            Sock::Tls(s) => s.raw().shutdown(Shutdown::Both),
            plain => plain.shutdown(Shutdown::Both),
        };
    }

    fn set_read_timeout(&self, after: Duration) -> io::Result<()> {
        set(match self {
            Sock::Tcp(s) => s.set_read_timeout(Some(after)),
            Sock::Unix(s) => s.set_read_timeout(Some(after)),
            Sock::Tls(s) => return s.raw().set_read_timeout(after),
        })
    }

    fn set_write_timeout(&self, after: Duration) -> io::Result<()> {
        set(match self {
            Sock::Tcp(s) => s.set_write_timeout(Some(after)),
            Sock::Unix(s) => s.set_write_timeout(Some(after)),
            Sock::Tls(s) => return s.raw().set_write_timeout(after),
        })
    }

    fn read_some(&self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Sock::Tcp(s) => (&*s).read(buf),
            Sock::Unix(s) => (&*s).read(buf),
            Sock::Tls(s) => s.raw().read_some(buf),
        }
    }

    fn write_some(&self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Sock::Tcp(s) => (&*s).write(buf),
            Sock::Unix(s) => (&*s).write(buf),
            Sock::Tls(s) => s.raw().write_some(buf),
        }
    }

    /// Has every read and write of the connection return at once, with an error for which [`would_wait`] holds
    /// when it would have had to wait. The server's loop reads and writes so; [`Sock::read_within`] and the
    /// writes with a deadline are for a connection that was not set so.
    pub(crate) fn set_nonblocking(&self) -> io::Result<()> {
        match self {
            Sock::Tcp(s) => s.set_nonblocking(true),
            Sock::Unix(s) => s.set_nonblocking(true),
            Sock::Tls(s) => s.set_nonblocking(),
        }
    }

    /// Reads what is there now. Nothing read means the other side has closed.
    pub(crate) fn read_now(&self, buf: &mut [u8]) -> io::Result<usize> {
        if let Sock::Tls(s) = self {
            return s.read_now(buf);
        }
        loop {
            match self.read_some(buf) {
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                gave => return gave,
            }
        }
    }

    /// Writes what there is room for now, and says how much.
    ///
    /// Over TLS the session takes the bytes, and they have left only when [`Sock::flush_now`] says so.
    pub(crate) fn write_now(&self, buf: &[u8]) -> io::Result<usize> {
        if let Sock::Tls(s) = self {
            return s.write_now(buf);
        }
        loop {
            match self.write_some(buf) {
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                gave => return gave,
            }
        }
    }

    /// Writes what a session over the connection still has for the other side, as far as there is room now.
    /// True when nothing is left, which without a session is always.
    pub(crate) fn flush_now(&self) -> io::Result<bool> {
        match self {
            Sock::Tls(s) => s.flush_now(),
            _ => Ok(true),
        }
    }

    /// Agrees a session over the connection as far as can be done now. Without a session there is nothing to
    /// agree.
    pub(crate) fn agree_now(&self) -> crate::tls::Agreeing {
        match self {
            Sock::Tls(s) => s.agree_now(),
            _ => crate::tls::Agreeing::Agreed,
        }
    }

    /// Whether a session over the connection has something for the other side that has not left.
    pub(crate) fn unsent(&self) -> bool {
        match self {
            Sock::Tls(s) => s.unsent(),
            _ => false,
        }
    }

    /// The loop says whether a reply has been begun and not all of it has left. Only a session asks: its
    /// closing says nothing to the other side while one is.
    pub(crate) fn under_way(&self, yes: bool) {
        if let Sock::Tls(s) = self {
            s.under_way(yes);
        }
    }

    /// Reads what is there, waiting for it no longer than `wait`. Nothing read means the other side has closed.
    /// An error for which [`timed_out`] holds means the wait is over and nothing was read.
    pub fn read_within(&self, buf: &mut [u8], wait: Duration) -> io::Result<usize> {
        if wait.is_zero() {
            return Err(late());
        }
        if let Sock::Tls(s) = self {
            return s.read_within(buf, wait);
        }
        // The wait is the system's `poll`, whose time is kept by a clock of its own. The time-out of the socket
        // alone was seen not to end a read on macOS when another holder shut the socket down meanwhile: beside
        // other tests, a read with two seconds had not ended after thirty. After the wait the read finds bytes,
        // the end or an error at once; the socket's time-out stays as a second limit.
        //
        // One wait for all of it, kept by the monotonic clock: what the `poll` used up is not given again to the
        // read, and a read that a signal interrupted goes on with what is left, not with the whole wait.
        let begun = Instant::now();
        if !sys::readable_within(self.descriptor(), wait)? {
            return Err(late());
        }
        loop {
            let left = wait.saturating_sub(begun.elapsed());
            if left.is_zero() {
                return Err(late());
            }
            self.set_read_timeout(left)?;
            match self.read_some(buf) {
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                gave => return gave,
            }
        }
    }

    /// Fills `buf` by `deadline`.
    pub fn read_full_by(&self, buf: &mut [u8], deadline: Instant) -> io::Result<()> {
        let mut filled = 0;
        while filled < buf.len() {
            match self.read_within(&mut buf[filled..], deadline.saturating_duration_since(Instant::now()))? {
                0 => return Err(io::ErrorKind::UnexpectedEof.into()),
                n => filled += n,
            }
        }
        Ok(())
    }

    /// Writes some of `buf`, waiting for room no longer than `wait`, and says how much. An error for which
    /// [`timed_out`] holds means the wait is over and nothing was written in it.
    pub fn write_within(&self, buf: &[u8], wait: Duration) -> io::Result<usize> {
        let begun = Instant::now();
        loop {
            let left = wait.saturating_sub(begun.elapsed());
            if left.is_zero() {
                return Err(late());
            }
            self.set_write_timeout(left)?;
            match self.write_some(buf) {
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                gave => return gave,
            }
        }
    }

    /// Writes all of `buf` by `deadline`.
    pub fn write_all_by(&self, mut buf: &[u8], deadline: Instant) -> io::Result<()> {
        if let Sock::Tls(s) = self {
            return s.write_all_by(buf, deadline);
        }
        while !buf.is_empty() {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(late());
            }
            self.set_write_timeout(left)?;
            match self.write_some(buf) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => buf = &buf[n..],
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// What the other side has done that has not been read, without reading it or waiting.
    /// Over TLS it is the session that is asked: what has arrived is given to it, so that the other side's
    /// closing of the session is its end, and bytes that are the session's own business are nothing.
    pub fn pending(&self) -> Pending {
        match self {
            Sock::Tls(s) => s.pending(),
            plain => sys::pending(plain.descriptor()),
        }
    }

    /// What a session over the connection knows already, which nothing that arrives on the connection will
    /// tell again: bytes it holds for the next read, or the other side's closing of it. `None` without a
    /// session, and when the session knows neither.
    pub(crate) fn held(&self) -> Option<Pending> {
        match self {
            Sock::Tls(s) => s.held(),
            _ => None,
        }
    }

    pub(crate) fn descriptor(&self) -> RawFd {
        match self {
            Sock::Tcp(s) => s.as_raw_fd(),
            Sock::Unix(s) => s.as_raw_fd(),
            Sock::Tls(s) => s.raw().descriptor(),
        }
    }

    /// On TCP, has the system throw unsent output away when the connection is closed. Go's `SetLinger(0)`. On a
    /// unix socket it does nothing, as Go does nothing there.
    pub fn discard_unsent(&self) {
        match self {
            Sock::Tcp(s) => sys::linger_zero(s.as_raw_fd()),
            Sock::Unix(_) => {}
            Sock::Tls(s) => s.raw().discard_unsent(),
        }
    }
}

/// What a connection holds that has not been read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pending {
    /// Nothing.
    Nothing,
    /// Bytes.
    Bytes,
    /// The other side's end of the connection, or a fault of it.
    End,
}

/// Waits until one of `socks` has something to read or has ended, or `stop` has. Says which of `socks`, and
/// whether `stop`.
pub(crate) fn wait_for_any(socks: &[RawFd], stop: RawFd) -> io::Result<(Vec<bool>, bool)> {
    sys::wait_for_any(socks, stop)
}

// The server's loop waited with this before it had `Many`; the thread that agrees sessions waits with it now.
pub(crate) use sys::Asked;

/// Waits until one of `asked` has what it was asked for, has ended or has a fault, or until `wait` has passed;
/// with no `wait`, until one has. What each has is read from it afterwards. A signal ends the wait early.
/// Every descriptor is named to the system at every wait: for many of them, waited for again and again, there
/// is [`Many`].
pub(crate) fn wait_for_many(asked: &mut [Asked], wait: Option<Duration>) -> io::Result<()> {
    sys::wait_for_many(asked, wait)
}

/// Many descriptors that are waited for at once, again and again, each under a number of the caller's. The
/// system keeps the list (`epoll` on Linux, `kqueue` on macOS): it is told when what is asked of a descriptor
/// changes, and a wait says the numbers of those that have something, at a cost that does not grow with the
/// list. One that is asked nothing is not in the list, and nothing is said of it whatever happens to it.
pub(crate) use sys::Many;

/// What a listener is bound to.
#[derive(Debug, Clone)]
pub enum Bound {
    Tcp(SocketAddr),
    Unix,
}

impl Bound {
    /// Whether the address stays on this machine. Go's `plaintextAllowed`.
    pub fn stays_here(&self) -> bool {
        match self {
            Bound::Unix => true,
            Bound::Tcp(SocketAddr::V4(a)) => a.ip().is_loopback(),
            // Go's `IP.IsLoopback` takes an IPv4 address written as IPv6 for what it is.
            Bound::Tcp(SocketAddr::V6(a)) => a
                .ip()
                .to_ipv4_mapped()
                .map_or(a.ip().is_loopback(), |v4| v4.is_loopback()),
        }
    }
}

/// A socket that is listened on.
#[derive(Debug)]
pub enum Listener {
    Tcp(TcpListener),
    Unix(UnixListener),
}

/// What [`Listener::accept_or`] gave.
#[derive(Debug)]
pub enum Accepted {
    Sock(Sock),
    /// The stop was given.
    Stopped,
}

impl Listener {
    pub fn bound(&self) -> io::Result<Bound> {
        match self {
            Listener::Tcp(l) => l.local_addr().map(Bound::Tcp),
            Listener::Unix(_) => Ok(Bound::Unix),
        }
    }

    fn fd(&self) -> RawFd {
        match self {
            Listener::Tcp(l) => l.as_raw_fd(),
            Listener::Unix(l) => l.as_raw_fd(),
        }
    }

    /// Makes `accept` return at once when nobody is there, so that [`Listener::accept_or`] can wait for a
    /// connection and for the stop together.
    pub fn prepare(&self) -> io::Result<()> {
        match self {
            Listener::Tcp(l) => l.set_nonblocking(true),
            Listener::Unix(l) => l.set_nonblocking(true),
        }
    }

    fn accept_now(&self) -> io::Result<Sock> {
        // A connection taken from a listener that does not block may not block either on some systems.
        match self {
            Listener::Tcp(l) => {
                let (s, _) = l.accept()?;
                s.set_nonblocking(false)?;
                // Or a reply to a pipelined request waits for the client's delayed ACK of the one before.
                let _ = s.set_nodelay(true);
                Ok(Sock::Tcp(s))
            }
            Listener::Unix(l) => {
                let (s, _) = l.accept()?;
                s.set_nonblocking(false)?;
                Ok(Sock::Unix(s))
            }
        }
    }

    /// Waits for a connection, or for `stop` to be readable or closed by its other end. Go closes the listener
    /// from another goroutine to end `Accept`; a thread that waits in the system's `accept` is not woken by that
    /// on every system.
    pub fn accept_or(&self, stop: &UnixStream) -> io::Result<Accepted> {
        loop {
            if sys::wait_for_either(self.fd(), stop.as_raw_fd())? {
                return Ok(Accepted::Stopped);
            }
            match self.accept_now() {
                Ok(sock) => return Ok(Accepted::Sock(sock)),
                Err(e) if matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted) => {}
                Err(e) => return Err(e),
            }
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod sys {
    use std::ffi::{c_int, c_short, c_void};
    use std::io;
    use std::os::fd::RawFd;

    /// The system's `struct pollfd`, the same on both systems.
    #[repr(C)]
    struct PollFd {
        fd: c_int,
        events: c_short,
        revents: c_short,
    }
    const POLLIN: c_short = 1;
    const POLLOUT: c_short = 4;

    /// One descriptor of a wait for many, and after the wait what it has.
    #[repr(transparent)]
    pub(crate) struct Asked(PollFd);

    impl Asked {
        /// Asks whether `fd` can be read, written, both or neither. One that is asked neither is not looked at
        /// at all: the system reports an end or a fault of any descriptor it is given, asked or not, and a
        /// connection that waits for something else would be reported without end.
        pub(crate) fn new(fd: RawFd, read: bool, write: bool) -> Asked {
            let events = if read { POLLIN } else { 0 } | if write { POLLOUT } else { 0 };
            Asked(PollFd {
                fd: if events == 0 { -1 } else { fd },
                events,
                revents: 0,
            })
        }

        /// Whether the descriptor has anything: what was asked, the end or a fault.
        pub(crate) fn has(&self) -> bool {
            self.0.revents != 0
        }
    }

    /// A wait in the whole milliseconds `poll` and `epoll_wait` take: rounded up, so that the wait is never
    /// shorter than asked; -1, which is no limit, for none.
    fn milliseconds(wait: Option<std::time::Duration>) -> c_int {
        match wait {
            None => -1,
            Some(wait) => {
                let ms = wait.as_millis() + u128::from(!wait.subsec_nanos().is_multiple_of(1_000_000));
                c_int::try_from(ms).unwrap_or(c_int::MAX)
            }
        }
    }

    pub(super) fn wait_for_many(asked: &mut [Asked], wait: Option<std::time::Duration>) -> io::Result<()> {
        let ms = milliseconds(wait);
        // SAFETY: `Asked` is the system's structure and nothing else, so the slice is `asked.len()` of them; it
        // lives across the call. A descriptor that was closed meanwhile is reported as a fault of its entry.
        let ready = unsafe { poll(asked.as_mut_ptr().cast(), asked.len() as Count, ms) };
        if ready >= 0 {
            return Ok(());
        }
        let e = io::Error::last_os_error();
        if e.kind() == io::ErrorKind::Interrupted {
            // What the entries hold after an interrupted wait is not said: nothing is reported.
            for one in asked.iter_mut() {
                one.0.revents = 0;
            }
            return Ok(());
        }
        Err(e)
    }
    /// How many descriptors one wait of [`Many`] reports at most. The others are still in the system's list and
    /// are reported by the next wait.
    const AT_ONCE: usize = 256;

    /// The system's `struct epoll_event`. On x86 the system packs it; elsewhere its number is aligned.
    #[cfg(target_os = "linux")]
    #[derive(Clone, Copy)]
    #[repr(C)]
    #[cfg_attr(any(target_arch = "x86", target_arch = "x86_64"), repr(packed))]
    struct EpollEvent {
        events: u32,
        data: u64,
    }
    #[cfg(target_os = "linux")]
    const EPOLLIN: u32 = 1;
    #[cfg(target_os = "linux")]
    const EPOLLOUT: u32 = 4;
    #[cfg(target_os = "linux")]
    const EPOLL_CTL_ADD: c_int = 1;
    #[cfg(target_os = "linux")]
    const EPOLL_CTL_DEL: c_int = 2;
    #[cfg(target_os = "linux")]
    const EPOLL_CTL_MOD: c_int = 3;
    /// `O_CLOEXEC`, as the architectures the server is built for have it.
    #[cfg(target_os = "linux")]
    const EPOLL_CLOEXEC: c_int = 0o2000000;

    #[cfg(target_os = "linux")]
    extern "C" {
        fn epoll_create1(flags: c_int) -> c_int;
        fn epoll_ctl(epfd: c_int, op: c_int, fd: c_int, event: *mut EpollEvent) -> c_int;
        fn epoll_wait(epfd: c_int, events: *mut EpollEvent, most: c_int, timeout: c_int) -> c_int;
    }

    /// See [`super::Many`]. On Linux an `epoll` descriptor; a descriptor in its list is reported while it has
    /// what was asked, its end or a fault, as `poll` reports it.
    #[cfg(target_os = "linux")]
    pub(crate) struct Many(std::os::fd::OwnedFd);

    #[cfg(target_os = "linux")]
    impl Many {
        pub(crate) fn new() -> io::Result<Many> {
            use std::os::fd::FromRawFd;
            // SAFETY: the call takes no memory of ours.
            let fd = unsafe { epoll_create1(EPOLL_CLOEXEC) };
            if fd < 0 {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: the descriptor was made just now and nobody else has it.
            Ok(Many(unsafe { std::os::fd::OwnedFd::from_raw_fd(fd) }))
        }

        /// Changes what is asked of `fd`, each a pair of something to read and room to write: `was` is what
        /// was asked until now, `now` what is asked from now on, and `id` the number a wait reports it under.
        /// The caller remembers what it asked. Nothing is done when the two are the same.
        pub(crate) fn ask(&self, fd: RawFd, id: u64, was: (bool, bool), now: (bool, bool)) -> io::Result<()> {
            use std::os::fd::AsRawFd;
            let op = match (was != (false, false), now != (false, false)) {
                _ if was == now => return Ok(()),
                (false, _) => EPOLL_CTL_ADD,
                (true, true) => EPOLL_CTL_MOD,
                (true, false) => EPOLL_CTL_DEL,
            };
            let mut event = EpollEvent {
                events: if now.0 { EPOLLIN } else { 0 } | if now.1 { EPOLLOUT } else { 0 },
                data: id,
            };
            // SAFETY: `event` lives across the call; the caller holds what `fd` belongs to.
            if unsafe { epoll_ctl(self.0.as_raw_fd(), op, fd, &mut event) } < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        }

        /// Takes `fd` out of the list whatever was asked of it, also when the caller no longer knows what was.
        pub(crate) fn forget(&self, fd: RawFd) {
            use std::os::fd::AsRawFd;
            let mut event = EpollEvent { events: 0, data: 0 };
            // SAFETY: as in `ask`. One that is not in the list is refused, which is what was wanted.
            let _ = unsafe { epoll_ctl(self.0.as_raw_fd(), EPOLL_CTL_DEL, fd, &mut event) };
        }

        /// Waits until one in the list has what it was asked for, has ended or has a fault, or until `wait` has
        /// passed; with no `wait`, until one has. The numbers of those that have something are added to `into`,
        /// `AT_ONCE` of them at most. A signal ends the wait early, with nothing added.
        pub(crate) fn wait(&self, into: &mut Vec<u64>, wait: Option<std::time::Duration>) -> io::Result<()> {
            use std::os::fd::AsRawFd;
            let mut events = [EpollEvent { events: 0, data: 0 }; AT_ONCE];
            // SAFETY: `events` lives across the call and has the length given.
            let ready = unsafe {
                epoll_wait(
                    self.0.as_raw_fd(),
                    events.as_mut_ptr(),
                    AT_ONCE as c_int,
                    milliseconds(wait),
                )
            };
            if ready < 0 {
                let e = io::Error::last_os_error();
                return if e.kind() == io::ErrorKind::Interrupted {
                    Ok(())
                } else {
                    Err(e)
                };
            }
            for event in &events[..ready as usize] {
                // A copy: the field of a packed structure has no address to borrow.
                let id = event.data;
                into.push(id);
            }
            Ok(())
        }
    }

    /// The system's `struct kevent`.
    #[cfg(target_os = "macos")]
    #[derive(Clone, Copy)]
    #[repr(C)]
    struct KEvent {
        ident: usize,
        filter: i16,
        flags: u16,
        fflags: u32,
        data: isize,
        udata: *mut c_void,
    }
    /// The system's `struct timespec`.
    #[cfg(target_os = "macos")]
    #[repr(C)]
    struct TimeSpec {
        seconds: std::ffi::c_long,
        nanoseconds: std::ffi::c_long,
    }
    #[cfg(target_os = "macos")]
    const EVFILT_READ: i16 = -1;
    #[cfg(target_os = "macos")]
    const EVFILT_WRITE: i16 = -2;
    #[cfg(target_os = "macos")]
    const EV_ADD: u16 = 1;
    #[cfg(target_os = "macos")]
    const EV_DELETE: u16 = 2;

    #[cfg(target_os = "macos")]
    extern "C" {
        fn kqueue() -> c_int;
        fn kevent(
            kq: c_int,
            changes: *const KEvent,
            changed: c_int,
            events: *mut KEvent,
            most: c_int,
            timeout: *const TimeSpec,
        ) -> c_int;
    }

    /// See [`super::Many`]. On macOS a `kqueue`, in which a descriptor has one entry for reading and one for
    /// writing; each is reported while there is something to read or room to write, or the other side has gone.
    #[cfg(target_os = "macos")]
    pub(crate) struct Many(std::os::fd::OwnedFd);

    #[cfg(target_os = "macos")]
    impl Many {
        pub(crate) fn new() -> io::Result<Many> {
            use std::os::fd::FromRawFd;
            // SAFETY: the call takes no memory of ours.
            let fd = unsafe { kqueue() };
            if fd < 0 {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: the descriptor was made just now and nobody else has it.
            Ok(Many(unsafe { std::os::fd::OwnedFd::from_raw_fd(fd) }))
        }

        fn change(&self, changes: &[KEvent]) -> io::Result<()> {
            use std::os::fd::AsRawFd;
            if changes.is_empty() {
                return Ok(());
            }
            // SAFETY: `changes` lives across the call and has the length given; no event is asked back.
            let done = unsafe {
                kevent(
                    self.0.as_raw_fd(),
                    changes.as_ptr(),
                    changes.len() as c_int,
                    std::ptr::null_mut(),
                    0,
                    std::ptr::null(),
                )
            };
            if done < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        }

        fn entry(fd: RawFd, id: u64, filter: i16, flags: u16) -> KEvent {
            KEvent {
                ident: fd as usize,
                filter,
                flags,
                fflags: 0,
                data: 0,
                // The number travels where the system keeps a pointer for the caller; it is never followed.
                udata: id as usize as *mut c_void,
            }
        }

        /// Changes what is asked of `fd`, each a pair of something to read and room to write: `was` is what
        /// was asked until now, `now` what is asked from now on, and `id` the number a wait reports it under.
        /// The caller remembers what it asked. Nothing is done when the two are the same.
        pub(crate) fn ask(&self, fd: RawFd, id: u64, was: (bool, bool), now: (bool, bool)) -> io::Result<()> {
            if was == now {
                return Ok(());
            }
            let mut changes = Vec::with_capacity(2);
            for (filter, was, now) in [(EVFILT_READ, was.0, now.0), (EVFILT_WRITE, was.1, now.1)] {
                if was != now {
                    changes.push(Self::entry(fd, id, filter, if now { EV_ADD } else { EV_DELETE }));
                }
            }
            self.change(&changes)
        }

        /// Takes `fd` out of the list whatever was asked of it, also when the caller no longer knows what was.
        pub(crate) fn forget(&self, fd: RawFd) {
            // One at a time: an entry that is not there is refused, and the other must still be taken out.
            for filter in [EVFILT_READ, EVFILT_WRITE] {
                let _ = self.change(&[Self::entry(fd, 0, filter, EV_DELETE)]);
            }
        }

        /// Waits until one in the list has what it was asked for or has ended, or until `wait` has passed; with
        /// no `wait`, until one has. The numbers of those that have something are added to `into`, `AT_ONCE`
        /// entries at most; one that can be read and written is there twice. A signal ends the wait early, with
        /// nothing added.
        pub(crate) fn wait(&self, into: &mut Vec<u64>, wait: Option<std::time::Duration>) -> io::Result<()> {
            use std::os::fd::AsRawFd;
            let limit = wait.map(|wait| TimeSpec {
                seconds: std::ffi::c_long::try_from(wait.as_secs()).unwrap_or(std::ffi::c_long::MAX),
                nanoseconds: std::ffi::c_long::from(wait.subsec_nanos()),
            });
            let mut events = [Self::entry(0, 0, 0, 0); AT_ONCE];
            // SAFETY: `events` lives across the call and has the length given; `limit` lives across it too,
            // and no limit is a null pointer.
            let ready = unsafe {
                kevent(
                    self.0.as_raw_fd(),
                    std::ptr::null(),
                    0,
                    events.as_mut_ptr(),
                    AT_ONCE as c_int,
                    limit.as_ref().map_or(std::ptr::null(), std::ptr::from_ref),
                )
            };
            if ready < 0 {
                let e = io::Error::last_os_error();
                return if e.kind() == io::ErrorKind::Interrupted {
                    Ok(())
                } else {
                    Err(e)
                };
            }
            into.extend(events[..ready as usize].iter().map(|event| event.udata as usize as u64));
            Ok(())
        }
    }

    const MSG_PEEK: c_int = 2;
    #[cfg(target_os = "linux")]
    const MSG_DONTWAIT: c_int = 0x40;
    #[cfg(target_os = "macos")]
    const MSG_DONTWAIT: c_int = 0x80;

    /// The system's `struct linger`.
    #[repr(C)]
    struct Linger {
        on: c_int,
        seconds: c_int,
    }
    #[cfg(target_os = "linux")]
    const SOL_SOCKET: c_int = 1;
    #[cfg(target_os = "linux")]
    const SO_LINGER: c_int = 13;
    #[cfg(target_os = "macos")]
    const SOL_SOCKET: c_int = 0xffff;
    #[cfg(target_os = "macos")]
    const SO_LINGER: c_int = 0x0080;

    #[cfg(target_os = "linux")]
    type Count = std::ffi::c_ulong;
    #[cfg(target_os = "macos")]
    type Count = std::ffi::c_uint;

    extern "C" {
        fn poll(fds: *mut PollFd, count: Count, timeout: c_int) -> c_int;
        fn setsockopt(fd: c_int, level: c_int, name: c_int, value: *const c_void, size: u32) -> c_int;
        fn recv(fd: c_int, buf: *mut c_void, size: usize, flags: c_int) -> isize;
    }

    pub(super) fn pending(fd: RawFd) -> super::Pending {
        let mut byte = 0u8;
        loop {
            // SAFETY: one byte is given, which lives across the call; the descriptor is the caller's open
            // socket. The byte is looked at and stays in the socket.
            let got = unsafe { recv(fd, std::ptr::addr_of_mut!(byte).cast(), 1, MSG_PEEK | MSG_DONTWAIT) };
            if got > 0 {
                return super::Pending::Bytes;
            }
            if got == 0 {
                return super::Pending::End;
            }
            match io::Error::last_os_error().kind() {
                io::ErrorKind::Interrupted => {}
                io::ErrorKind::WouldBlock => return super::Pending::Nothing,
                _ => return super::Pending::End,
            }
        }
    }

    pub(super) fn wait_for_any(socks: &[RawFd], stop: RawFd) -> io::Result<(Vec<bool>, bool)> {
        let mut fds: Vec<PollFd> = socks
            .iter()
            .chain([&stop])
            .map(|fd| PollFd {
                fd: *fd,
                events: POLLIN,
                revents: 0,
            })
            .collect();
        loop {
            // SAFETY: `fds` lives across the call and its length is the one given; the caller holds what the
            // descriptors belong to.
            let ready = unsafe { poll(fds.as_mut_ptr(), fds.len() as Count, -1) };
            if ready >= 0 {
                let stopped = fds.pop().is_some_and(|f| f.revents != 0);
                return Ok((fds.iter().map(|f| f.revents != 0).collect(), stopped));
            }
            let e = io::Error::last_os_error();
            if e.kind() != io::ErrorKind::Interrupted {
                return Err(e);
            }
        }
    }

    /// Waits until a read of `fd` would not wait: there are bytes, the end, or an error to report. False when
    /// `wait` passed first.
    pub(super) fn readable_within(fd: RawFd, wait: std::time::Duration) -> io::Result<bool> {
        let until = std::time::Instant::now() + wait;
        let mut fds = [PollFd {
            fd,
            events: POLLIN,
            revents: 0,
        }];
        loop {
            let left = until.saturating_duration_since(std::time::Instant::now());
            // Rounded up, so that the wait is never shorter than asked; at most the largest number `poll` takes.
            let ms = left.as_millis() + u128::from(!left.subsec_nanos().is_multiple_of(1_000_000));
            let ms = c_int::try_from(ms).unwrap_or(c_int::MAX);
            // SAFETY: `fds` is one entry that lives across the call, and the caller holds the socket the
            // descriptor belongs to.
            let ready = unsafe { poll(fds.as_mut_ptr(), 1, ms) };
            if ready > 0 {
                return Ok(true);
            }
            if ready == 0 {
                if std::time::Instant::now() >= until {
                    return Ok(false);
                }
            } else {
                let e = io::Error::last_os_error();
                if e.kind() != io::ErrorKind::Interrupted {
                    return Err(e);
                }
            }
        }
    }

    /// Waits until `listener` has a connection or `stop` has something to say. True when it is the stop.
    pub(super) fn wait_for_either(listener: RawFd, stop: RawFd) -> io::Result<bool> {
        let mut fds = [
            PollFd {
                fd: listener,
                events: POLLIN,
                revents: 0,
            },
            PollFd {
                fd: stop,
                events: POLLIN,
                revents: 0,
            },
        ];
        loop {
            // SAFETY: `fds` is two entries that live across the call, and both descriptors are open: the
            // caller holds what they belong to.
            let ready = unsafe { poll(fds.as_mut_ptr(), 2, -1) };
            if ready >= 0 {
                return Ok(fds[1].revents != 0);
            }
            let e = io::Error::last_os_error();
            if e.kind() != io::ErrorKind::Interrupted {
                return Err(e);
            }
        }
    }

    pub(super) fn linger_zero(fd: RawFd) {
        let value = Linger { on: 1, seconds: 0 };
        // SAFETY: `value` lives across the call and its size is the one given; the descriptor is the caller's
        // open socket. Go does nothing with the result either.
        let _ = unsafe {
            setsockopt(
                fd,
                SOL_SOCKET,
                SO_LINGER,
                std::ptr::addr_of!(value).cast(),
                std::mem::size_of::<Linger>() as u32,
            )
        };
    }
}

/// Elsewhere the listener is asked every few milliseconds, and unsent output is left to the system.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
mod sys {
    use std::io::{self, Read};
    use std::os::fd::{BorrowedFd, RawFd};

    pub(super) fn wait_for_either(_listener: RawFd, stop: RawFd) -> io::Result<bool> {
        std::thread::sleep(std::time::Duration::from_millis(5));
        // SAFETY: the caller holds the stream the descriptor belongs to across the call.
        let stop = unsafe { BorrowedFd::borrow_raw(stop) };
        let mut stream = std::os::unix::net::UnixStream::from(stop.try_clone_to_owned()?);
        stream.set_nonblocking(true)?;
        match stream.read(&mut [0]) {
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => Ok(false),
            _ => Ok(true),
        }
    }

    pub(super) fn linger_zero(_fd: RawFd) {}

    /// The system is not asked here: whoever asked for something is said to have it after a short sleep, and
    /// finds out by reading or writing, which do not wait.
    pub(crate) struct Asked(bool);

    impl Asked {
        pub(crate) fn new(_fd: RawFd, read: bool, write: bool) -> Asked {
            Asked(read || write)
        }

        pub(crate) fn has(&self) -> bool {
            self.0
        }
    }

    pub(super) fn wait_for_many(_asked: &mut [Asked], wait: Option<std::time::Duration>) -> io::Result<()> {
        let nap = std::time::Duration::from_millis(5);
        std::thread::sleep(wait.map_or(nap, |wait| wait.min(nap)));
        Ok(())
    }

    /// See [`super::Many`]. The system keeps no list here: the list is kept in the process, and after a short
    /// sleep everyone in it is said to have something, as with [`Asked`].
    pub(crate) struct Many(std::sync::Mutex<std::collections::HashMap<RawFd, u64>>);

    impl Many {
        pub(crate) fn new() -> io::Result<Many> {
            Ok(Many(std::sync::Mutex::default()))
        }

        pub(crate) fn ask(&self, fd: RawFd, id: u64, _was: (bool, bool), now: (bool, bool)) -> io::Result<()> {
            let mut list = self.0.lock().unwrap();
            if now == (false, false) {
                list.remove(&fd);
            } else {
                list.insert(fd, id);
            }
            Ok(())
        }

        pub(crate) fn forget(&self, fd: RawFd) {
            self.0.lock().unwrap().remove(&fd);
        }

        pub(crate) fn wait(&self, into: &mut Vec<u64>, wait: Option<std::time::Duration>) -> io::Result<()> {
            let nap = std::time::Duration::from_millis(5);
            std::thread::sleep(wait.map_or(nap, |wait| wait.min(nap)));
            into.extend(self.0.lock().unwrap().values());
            Ok(())
        }
    }

    /// Nobody is seen to leave here.
    pub(super) fn pending(_fd: RawFd) -> super::Pending {
        super::Pending::Nothing
    }

    pub(super) fn wait_for_any(_socks: &[RawFd], _stop: RawFd) -> io::Result<(Vec<bool>, bool)> {
        Err(io::ErrorKind::Unsupported.into())
    }

    /// The socket's own time-out is the only limit here.
    pub(super) fn readable_within(_fd: RawFd, _wait: std::time::Duration) -> io::Result<bool> {
        Ok(true)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    fn pair() -> (Sock, Sock) {
        let (a, b) = UnixStream::pair().unwrap();
        (Sock::Unix(a), Sock::Unix(b))
    }

    #[test]
    fn a_read_ends_at_its_deadline_and_a_later_one_still_reads() {
        crate::testing::limit();
        let (a, b) = pair();
        let begun = Instant::now();
        let e = a
            .read_full_by(&mut [0; 4], begun + Duration::from_millis(40))
            .unwrap_err();
        assert!(timed_out(&e), "{e}");
        assert!(begun.elapsed() >= Duration::from_millis(40));
        assert!(timed_out(&a.read_within(&mut [0; 4], Duration::ZERO).unwrap_err()));
        b.write_all_by(b"abcd", Instant::now() + Duration::from_secs(5))
            .unwrap();
        let mut got = [0; 4];
        a.read_full_by(&mut got, Instant::now() + Duration::from_secs(5))
            .unwrap();
        assert_eq!(&got, b"abcd");
        // What the other side wrote before it went is still read, and then the end.
        b.write_all_by(b"last", Instant::now() + Duration::from_secs(5))
            .unwrap();
        drop(b);
        a.read_full_by(&mut got, Instant::now() + Duration::from_secs(5))
            .unwrap();
        assert_eq!(&got, b"last");
        let e = a
            .read_full_by(&mut got, Instant::now() + Duration::from_secs(5))
            .unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::UnexpectedEof);
    }

    /// How long a read may take to be told of a shutdown before its round is counted as one that was not told.
    const TOLD_WITHIN: Duration = Duration::from_secs(2);
    const ROUNDS: usize = 2000;
    /// After so many reads that were not told, a test has its answer and stops.
    const ENOUGH: usize = 10;
    /// A read with a limit of two seconds that has not ended by now has not kept its limit.
    const NEVER: Duration = Duration::from_secs(30);

    /// Shutting both directions of one end down should end a read at the other end, whether that read has begun
    /// or not. On macOS it does not always: a helper of a test waited without end for such an end, and then runs
    /// of this test found up to 7 reads in 2,000 that waited out their limit. Why is not known. What was seen
    /// besides: the system then refused to set a time-out on the reader's socket, as it does for a connection
    /// whose other side has gone, so it knew of the end and the read in progress was not woken.
    ///
    /// The test counts such reads and prints the count; they are not failures, since nothing in the product
    /// waits for the other end without a limit. It fails on what the product does rely on: a reader that was not
    /// told must be told when it asks again, or at the latest when the end is closed.
    #[test]
    fn a_read_at_the_other_end_is_told_of_a_shutdown_or_else_of_the_close() {
        crate::testing::limit();
        let (mut lost, mut closed) = (Vec::new(), 0);
        for round in 0..ROUNDS {
            let (ours, mut theirs) = UnixStream::pair().unwrap();
            theirs.set_read_timeout(Some(TOLD_WITHIN)).unwrap();
            // The reader says after each read that was late that it was, and after the last one what it gave.
            let (say, said) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                let mut byte = [0u8];
                loop {
                    let got = std::io::Read::read(&mut theirs, &mut byte);
                    let late = matches!(&got, Err(e) if timed_out(e));
                    if say.send((late, format!("{got:?}"), matches!(got, Ok(0)))).is_err() || !late {
                        return;
                    }
                }
            });
            let ours = Sock::Unix(ours);
            // Half of the rounds give the reader the chance to be in its read first.
            if round % 2 == 0 {
                std::thread::yield_now();
            }
            if let Err(e) = ours.shutdown(Shutdown::Both) {
                panic!("round {round}: the shutdown was refused: {e}");
            }
            let mut ours = Some(ours);
            let mut late = 0;
            loop {
                let (was_late, gave, ended) = said
                    .recv_timeout(NEVER)
                    .unwrap_or_else(|_| panic!("round {round}: a read with a limit has not ended in {NEVER:?}"));
                if ended {
                    break;
                }
                assert!(was_late, "round {round}: the read at the other end ended with {gave}");
                late += 1;
                match late {
                    // The reader asks again by itself.
                    1 => lost.push(round),
                    2 => {
                        closed += 1;
                        ours = None;
                    }
                    _ => panic!("round {round}: the close did not end the read at the other end"),
                }
            }
            drop(ours);
            if lost.len() >= ENOUGH {
                break;
            }
        }
        eprintln!(
            "SHUTDOWN other end: {} reads were not told within {TOLD_WITHIN:?}, rounds {lost:?} of at most {ROUNDS}; \
             {} of them were told on asking again and {closed} only by the close",
            lost.len(),
            lost.len() - closed
        );
    }

    /// The same for a read of the socket that is shut down, by another holder of it: the server ends its own
    /// connections so. The read is the server's own, `read_within`, which waits in `poll`: a read with the
    /// socket's time-out alone, two seconds, twice had not ended after thirty when this test ran beside the
    /// crate's others on macOS. The test counts the reads that end late, and fails if one does not end.
    #[test]
    fn a_read_of_the_socket_that_is_shut_down_is_told_or_ends_at_its_limit() {
        crate::testing::limit();
        let mut lost = Vec::new();
        for round in 0..ROUNDS {
            let (ours, _theirs) = UnixStream::pair().unwrap();
            let ours = std::sync::Arc::new(Sock::Unix(ours));
            let reader = ours.clone();
            let (say, said) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                let mut byte = [0u8];
                let got = reader.read_within(&mut byte, TOLD_WITHIN);
                let late = matches!(&got, Err(e) if timed_out(e));
                let _ = say.send((late, format!("{got:?}"), matches!(got, Ok(0))));
            });
            if round % 2 == 0 {
                std::thread::yield_now();
            }
            if let Err(e) = ours.shutdown(Shutdown::Both) {
                panic!("round {round}: the shutdown was refused: {e}");
            }
            let (late, gave, ended) = said
                .recv_timeout(NEVER)
                .unwrap_or_else(|_| panic!("round {round}: a read with a limit has not ended in {NEVER:?}"));
            assert!(late || ended, "round {round}: the read ended with {gave}");
            if late {
                lost.push(round);
                if lost.len() >= ENOUGH {
                    break;
                }
            }
        }
        eprintln!(
            "SHUTDOWN same socket: {} reads were not told within {TOLD_WITHIN:?}, rounds {lost:?} of at most {ROUNDS}",
            lost.len()
        );
    }

    /// The wait for many says who has something, leaves one that was asked nothing alone though its other side
    /// has gone, and ends at its time.
    #[test]
    fn a_wait_for_many_says_who_has_something_and_ends_at_its_time() {
        crate::testing::limit();
        let ((a, b), (c, d), (e, f)) = (pair(), pair(), pair());
        for sock in [&a, &c, &e] {
            sock.set_nonblocking().unwrap();
        }
        assert!(would_wait(&a.read_now(&mut [0; 4]).unwrap_err()));
        let ask = |read, write| {
            [
                Asked::new(a.descriptor(), read, write),
                Asked::new(c.descriptor(), read, write),
                Asked::new(e.descriptor(), false, false),
            ]
        };
        let mut asked = ask(true, false);
        let begun = Instant::now();
        wait_for_many(&mut asked, Some(Duration::from_millis(40))).unwrap();
        assert!(begun.elapsed() >= Duration::from_millis(40));
        assert!(asked.iter().all(|one| !one.has()));
        d.write_all_by(b"x", Instant::now() + Duration::from_secs(5)).unwrap();
        drop(f);
        let mut asked = ask(true, false);
        wait_for_many(&mut asked, None).unwrap();
        assert!(!asked[0].has() && asked[1].has() && !asked[2].has());
        let mut got = [0; 4];
        assert_eq!(c.read_now(&mut got).unwrap(), 1);
        // There is room to write to both, at once.
        let mut asked = ask(false, true);
        wait_for_many(&mut asked, None).unwrap();
        assert!(asked[0].has() && asked[1].has() && !asked[2].has());
        assert_eq!(a.write_now(b"y").unwrap(), 1);
        b.read_full_by(&mut got[..1], Instant::now() + Duration::from_secs(5))
            .unwrap();
        // The end of the other side is something to read.
        drop(b);
        let mut asked = ask(true, false);
        wait_for_many(&mut asked, None).unwrap();
        assert!(asked[0].has() && !asked[1].has());
        assert_eq!(a.read_now(&mut got).unwrap(), 0);
    }

    /// The system's list says the same as the wait for many: who has something, under the number given; nothing
    /// of one that is asked nothing, though its other side has gone; and it ends at its time. What is asked of
    /// a descriptor changes from one wait to the next, and one that was forgotten is not heard of again.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn the_list_of_many_says_who_has_something_and_ends_at_its_time() {
        crate::testing::limit();
        let ((a, b), (c, d), (e, f)) = (pair(), pair(), pair());
        for sock in [&a, &c, &e] {
            sock.set_nonblocking().unwrap();
        }
        let many = Many::new().unwrap();
        let nothing = (false, false);
        many.ask(a.descriptor(), 7, nothing, (true, false)).unwrap();
        many.ask(c.descriptor(), 8, nothing, (true, false)).unwrap();
        many.ask(e.descriptor(), 9, nothing, nothing).unwrap();
        let waited = |wait| {
            let mut ready = Vec::new();
            many.wait(&mut ready, wait).unwrap();
            ready.sort_unstable();
            ready.dedup();
            ready
        };
        let begun = Instant::now();
        assert!(waited(Some(Duration::from_millis(40))).is_empty());
        assert!(begun.elapsed() >= Duration::from_millis(40));
        d.write_all_by(b"x", Instant::now() + Duration::from_secs(5)).unwrap();
        drop(f);
        assert_eq!(waited(None), [8]);
        // It is said again until it has been read: the list is asked how things are, not what happened.
        assert_eq!(waited(None), [8]);
        let mut got = [0; 4];
        assert_eq!(c.read_now(&mut got).unwrap(), 1);
        assert!(waited(Some(Duration::ZERO)).is_empty());
        // There is room to write to both, at once; nothing is asked about reading now.
        many.ask(a.descriptor(), 7, (true, false), (false, true)).unwrap();
        many.ask(c.descriptor(), 8, (true, false), (false, true)).unwrap();
        d.write_all_by(b"x", Instant::now() + Duration::from_secs(5)).unwrap();
        assert_eq!(waited(None), [7, 8]);
        assert_eq!(a.write_now(b"y").unwrap(), 1);
        b.read_full_by(&mut got[..1], Instant::now() + Duration::from_secs(5))
            .unwrap();
        assert_eq!(c.read_now(&mut got).unwrap(), 1);
        // Both at once of one, and the end of the other side is something to read.
        many.ask(a.descriptor(), 7, (false, true), (true, true)).unwrap();
        many.ask(c.descriptor(), 8, (false, true), (true, false)).unwrap();
        drop(b);
        assert_eq!(waited(None), [7]);
        assert_eq!(a.read_now(&mut got).unwrap(), 0);
        // One that is asked nothing any more is out of the list, and so is one that was forgotten.
        many.ask(a.descriptor(), 7, (true, true), nothing).unwrap();
        d.write_all_by(b"x", Instant::now() + Duration::from_secs(5)).unwrap();
        assert_eq!(waited(None), [8]);
        many.forget(c.descriptor());
        many.forget(c.descriptor());
        assert!(waited(Some(Duration::from_millis(10))).is_empty());
    }

    #[test]
    fn a_write_nobody_reads_ends_at_its_deadline() {
        crate::testing::limit();
        let (a, _b) = pair();
        let begun = Instant::now();
        let e = a
            .write_all_by(&vec![0; 64 << 20], begun + Duration::from_millis(60))
            .unwrap_err();
        assert!(timed_out(&e), "{e}");
        assert!(begun.elapsed() >= Duration::from_millis(60));
    }

    /// Called by a test that could not listen. A sandbox may refuse every listener, and then the test has nothing to
    /// say: the line goes to standard error past the harness's capture, so that the run's log shows what did not
    /// run, on a line of its own. Where `DOSTOEVSKY_LISTENERS_REQUIRED` is set, a test that cannot listen fails.
    pub(crate) fn not_listening(e: &std::io::Error) {
        let thread = std::thread::current();
        let test = thread.name().unwrap_or("a test");
        if std::env::var_os("DOSTOEVSKY_LISTENERS_REQUIRED").is_some() {
            panic!("{test}: no listener here, and one is required: {e}");
        }
        let _ = write!(std::io::stderr().lock(), "\nNOT RUN, no listener here: {test}: {e}\n");
    }

    #[test]
    fn a_listener_gives_a_connection_and_then_the_stop() {
        crate::testing::limit();
        // A sandbox may refuse every listener; then this has nothing to say.
        let listener = match TcpListener::bind("127.0.0.1:0") {
            Ok(listener) => Listener::Tcp(listener),
            Err(e) => return not_listening(&e),
        };
        listener.prepare().unwrap();
        let Bound::Tcp(addr) = listener.bound().unwrap() else {
            panic!("not TCP")
        };
        assert!(listener.bound().unwrap().stays_here());
        let (stop, stopper) = UnixStream::pair().unwrap();
        let client = TcpStream::connect(addr).unwrap();
        let Accepted::Sock(sock) = listener.accept_or(&stop).unwrap() else {
            panic!("stopped")
        };
        assert!(matches!(&sock, Sock::Tcp(s) if s.nodelay().unwrap()));
        (&client).write_all(b"x").unwrap();
        let mut got = [0];
        sock.read_full_by(&mut got, Instant::now() + Duration::from_secs(5))
            .unwrap();
        assert_eq!(&got, b"x");
        sock.discard_unsent();
        let waiting = std::thread::spawn(move || matches!(listener.accept_or(&stop), Ok(Accepted::Stopped)));
        std::thread::sleep(Duration::from_millis(20));
        drop(stopper);
        assert!(waiting.join().unwrap());
    }

    #[test]
    fn only_addresses_of_this_machine_stay_here() {
        crate::testing::limit();
        let stays = |text: &str| Bound::Tcp(text.parse().unwrap()).stays_here();
        assert!(stays("127.0.0.1:1"));
        assert!(stays("127.9.9.9:1"));
        assert!(stays("[::1]:1"));
        assert!(stays("[::ffff:127.0.0.1]:1"));
        assert!(!stays("0.0.0.0:1"));
        assert!(!stays("192.0.2.1:1"));
        assert!(!stays("[::]:1"));
        assert!(!stays("[2001:db8::1]:1"));
        assert!(Bound::Unix.stays_here());
    }
}
