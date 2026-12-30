//! What the operating system knows of a TCP connection.

use std::time::Duration;

use tokio::net::TcpStream;

/// Everything that the kernel tells of `tcp`.
#[cfg(target_os = "linux")]
fn info(tcp: &TcpStream) -> libc::tcp_info {
    use std::os::fd::AsRawFd;

    let mut info = std::mem::MaybeUninit::<libc::tcp_info>::zeroed();
    let size = std::mem::size_of::<libc::tcp_info>();
    let mut size = libc::socklen_t::try_from(size).expect("a small structure");
    let (level, option) = (libc::IPPROTO_TCP, libc::TCP_INFO);
    let to = info.as_mut_ptr().cast();
    // SAFETY: the kernel writes at most `size` bytes to where `to` leads, and the stream
    // keeps its descriptor open. The structure holds integers only, so what is left at zero
    // is valid.
    unsafe {
        libc::getsockopt(tcp.as_raw_fd(), level, option, to, &mut size);
        info.assume_init()
    }
}

/// Whether the other end of `tcp` has not confirmed what was sent to it, or not said whether
/// it has room again when it was asked. One that is there does both at once, also when it
/// takes nothing for a while.
#[cfg(target_os = "linux")]
pub(crate) fn is_unanswered(tcp: &TcpStream) -> bool {
    let info = info(tcp);
    info.tcpi_unacked > 0 || info.tcpi_probes > 0
}

/// Elsewhere nobody knows.
#[cfg(not(target_os = "linux"))]
pub(crate) fn is_unanswered(_tcp: &TcpStream) -> bool {
    false
}

/// The attempts in a row that the other end of `tcp` has not answered: to send something
/// again, to learn whether it has room, or whether it is there ([`ask_each`]).
#[cfg(target_os = "linux")]
pub(crate) fn attempts_without_answer(tcp: &TcpStream) -> u8 {
    let info = info(tcp);
    info.tcpi_retransmits.max(info.tcpi_probes)
}

/// Elsewhere nobody knows.
#[cfg(not(target_os = "linux"))]
pub(crate) fn attempts_without_answer(_tcp: &TcpStream) -> u8 {
    0
}

/// Let the kernel ask the other end each `interval`, in whole seconds, whether it is there,
/// while nothing else is on its way. The program at the other end learns nothing of it.
#[cfg(target_os = "linux")]
pub(crate) fn ask_each(tcp: &TcpStream, interval: Duration) {
    let seconds = libc::c_int::try_from(interval.as_secs()).unwrap_or(libc::c_int::MAX);
    set(tcp, libc::IPPROTO_TCP, libc::TCP_KEEPIDLE, seconds);
    set(tcp, libc::IPPROTO_TCP, libc::TCP_KEEPINTVL, seconds);
    set(tcp, libc::SOL_SOCKET, libc::SO_KEEPALIVE, 1);
}

/// End what [`ask_each`] began.
#[cfg(target_os = "linux")]
pub(crate) fn ask_no_more(tcp: &TcpStream) {
    set(tcp, libc::SOL_SOCKET, libc::SO_KEEPALIVE, 0);
}

#[cfg(target_os = "linux")]
fn set(tcp: &TcpStream, level: libc::c_int, option: libc::c_int, value: libc::c_int) {
    use std::os::fd::AsRawFd;

    let size = std::mem::size_of_val(&value);
    let size = libc::socklen_t::try_from(size).expect("one number");
    let from = std::ptr::from_ref(&value).cast();
    // SAFETY: the kernel reads one number from where `from` leads, and the stream keeps its
    // descriptor open.
    unsafe { libc::setsockopt(tcp.as_raw_fd(), level, option, from, size) };
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn ask_each(_tcp: &TcpStream, _interval: Duration) {}

#[cfg(not(target_os = "linux"))]
pub(crate) fn ask_no_more(_tcp: &TcpStream) {}

/// Nothing reaches `tcp` from now on, as when its host has lost the network. The other end
/// does not learn of it.
#[cfg(all(test, target_os = "linux"))]
pub(crate) fn cut_off(tcp: &impl std::os::fd::AsRawFd) {
    let mut keep_nothing = libc::sock_filter {
        code: u16::try_from(libc::BPF_RET | libc::BPF_K).unwrap(),
        jt: 0,
        jf: 0,
        k: 0,
    };
    let program = libc::sock_fprog {
        len: 1,
        filter: &mut keep_nothing,
    };
    let (level, option) = (libc::SOL_SOCKET, libc::SO_ATTACH_FILTER);
    let (from, size) = (std::ptr::from_ref(&program).cast(), size_of_val(&program));
    let size = libc::socklen_t::try_from(size).unwrap();
    // SAFETY: the kernel copies the program of one step, which lives until the call returns,
    // and the socket is open.
    let set = unsafe { libc::setsockopt(tcp.as_raw_fd(), level, option, from, size) };
    assert_eq!(set, 0);
}
