//! Tests that take away a file's permissions, also for the superuser.

use std::io::Error;

/// A thread for which file permissions count, as they do for an ordinary user.
/// Ends when it is dropped.
#[derive(Debug)]
#[must_use]
pub struct FileModesCount {
    #[cfg(target_os = "linux")]
    before: linux::Capabilities,
    /// It is about the thread that made it.
    _here: std::marker::PhantomData<*const ()>,
}

impl FileModesCount {
    /// From here on this thread and those it starts are refused what a file's permissions
    /// don't allow its owner. Start it before the runtime whose threads are to be refused.
    #[cfg(target_os = "linux")]
    pub fn begin() -> Self {
        let before = linux::get();
        let mut after = before;
        after.0[0].effective &= !linux::PASS_OVER_FILE_MODES;
        linux::set(after);
        Self {
            before,
            _here: std::marker::PhantomData,
        }
    }

    /// There is no way to do it here, so the superuser is told to go away.
    #[cfg(not(target_os = "linux"))]
    pub fn begin() -> Self {
        // SAFETY: `geteuid` takes nothing and can't fail.
        let user = unsafe { libc::geteuid() };
        assert_ne!(user, 0, "run this test as an ordinary user");
        Self {
            _here: std::marker::PhantomData,
        }
    }
}

#[cfg(target_os = "linux")]
impl Drop for FileModesCount {
    fn drop(&mut self) {
        linux::set(self.before);
    }
}

#[cfg(target_os = "linux")]
mod linux {
    use super::Error;

    /// `CAP_DAC_OVERRIDE` and `CAP_DAC_READ_SEARCH`.
    pub const PASS_OVER_FILE_MODES: u32 = 1 << 1 | 1 << 2;

    /// `_LINUX_CAPABILITY_VERSION_3`, whose sets have two words each.
    const VERSION: u32 = 0x2008_0522;

    #[repr(C)]
    struct Header {
        version: u32,
        /// 0 is the calling thread.
        thread: i32,
    }

    #[repr(C)]
    #[derive(Clone, Copy, Debug, Default)]
    pub struct Word {
        pub effective: u32,
        permitted: u32,
        inheritable: u32,
    }

    #[derive(Clone, Copy, Debug, Default)]
    pub struct Capabilities(pub [Word; 2]);

    const HERE: Header = Header {
        version: VERSION,
        thread: 0,
    };

    pub fn get() -> Capabilities {
        let mut of = Capabilities::default();
        // SAFETY: both pointers live through the call, and version 3 writes two words.
        let done = unsafe { libc::syscall(libc::SYS_capget, &HERE, of.0.as_mut_ptr()) };
        assert_eq!(done, 0, "capget: {}", Error::last_os_error());
        of
    }

    pub fn set(to: Capabilities) {
        // SAFETY: both pointers live through the call, and version 3 reads two words.
        let done = unsafe { libc::syscall(libc::SYS_capset, &HERE, to.0.as_ptr()) };
        assert_eq!(done, 0, "capset: {}", Error::last_os_error());
    }
}
