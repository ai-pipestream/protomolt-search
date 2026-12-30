//! The dials of a channel, and who waits for them.

use std::future::{poll_fn, Future as _};
use std::io;
use std::pin::{pin, Pin};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};

use hyper::rt;
use tokio::sync::watch;
use tonic::codegen::http::Uri;
use tonic::codegen::{BoxFuture, Service, StdError};
use tonic::Status;

/// The dials of one channel, counted from 1.
pub(super) struct Dials {
    now: Mutex<Now>,
    pub(super) failed: watch::Sender<Failed>,
}

struct Now {
    /// The calls whose requests have not gone out.
    waiting: usize,
    /// The dial that is going on, or the last one.
    begun: u64,
    /// The last dial that is over, or that no call waited for at some time. Nobody drove it
    /// then, so its peer can have been given less time than it should have.
    past: u64,
    /// A call has come since the last dial was over, so the one that is going on is for it.
    /// tonic begins one for the calls that end with that failure, too.
    is_wanted: bool,
    /// The last dial that all calls have left and none had come for.
    given_up: u64,
    /// Whoever drives the dial. tonic looks for a new call only once this one is woken.
    driver: Option<Waker>,
}

/// The last dial that failed while calls waited for it.
pub(super) struct Failed {
    pub(super) dial: u64,
    pub(super) why: Status,
}

impl Dials {
    pub(super) fn new() -> Self {
        let now = Mutex::new(Now {
            waiting: 0,
            begun: 0,
            past: 0,
            is_wanted: false,
            given_up: 0,
            driver: None,
        });
        let dial = 0;
        let why = Status::ok("");
        let failed = watch::Sender::new(Failed { dial, why });
        Self { now, failed }
    }

    fn now(&self) -> MutexGuard<'_, Now> {
        self.now.lock().expect("no holder of this lock panics")
    }

    pub(super) fn counting<C>(self: &Arc<Self>, connector: C) -> Counting<C> {
        let dials = Arc::clone(self);
        Counting { connector, dials }
    }

    /// The dial that is going on, or the last one.
    pub(super) fn last(&self) -> u64 {
        self.now().begun
    }

    pub(super) fn begin(self: &Arc<Self>) -> Dial {
        let mut now = self.now();
        now.begun += 1;
        Dial {
            number: now.begun,
            dials: Arc::clone(self),
        }
    }
}

/// One dial, and the connection that comes of it.
pub(super) struct Dial {
    number: u64,
    dials: Arc<Dials>,
}

impl Dial {
    /// And else wakes who asks once the calls have left.
    fn error_if_left(&self, cx: &Context<'_>) -> io::Result<()> {
        let mut now = self.dials.now();
        if self.number > now.given_up {
            now.driver = Some(cx.waker().clone());
            return Ok(());
        }
        let why = "no call has asked for this connection";
        Err(io::Error::new(io::ErrorKind::ConnectionAborted, why))
    }
}

impl Drop for Dial {
    fn drop(&mut self) {
        let mut now = self.dials.now();
        now.past = now.past.max(self.number);
        if self.number == now.begun {
            now.is_wanted = false;
        }
    }
}

/// Counts the dials that `connector` begins, and ends those that none came for.
pub(super) struct Counting<C> {
    connector: C,
    dials: Arc<Dials>,
}

impl<C> Service<Uri> for Counting<C>
where
    C: Service<Uri>,
    C::Response: Send + 'static,
    C::Future: Send + 'static,
    C::Error: Into<StdError>,
{
    type Response = Dialed<C::Response>;
    type Error = StdError;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.connector.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        let dial = self.dials.begin();
        // Without TLS, a connection is up before its peer says anything.
        let is_silent = uri.scheme_str() == Some("https");
        let connected = self.connector.call(uri);
        Box::pin(async move {
            let mut connected = pin!(connected);
            let io = poll_fn(|cx| {
                dial.error_if_left(cx)?;
                connected.as_mut().poll(cx).map_err(Into::into)
            });
            let io = io.await?;
            Ok(Dialed {
                io,
                dial,
                is_silent,
            })
        })
    }
}

/// The stream of a dial. It fails if it is given up before the peer said a word.
pub(super) struct Dialed<S> {
    io: S,
    dial: Dial,
    /// The peer has yet to say something, and the connection is not up before.
    is_silent: bool,
}

impl<S: rt::Read + Unpin> rt::Read for Dialed<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: rt::ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        if self.is_silent {
            self.dial.error_if_left(cx)?;
        }
        let read = Pin::new(&mut self.io).poll_read(cx, buf);
        self.is_silent &= read.is_pending();
        read
    }
}

impl<S: rt::Write + Unpin> rt::Write for Dialed<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }
}

/// A call as one that waits for a dial.
pub(super) struct Seat {
    pub(super) dials: Arc<Dials>,
    /// A connection has taken the request, or the call has ended.
    is_left: AtomicBool,
}

impl Seat {
    /// With the last dial that this call has nothing to do with.
    pub(super) fn among(dials: Arc<Dials>) -> (Self, u64) {
        let past = {
            let mut now = dials.now();
            if now.waiting == 0 {
                now.past = now.begun;
            }
            now.waiting += 1;
            now.is_wanted = true;
            now.past
        };
        let is_left = AtomicBool::new(false);
        (Self { dials, is_left }, past)
    }

    /// The next dial is for this call, too.
    pub(super) fn dials_again(&self) {
        self.dials.now().is_wanted = true;
    }

    pub(super) fn is_left(&self) -> bool {
        self.is_left.load(SeqCst)
    }

    pub(super) fn leave(&self) {
        if self.is_left.swap(true, SeqCst) {
            return;
        }
        let mut now = self.dials.now();
        now.waiting -= 1;
        if now.waiting == 0 {
            now.past = now.begun;
            // One that a call came for goes on with the next call. A peer that answers
            // later than each of its callers waits would never be reached otherwise.
            if now.is_wanted {
                return;
            }
            now.given_up = now.begun;
            let driver = now.driver.take();
            drop(now);
            driver.inspect(Waker::wake_by_ref);
        }
    }
}
