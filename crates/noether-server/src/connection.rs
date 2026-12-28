use std::net::IpAddr;
use std::sync::mpsc::{SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use std::{io, mem};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch};
use tokio::time::{Instant, timeout, timeout_at};
use zeroize::Zeroizing;

use crate::Settings;
use crate::access::{Access, Rights};
use crate::input::Input;
use crate::login::{LoggedIn, Logins};
use crate::protocol::{
    ErrorCode, LEN, MAX_FRAME, MAX_FRAME_BEFORE_LOGIN, MAX_VALUE, Refused, Request, Response,
    frame_len,
};
use crate::users::{Session, SessionOwner};
use crate::work::{Job, lock};

/// Time to wait for the client to close its side. Closing with bytes still to read
/// would make the system throw away the last answers.
const LINGER: Duration = Duration::from_secs(1);
const BUFFER: usize = 8 << 10;
/// Largest answer with one value: the length of the frame, 10 bytes of header, 4 for the
/// length of the value, and the value.
pub(crate) const MAX_VALUE_ANSWER: usize = LEN + 10 + 4 + MAX_VALUE;
/// Room for any answer without data.
const SMALL_ANSWER: usize = 64;

/// What every connection uses.
pub(crate) struct Shared {
    pub(crate) jobs: SyncSender<Job>,
    pub(crate) memory: Arc<Semaphore>,
    pub(crate) settings: Settings,
    /// Without it, connections start as if they had logged in.
    pub(crate) logins: Option<Arc<Logins>>,
    pub(crate) stopped: watch::Receiver<bool>,
}

/// An answer on its way to the client.
struct Answer {
    id: u64,
    frame: Vec<u8>,
    share: Option<OwnedSemaphorePermit>,
    _memory: Option<OwnedSemaphorePermit>,
    _slot: OwnedSemaphorePermit,
}

/// Where the answer to one request goes. Holds what the request takes up until the
/// answer is sent.
pub(crate) struct Reply {
    id: u64,
    answers: UnboundedSender<Answer>,
    /// Place in the part of the queue that the user has.
    share: Option<OwnedSemaphorePermit>,
    memory: Option<OwnedSemaphorePermit>,
    slot: OwnedSemaphorePermit,
}

impl Reply {
    /// Nobody is waiting for the answer anymore.
    pub(crate) fn is_abandoned(&self) -> bool {
        self.answers.is_closed()
    }

    pub(crate) fn send(mut self, response: &Response<'_>) {
        let mut frame = Vec::new();
        if let Err(code) = response.encode(self.id, &mut frame) {
            let error = Response::Error(code).encode(self.id, &mut frame);
            error.expect("an error always fits");
        }
        // The request is gone and the answer has its real size now.
        if let Some(memory) = &mut self.memory {
            let unused = memory.num_permits().saturating_sub(frame.capacity());
            drop(memory.split(unused));
        }
        // It fails only if the connection is closed.
        let _ = self.answers.send(Answer {
            id: self.id,
            frame,
            share: self.share,
            _memory: self.memory,
            _slot: self.slot,
        });
    }
}

/// Identifiers of the requests still without an answer.
#[derive(Default)]
struct Pending(Mutex<Vec<u64>>);

impl Pending {
    fn add(&self, id: u64) -> bool {
        let mut ids = lock(&self.0);
        let is_new = !ids.contains(&id);
        if is_new {
            ids.push(id);
        }
        is_new
    }

    fn remove(&self, id: u64) {
        lock(&self.0).retain(|other| *other != id);
    }
}

/// Answers one client until it leaves, breaks the protocol or runs out of time.
pub(crate) async fn serve(stream: TcpStream, ip: IpAddr, shared: &Shared) {
    // Without it, small answers could wait for others.
    let _ = stream.set_nodelay(true);
    let (mut input, mut output) = stream.into_split();
    let (answers, to_send) = unbounded_channel();
    let pending = Pending::default();
    let mut stopped = shared.stopped.clone();
    let everything = SessionOwner::new(Access::Everything);
    let (to_watch, session) = oneshot::channel::<Session>();
    let ended = async {
        match session.await {
            Ok(mut session) => session.ended().await,
            // It never logged in.
            Err(_) => std::future::pending().await,
        }
    };
    tokio::pin!(ended);
    let sent = {
        let send = send(
            &mut output,
            to_send,
            &pending,
            shared.settings.answer_deadline,
        );
        tokio::pin!(send);
        let receive = async {
            let logged_in = match &shared.logins {
                Some(logins) => log_in(&mut input, ip, logins, &answers, &pending, shared)
                    .await
                    .map(|LoggedIn { session, share }| (session, Some(share))),
                None => Some((everything.session(), None)),
            };
            if let Some((session, share)) = logged_in {
                let _ = to_watch.send(session.clone());
                let mut input = Input::new(&mut input, BUFFER);
                let share = share.as_ref();
                receive(&mut input, &session, share, &answers, &pending, shared).await;
            }
            // Without it, `send` would wait for more answers.
            drop(answers);
        };
        let still_open = tokio::select! {
            // First, so that nothing else is sent to a user who can no longer be here.
            biased;
            () = &mut ended => false,
            () = receive => true,
            _ = stopped.wait_for(|stopped| *stopped) => true,
            // The client does not receive answers, so there is no point in going on.
            _ = &mut send => false,
        };
        // It ends once every request already received has its answer.
        still_open
            && tokio::select! {
                biased;
                () = &mut ended => false,
                sent = &mut send => sent.is_ok(),
            }
    };
    if sent && output.shutdown().await.is_ok() {
        let _ = timeout(LINGER, discard(&mut input)).await;
    }
}

async fn discard(input: &mut OwnedReadHalf) -> io::Result<()> {
    // What nobody read can have a password.
    let mut buffer = Zeroizing::new([0; 1024]);
    while input.read(&mut buffer[..]).await? > 0 {}
    Ok(())
}

async fn send(
    output: &mut OwnedWriteHalf,
    mut answers: UnboundedReceiver<Answer>,
    pending: &Pending,
    deadline: Duration,
) -> io::Result<()> {
    while let Some(answer) = answers.recv().await {
        // From here on, the client can see the answer and use the identifier again.
        pending.remove(answer.id);
        // So its place has to be free already, or another request could find it taken.
        drop(answer.share);
        timeout(deadline, output.write_all(&answer.frame)).await??;
    }
    Ok(())
}

/// Answers nothing but logins, until one is accepted. Returns nothing if the
/// connection has to end.
async fn log_in(
    input: &mut OwnedReadHalf,
    ip: IpAddr,
    logins: &Arc<Logins>,
    answers: &UnboundedSender<Answer>,
    pending: &Pending,
    shared: &Shared,
) -> Option<LoggedIn> {
    let slots = Arc::new(Semaphore::new(shared.settings.requests_per_connection));
    let mut deadline = Instant::now() + shared.settings.login_deadline;
    loop {
        // Directly from the connection, because a buffer would keep the password.
        let mut frame = Zeroizing::new(Vec::new());
        let reading = async {
            let slot = Arc::clone(&slots).acquire_owned().await;
            let slot = slot.expect("it is never closed");
            let first = input.read_u8().await?;
            let read = read_rest(input, first, MAX_FRAME_BEFORE_LOGIN, &mut frame).await?;
            io::Result::Ok((slot, read))
        };
        let Ok(Ok((slot, read))) = timeout_at(deadline, reading).await else {
            return None;
        };
        let reply = |id| Reply {
            id,
            answers: answers.clone(),
            share: None,
            memory: None,
            slot,
        };
        let (id, refused) = match read.map(|()| Request::decode(&frame)) {
            Err(code) => (0, Some(code)),
            Ok(Ok((id, Request::Login { .. }))) => (id, None),
            Ok(Ok((id, _))) => (id, Some(ErrorCode::LoginRequired)),
            Ok(Err(Refused { id, code })) => match code {
                ErrorCode::LoginFailed => (id, Some(code)),
                _ if code.closes_connection() => (id, Some(code)),
                // Whatever else is wrong with the request does not matter yet.
                _ => (id, Some(ErrorCode::LoginRequired)),
            },
        };
        if id != 0 && !pending.add(id) {
            reply(0).send(&Response::Error(ErrorCode::Malformed));
            return None;
        }
        if let Some(code) = refused {
            reply(id).send(&Response::Error(code));
            if code.closes_connection() {
                return None;
            }
            continue;
        }
        let begin = Instant::now();
        let attempt = tokio::select! {
            attempt = logins.attempt(frame, ip) => attempt,
            // A password already being checked still counts. One that waits was not
            // checked, so whoever comes back finds the same wait.
            () = client_left(input) => return None,
        };
        match attempt {
            Ok(logged_in) => {
                reply(id).send(&Response::Done);
                return Some(logged_in);
            }
            Err(denied) => {
                reply(id).send(&Response::Error(denied.code));
                // Only a wrong password starts it again, or a client could stay forever
                // without logging in. Otherwise, the time spent here does not count.
                deadline = match denied.verified {
                    true => Instant::now() + shared.settings.login_deadline,
                    false => deadline + begin.elapsed(),
                };
            }
        }
    }
}

/// Ends when the client closes the connection, or only its side of it. If the client
/// sent more after the login, that can no longer be seen, and this never ends.
async fn client_left(input: &mut OwnedReadHalf) {
    // Takes nothing from what is still to be read.
    if let Ok(1..) = input.peek(&mut [0]).await {
        std::future::pending().await
    }
}

async fn receive(
    input: &mut Input<&mut OwnedReadHalf>,
    session: &Session,
    share: Option<&Arc<Semaphore>>,
    answers: &UnboundedSender<Answer>,
    pending: &Pending,
    shared: &Shared,
) {
    let slots = Arc::new(Semaphore::new(shared.settings.requests_per_connection));
    loop {
        let slot = Arc::clone(&slots).acquire_owned().await;
        let slot = slot.expect("it is never closed");
        let reply = |id| Reply {
            id,
            answers: answers.clone(),
            share: None,
            memory: None,
            slot,
        };
        let mut frame = match read_frame(input, &shared.settings).await {
            Ok(Ok(frame)) => frame,
            Ok(Err(code)) => return reply(0).send(&Response::Error(code)),
            // The client left or took too long.
            Err(_) => return,
        };
        let (id, needed) = match Request::decode(&frame) {
            // From here on, the request is accepted. A change of access that returned
            // before this is already seen.
            Ok((id, request)) => match session.with_access(|access| check(&request, access)) {
                Some(checked) => (id, checked),
                None => return,
            },
            Err(Refused { id, code }) => (id, Err(code)),
        };
        // Zero comes only with an error that closes the connection.
        if id != 0 && !pending.add(id) {
            return reply(0).send(&Response::Error(ErrorCode::Malformed));
        }
        let mut reply = reply(id);
        let needed = match needed {
            Ok(needed) => needed + frame.len(),
            Err(code) => {
                // It can be a login that came too late, even if it is malformed. The
                // frame is wiped when it is dropped.
                input.wipe();
                reply.send(&Response::Error(code));
                match code.closes_connection() {
                    true => return,
                    false => continue,
                }
            }
        };
        // Before the memory, so that a user over their part takes nothing from others.
        match share.map(|share| Arc::clone(share).try_acquire_owned()) {
            Some(Err(_)) => {
                reply.send(&Response::Error(ErrorCode::Busy));
                continue;
            }
            place => reply.share = place.and_then(Result::ok),
        }
        let memory = Arc::clone(&shared.memory).try_acquire_many_owned(needed as u32);
        let Ok(memory) = memory else {
            reply.send(&Response::Error(ErrorCode::Busy));
            continue;
        };
        reply.memory = Some(memory);
        // No longer wiped: requests for data have no password.
        let frame = mem::take(&mut *frame);
        match shared.jobs.try_send(Job { frame, reply }) {
            Ok(()) => {}
            Err(TrySendError::Full(job) | TrySendError::Disconnected(job)) => {
                job.reply.send(&Response::Error(ErrorCode::Busy));
            }
        }
    }
}

/// The only place where permissions are checked. Every request passes here before it
/// reaches the storage. Returns the size of its largest answer, in bytes.
///
/// A namespace that does not exist is refused here too, unless access to it was granted.
/// So neither the answer nor its time tells whether a namespace exists.
fn check(request: &Request<'_>, access: &Access) -> Result<usize, ErrorCode> {
    let read = Rights {
        read: true,
        write: false,
    };
    let write = Rights {
        read: false,
        write: true,
    };
    let (namespace, needed, largest) = match *request {
        Request::Get { namespace, .. } => (namespace, read, MAX_VALUE_ANSWER),
        Request::Scan { namespace, .. } => (namespace, read, MAX_FRAME),
        Request::Put { namespace, .. } | Request::Delete { namespace, .. } => {
            (namespace, write, SMALL_ANSWER)
        }
        // Without login, or after it. A connection logs in only once.
        Request::Login { .. } => return Err(ErrorCode::LoginFailed),
    };
    match access.allows(namespace, needed) {
        true => Ok(largest),
        false => Err(ErrorCode::NoAccess),
    }
}

/// Reads a frame, without its length field. The outer error means that the
/// connection is of no more use.
async fn read_frame(
    input: &mut Input<&mut OwnedReadHalf>,
    settings: &Settings,
) -> io::Result<Result<Zeroizing<Vec<u8>>, ErrorCode>> {
    let first = timeout(settings.idle, input.read_u8()).await??;
    let mut frame = Zeroizing::new(Vec::new());
    let rest = read_rest(input, first, MAX_FRAME, &mut frame);
    let read = timeout(settings.frame_deadline, rest).await??;
    Ok(read.map(|()| frame))
}

/// Reads a frame after its first byte. `max` is the largest whole frame, checked before
/// any memory is reserved.
async fn read_rest(
    input: &mut (impl AsyncRead + Unpin),
    first: u8,
    max: usize,
    frame: &mut Vec<u8>,
) -> io::Result<Result<(), ErrorCode>> {
    let mut field = [first; LEN];
    input.read_exact(&mut field[1..]).await?;
    let len = match frame_len(field, max) {
        Ok(len) => len,
        Err(code) => return Ok(Err(code)),
    };
    *frame = vec![0; len];
    input.read_exact(frame).await?;
    Ok(Ok(()))
}
