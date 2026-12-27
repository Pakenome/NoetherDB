use std::io;
use std::sync::mpsc::{SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::time::timeout;

use crate::Settings;
use crate::protocol::{
    ErrorCode, LEN, MAX_FRAME, MAX_VALUE_ANSWER, Refused, Request, Response, frame_len,
};
use crate::work::{Job, lock};

/// Time to wait for the client to close its side. Closing with bytes still to read
/// would make the system throw away the last answers.
const LINGER: Duration = Duration::from_secs(1);
const BUFFER: usize = 8 << 10;
/// Room for any answer without data.
const SMALL_ANSWER: usize = 64;

/// What every connection uses.
pub(crate) struct Shared {
    pub(crate) jobs: SyncSender<Job>,
    pub(crate) memory: Arc<Semaphore>,
    pub(crate) settings: Settings,
    pub(crate) stopped: watch::Receiver<bool>,
}

/// An answer on its way to the client.
struct Answer {
    id: u64,
    frame: Vec<u8>,
    _memory: Option<OwnedSemaphorePermit>,
    _slot: OwnedSemaphorePermit,
}

/// Where the answer to one request goes. Holds what the request takes up until the
/// answer is sent.
pub(crate) struct Reply {
    id: u64,
    answers: UnboundedSender<Answer>,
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
pub(crate) async fn serve(stream: TcpStream, shared: &Shared) {
    // Without it, small answers could wait for others.
    let _ = stream.set_nodelay(true);
    let (input, mut output) = stream.into_split();
    let mut input = BufReader::with_capacity(BUFFER, input);
    let (answers, to_send) = unbounded_channel();
    let pending = Pending::default();
    let mut stopped = shared.stopped.clone();
    let sent = {
        let send = send(
            &mut output,
            to_send,
            &pending,
            shared.settings.answer_deadline,
        );
        tokio::pin!(send);
        let receive = receive(&mut input, answers, &pending, shared);
        let still_open = tokio::select! {
            () = receive => true,
            _ = stopped.wait_for(|stopped| *stopped) => true,
            // The client does not receive answers, so there is no point in going on.
            _ = &mut send => false,
        };
        // It ends once every request already received has its answer.
        still_open && send.await.is_ok()
    };
    if sent && output.shutdown().await.is_ok() {
        let _ = timeout(LINGER, discard(&mut input)).await;
    }
}

async fn discard(input: &mut BufReader<OwnedReadHalf>) -> io::Result<()> {
    let mut buffer = [0; 1024];
    while input.read(&mut buffer).await? > 0 {}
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
        timeout(deadline, output.write_all(&answer.frame)).await??;
    }
    Ok(())
}

async fn receive(
    input: &mut BufReader<OwnedReadHalf>,
    answers: UnboundedSender<Answer>,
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
            memory: None,
            slot,
        };
        let frame = match read_frame(input, &shared.settings).await {
            Ok(Ok(frame)) => frame,
            Ok(Err(code)) => return reply(0).send(&Response::Error(code)),
            // The client left or took too long.
            Err(_) => return,
        };
        let (id, needed) = match Request::decode(&frame) {
            Ok((id, request)) => (id, needed(&request)),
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
                reply.send(&Response::Error(code));
                match code.closes_connection() {
                    true => return,
                    false => continue,
                }
            }
        };
        let memory = Arc::clone(&shared.memory).try_acquire_many_owned(needed as u32);
        let Ok(memory) = memory else {
            reply.send(&Response::Error(ErrorCode::Busy));
            continue;
        };
        reply.memory = Some(memory);
        match shared.jobs.try_send(Job { frame, reply }) {
            Ok(()) => {}
            Err(TrySendError::Full(job) | TrySendError::Disconnected(job)) => {
                job.reply.send(&Response::Error(ErrorCode::Busy));
            }
        }
    }
}

/// Largest answer to a request, in bytes.
fn needed(request: &Request<'_>) -> Result<usize, ErrorCode> {
    match request {
        Request::Get { .. } => Ok(MAX_VALUE_ANSWER),
        Request::Scan { .. } => Ok(MAX_FRAME),
        Request::Put { .. } | Request::Delete { .. } => Ok(SMALL_ANSWER),
        // There are no users yet.
        Request::Login { .. } => Err(ErrorCode::LoginFailed),
    }
}

/// Reads a frame, without its length field. The outer error means that the
/// connection is of no more use.
async fn read_frame(
    input: &mut BufReader<OwnedReadHalf>,
    settings: &Settings,
) -> io::Result<Result<Vec<u8>, ErrorCode>> {
    let first = timeout(settings.idle, input.read_u8()).await??;
    let rest = async {
        let mut field = [first; LEN];
        input.read_exact(&mut field[1..]).await?;
        let len = match frame_len(field, MAX_FRAME) {
            Ok(len) => len,
            Err(code) => return Ok(Err(code)),
        };
        let mut frame = vec![0; len];
        input.read_exact(&mut frame).await?;
        Ok(Ok(frame))
    };
    timeout(settings.frame_deadline, rest).await?
}
