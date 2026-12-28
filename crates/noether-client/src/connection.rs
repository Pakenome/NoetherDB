//! One connection, shared by all the requests.
//!
//! A task reads the answers and writes the requests. What each side knows about a request
//! is in [`State`], under one lock, so there is never a doubt about whether a request was
//! already sent when its deadline ends, its future is dropped, or the connection fails.

use std::collections::HashMap;
use std::io;
use std::ops::Bound;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use noether_protocol::{ErrorCode, LEN, MAX_FRAME, Request, Response, frame_len};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};
use tokio::time::timeout;

use crate::client::Scan;
use crate::error::Error;

/// Requests without an answer. With more, the server would stop reading.
const IN_FLIGHT: usize = 32;
/// Time for a frame that started to end, in both directions.
const FRAME_DEADLINE: Duration = Duration::from_secs(10);
/// Time to read what is left when nothing more can be sent.
const LAST_ANSWERS: Duration = Duration::from_secs(1);

type Bytes = Bound<Vec<u8>>;

/// What the server answered, already compared with the request.
pub(crate) enum Answer {
    Done,
    Value(Option<Vec<u8>>),
    Items(Scan),
}

/// What an answer has to match.
enum Asked {
    Write,
    Get,
    Scan {
        start: Bytes,
        end: Bytes,
        limit: usize,
    },
}

struct Entry {
    asked: Asked,
    /// The request, until it starts to be sent.
    frame: Option<Vec<u8>>,
    /// Nobody may be waiting at the other side.
    answer: oneshot::Sender<Result<Answer, Error>>,
    _place: OwnedSemaphorePermit,
}

impl Entry {
    /// Ends the request with an error that is not the answer to it.
    fn fail(self, cause: Error) {
        let is_unknown = self.frame.is_none() && matches!(self.asked, Asked::Write);
        let _ = self.answer.send(Err(match is_unknown {
            true => Error::UnknownOutcome(Box::new(cause)),
            false => cause,
        }));
    }
}

#[derive(Default)]
struct State {
    last_id: u64,
    entries: HashMap<u64, Entry>,
    /// Why the connection ended.
    ended: Option<Error>,
}

struct Shared {
    state: Mutex<State>,
    places: Arc<Semaphore>,
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Ends every request, and the ones to come. Only the first reason counts.
    fn end(&self, cause: Error) {
        let mut state = self.state();
        if state.ended.is_none() {
            state.ended = Some(cause.clone());
        }
        for (_, entry) in state.entries.drain() {
            entry.fail(cause.clone());
        }
        self.places.close();
    }

    fn why_ended(&self) -> Error {
        self.state().ended.clone().unwrap_or(Error::Disconnected)
    }

    /// Takes the request to send it. `None` if nobody wants it anymore.
    fn start_sending(&self, id: u64) -> Option<Vec<u8>> {
        self.state().entries.get_mut(&id)?.frame.take()
    }

    /// Gives an answer to its request. An error ends the connection.
    fn receive(&self, frame: &[u8]) -> Result<(), Error> {
        let (id, response) = Response::decode(frame).map_err(|_| Error::Protocol)?;
        // With or without a request, the others will not have an answer either.
        if let Response::Error(code) = response
            && code.closes_connection()
        {
            return Err(Error::Closed(code));
        }
        let mut state = self.state();
        let entry = state.entries.get(&id).ok_or(Error::Protocol)?;
        // An answer to something that was not even sent.
        if entry.frame.is_some() {
            return Err(Error::Protocol);
        }
        // If it does not match, the entry stays, and ends with the connection.
        let answer = entry.asked.check(response).ok_or(Error::Protocol)?;
        if let Some(entry) = state.entries.remove(&id) {
            let _ = entry.answer.send(answer);
        }
        Ok(())
    }
}

impl Asked {
    fn new(request: &Request<'_>) -> Self {
        let owned = |bound: Bound<&[u8]>| bound.map(<[u8]>::to_vec);
        match *request {
            Request::Get { .. } => Asked::Get,
            Request::Scan {
                start, end, limit, ..
            } => Asked::Scan {
                start: owned(start),
                end: owned(end),
                limit: limit as usize,
            },
            Request::Put { .. } | Request::Delete { .. } | Request::Login { .. } => Asked::Write,
        }
    }

    /// `None` if the response cannot be the answer to this.
    fn check(&self, response: Response<'_>) -> Option<Result<Answer, Error>> {
        Some(Ok(match (self, response) {
            (_, Response::Error(code)) => return Some(Err(self.refused(code))),
            (_, Response::UnknownError(code)) => {
                let error = Error::RefusedWithUnknownCode(code);
                return Some(Err(match self {
                    // It can be anything, even a failure in the middle.
                    Asked::Write => Error::UnknownOutcome(Box::new(error)),
                    _ => error,
                }));
            }
            (Asked::Write, Response::Done) => Answer::Done,
            (Asked::Get, Response::Value(value)) => Answer::Value(Some(value.to_vec())),
            (Asked::Get, Response::NotFound) => Answer::Value(None),
            (Asked::Scan { start, end, limit }, Response::Items { items, more }) => {
                let is_after = items.first().is_none_or(|(key, _)| match start {
                    Bound::Unbounded => true,
                    Bound::Included(start) => *key >= &start[..],
                    Bound::Excluded(start) => *key > &start[..],
                });
                let is_before = items.last().is_none_or(|(key, _)| match end {
                    Bound::Unbounded => true,
                    Bound::Included(end) => *key <= &end[..],
                    Bound::Excluded(end) => *key < &end[..],
                });
                let is_sorted = items.is_sorted_by(|(one, _), (next, _)| one < next);
                if items.len() > *limit || !is_after || !is_before || !is_sorted {
                    return None;
                }
                let items = items.into_iter().map(|(k, v)| (k.to_vec(), v.to_vec()));
                Answer::Items(Scan {
                    items: items.collect(),
                    more,
                })
            }
            _ => return None,
        }))
    }

    fn refused(&self, code: ErrorCode) -> Error {
        let error = Error::Refused(code);
        match (self, code) {
            // The only code that does not tell whether the write was made.
            (Asked::Write, ErrorCode::Internal) => Error::UnknownOutcome(Box::new(error)),
            _ => error,
        }
    }
}

/// A request that is waiting. When it is dropped, nobody is waiting anymore: if it was not
/// sent, it never will be. Otherwise, it keeps its place until the answer comes.
struct Waiting<'a> {
    shared: &'a Shared,
    id: u64,
    answer: oneshot::Receiver<Result<Answer, Error>>,
}

impl Waiting<'_> {
    /// Whether it was already sent, at least in part, and has no answer yet.
    fn give_up(&self) -> bool {
        let mut state = self.shared.state();
        match state.entries.get(&self.id) {
            Some(entry) if entry.frame.is_some() => {
                state.entries.remove(&self.id);
                false
            }
            Some(_) => true,
            None => false,
        }
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.give_up();
    }
}

/// The side of the clients. The connection closes when it is dropped.
pub(crate) struct Connection {
    shared: Arc<Shared>,
    to_send: UnboundedSender<u64>,
}

impl Connection {
    pub(crate) fn start(
        input: impl AsyncRead + Send + Unpin + 'static,
        output: impl AsyncWrite + Send + Unpin + 'static,
    ) -> Self {
        let shared = Arc::new(Shared {
            state: Mutex::default(),
            places: Arc::new(Semaphore::new(IN_FLIGHT)),
        });
        let (to_send, requests) = unbounded_channel();
        let running = Running(Arc::clone(&shared));
        tokio::spawn(async move {
            let receiving = receive(input, &running.0);
            tokio::pin!(receiving);
            let cause = tokio::select! {
                cause = &mut receiving => cause,
                sent = send(output, requests, &running.0) => match sent {
                    Ok(()) => Error::Disconnected,
                    // The last answers, and why the server closed, can still be on the way.
                    Err(_) => timeout(LAST_ANSWERS, receiving)
                        .await
                        .unwrap_or(Error::Disconnected),
                },
            };
            running.0.end(cause);
        });
        Connection { shared, to_send }
    }

    pub(crate) async fn ask(&self, request: Request<'_>, limit: Duration) -> Result<Answer, Error> {
        request.check().map_err(Error::Invalid)?;
        let is_write = matches!(request, Request::Put { .. } | Request::Delete { .. });
        let mut waiting = None;
        let asking = async {
            let place = Arc::clone(&self.shared.places).acquire_owned().await;
            let place = place.map_err(|_| self.shared.why_ended())?;
            let waiting = waiting.insert(self.add(request, place)?);
            // It fails only if the task ended, which ends every request.
            let _ = self.to_send.send(waiting.id);
            // The sender is dropped only after it is used.
            let answer = (&mut waiting.answer).await;
            answer.unwrap_or(Err(Error::Disconnected))
        };
        if let Ok(result) = timeout(limit, asking).await {
            return result;
        }
        let Some(mut waiting) = waiting else {
            return Err(Error::Timeout);
        };
        if waiting.give_up() {
            return Err(match is_write {
                true => Error::UnknownOutcome(Box::new(Error::Timeout)),
                false => Error::Timeout,
            });
        }
        // Either it was never sent, or the answer came right at the end.
        waiting.answer.try_recv().unwrap_or(Err(Error::Timeout))
    }

    fn add(&self, request: Request<'_>, place: OwnedSemaphorePermit) -> Result<Waiting<'_>, Error> {
        let (sender, answer) = oneshot::channel();
        let mut state = self.shared.state();
        if let Some(cause) = &state.ended {
            return Err(cause.clone());
        }
        // It never repeats: there are not that many requests in any connection.
        state.last_id += 1;
        let id = state.last_id;
        let mut frame = Vec::new();
        request.encode(id, &mut frame).map_err(Error::Invalid)?;
        let entry = Entry {
            asked: Asked::new(&request),
            frame: Some(frame),
            answer: sender,
            _place: place,
        };
        state.entries.insert(id, entry);
        Ok(Waiting {
            shared: &self.shared,
            id,
            answer,
        })
    }
}

/// Ends the requests even if the runtime stops in the middle of the task.
struct Running(Arc<Shared>);

impl Drop for Running {
    fn drop(&mut self) {
        self.0.end(Error::Disconnected);
    }
}

/// Sends the requests, until the last client is dropped or the connection fails.
async fn send(
    mut output: impl AsyncWrite + Unpin,
    mut requests: UnboundedReceiver<u64>,
    shared: &Shared,
) -> io::Result<()> {
    while let Some(id) = requests.recv().await {
        let Some(frame) = shared.start_sending(id) else {
            continue;
        };
        // From here on, it goes whole, or the connection ends.
        timeout(FRAME_DEADLINE, output.write_all(&frame)).await??;
    }
    Ok(())
}

/// Receives the answers, until the connection fails.
async fn receive(input: impl AsyncRead + Unpin, shared: &Shared) -> Error {
    let mut input = BufReader::new(input);
    loop {
        // The server can take as long as it wants to start one.
        let Ok(first) = input.read_u8().await else {
            return Error::Disconnected;
        };
        let frame = match timeout(FRAME_DEADLINE, read_rest(&mut input, first)).await {
            Ok(Ok(Some(frame))) => frame,
            Ok(Err(_)) => return Error::Disconnected,
            Ok(Ok(None)) | Err(_) => return Error::Protocol,
        };
        if let Err(cause) = shared.receive(&frame) {
            return cause;
        }
    }
}

/// `None` if the length is not valid. It is checked before any memory is reserved.
async fn read_rest(input: &mut (impl AsyncRead + Unpin), first: u8) -> io::Result<Option<Vec<u8>>> {
    let mut field = [first; LEN];
    input.read_exact(&mut field[1..]).await?;
    let Ok(len) = frame_len(field, MAX_FRAME) else {
        return Ok(None);
    };
    let mut frame = vec![0; len];
    input.read_exact(&mut frame).await?;
    Ok(Some(frame))
}
