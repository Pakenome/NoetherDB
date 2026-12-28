use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::ops::Bound;
use std::sync::Arc;
use std::time::Duration;

use noether_protocol::{LEN, MAX_FRAME_BEFORE_LOGIN, Request, Response, frame_len};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use zeroize::Zeroizing;

use crate::connection::{Answer, Connection};
use crate::error::Error;

/// How a [`Client`] works.
#[derive(Clone, Copy, Debug)]
pub struct Options {
    timeout: Duration,
}

impl Default for Options {
    /// A deadline of 10 s.
    fn default() -> Self {
        Options {
            timeout: Duration::from_secs(10),
        }
    }
}

impl Options {
    /// Deadline to connect and log in, and then of each request. After several wrong
    /// passwords, the server can take up to 30 s to answer a login.
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }
}

/// A password, wiped from memory when it is dropped.
///
/// The copies that the operating system makes are not wiped.
pub struct Password(Zeroizing<String>);

impl Password {
    /// Takes the text without copying it, so that no copy stays behind.
    pub fn new(password: String) -> Self {
        Password(Zeroizing::new(password))
    }
}

impl fmt::Debug for Password {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Password")
    }
}

/// Part of a range.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Scan {
    /// Keys and values, in key order. There can be fewer than the limit, because an answer
    /// also has a largest size.
    pub items: Vec<(Vec<u8>, Vec<u8>)>,
    /// There may be more items. To continue, start after the last key.
    pub more: bool,
}

/// Shows only how many items there are, so that user data does not end up in a log.
impl fmt::Debug for Scan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Scan({} items, more: {})", self.items.len(), self.more)
    }
}

/// One connection to a server.
///
/// A clone uses the same connection, which closes when the last one is dropped. Up to 32
/// requests can wait for their answers at once, and the others wait for their turn, which
/// counts in their deadline.
///
/// A request that was sent keeps its place until the answer comes, even after its deadline
/// or if its future is dropped. If the server stops answering, all the places can end up
/// taken, and then every request ends with [`Error::Timeout`]: connect again.
#[derive(Clone)]
pub struct Client {
    connection: Arc<Connection>,
    timeout: Duration,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl Client {
    /// Connects to a server that was started with `--no-login`. Any other one refuses every
    /// request with [`ErrorCode::LoginRequired`](crate::ErrorCode::LoginRequired).
    ///
    /// The address has to be of this computer. It needs a Tokio runtime, and the connection
    /// lasts at most as long as that runtime.
    pub async fn connect(address: SocketAddr, options: Options) -> Result<Self, Error> {
        within(options.timeout, async {
            Ok(Client::start(open(address).await?.into_split(), options))
        })
        .await
    }

    /// Connects and logs in, **sending the password without encryption**. The rest is as in
    /// [`Client::connect`].
    ///
    /// The client only connects to this computer, but whatever program is listening on that
    /// port receives the password, and the client cannot tell whether it is the real server.
    /// If the port is forwarded, as by an SSH tunnel, the password can leave this computer.
    ///
    /// A connection has only one user. After any error, it is closed.
    pub async fn connect_with_password_without_tls(
        address: SocketAddr,
        user: &str,
        password: Password,
        options: Options,
    ) -> Result<Self, Error> {
        let request = Request::Login {
            user,
            password: &password.0,
        };
        request.check().map_err(Error::Invalid)?;
        within(options.timeout, async {
            let mut stream = open(address).await?;
            log_in(&mut stream, request).await?;
            Ok(Client::start(stream.into_split(), options))
        })
        .await
    }

    pub(crate) fn start(
        (input, output): (
            impl AsyncRead + Send + Unpin + 'static,
            impl AsyncWrite + Send + Unpin + 'static,
        ),
        options: Options,
    ) -> Self {
        Client {
            connection: Arc::new(Connection::start(input, output)),
            timeout: options.timeout,
        }
    }

    /// The same connection, with another deadline for each request.
    #[must_use]
    pub fn with_timeout(&self, timeout: Duration) -> Self {
        Client {
            connection: Arc::clone(&self.connection),
            timeout,
        }
    }

    /// Reads a value. `None` if the key does not exist.
    pub async fn get(&self, namespace: &[u8], key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        match self.ask(Request::Get { namespace, key }).await? {
            Answer::Value(value) => Ok(value),
            _ => Err(Error::Protocol),
        }
    }

    /// Inserts or replaces a value. It returns only after the write is durable.
    pub async fn put(&self, namespace: &[u8], key: &[u8], value: &[u8]) -> Result<(), Error> {
        let request = Request::Put {
            namespace,
            key,
            value,
        };
        self.ask(request).await.map(drop)
    }

    /// Removes a key, durably. It does not tell whether the key existed.
    pub async fn delete(&self, namespace: &[u8], key: &[u8]) -> Result<(), Error> {
        self.ask(Request::Delete { namespace, key }).await.map(drop)
    }

    /// Reads up to `limit` items of a range, in key order.
    pub async fn scan(
        &self,
        namespace: &[u8],
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        limit: u32,
    ) -> Result<Scan, Error> {
        let request = Request::Scan {
            namespace,
            start,
            end,
            limit,
        };
        match self.ask(request).await? {
            Answer::Items(scan) => Ok(scan),
            _ => Err(Error::Protocol),
        }
    }

    async fn ask(&self, request: Request<'_>) -> Result<Answer, Error> {
        self.connection.ask(request, self.timeout).await
    }
}

async fn within<T>(
    limit: Duration,
    connecting: impl Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    timeout(limit, connecting)
        .await
        .unwrap_or(Err(Error::Timeout))
}

async fn open(address: SocketAddr) -> Result<TcpStream, Error> {
    // `::ffff:127.0.0.1` is the same place as `127.0.0.1`, but not every system connects to
    // it as it is.
    let ip = address.ip().to_canonical();
    if !ip.is_loopback() {
        return Err(Error::NotLoopback);
    }
    let failed = |e: io::Error| Error::Io(e.kind());
    let stream = TcpStream::connect((ip, address.port()))
        .await
        .map_err(failed)?;
    // Without it, small requests could wait for others.
    stream.set_nodelay(true).map_err(failed)?;
    Ok(stream)
}

/// Sends the login and waits for the answer, before anything else uses the connection.
pub(crate) async fn log_in(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    request: Request<'_>,
) -> Result<(), Error> {
    const ID: u64 = 1;
    let lost = |_: io::Error| Error::Disconnected;
    // The space is reserved before the password goes in, so no copy stays behind.
    let mut frame = Zeroizing::new(Vec::new());
    request.encode(ID, &mut frame).map_err(Error::Invalid)?;
    stream.write_all(&frame).await.map_err(lost)?;
    drop(frame);
    let mut field = [0; LEN];
    stream.read_exact(&mut field).await.map_err(lost)?;
    let len = frame_len(field, MAX_FRAME_BEFORE_LOGIN).map_err(|_| Error::Protocol)?;
    let mut frame = vec![0; len];
    stream.read_exact(&mut frame).await.map_err(lost)?;
    match Response::decode(&frame) {
        Ok((_, Response::Error(code))) if code.closes_connection() => Err(Error::Closed(code)),
        Ok((ID, Response::Done)) => Ok(()),
        Ok((ID, Response::Error(code))) => Err(Error::Refused(code)),
        Ok((ID, Response::UnknownError(code))) => Err(Error::RefusedWithUnknownCode(code)),
        _ => Err(Error::Protocol),
    }
}
