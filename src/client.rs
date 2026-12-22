use air::{Drain, Id, Identity, Request, Response, Sink, Stream};
use crossfire::{AsyncRx, AsyncTx, AsyncTxTrait, MAsyncTx, mpsc, spsc};
use tokio::sync::Notify;
use tokio::time::Instant;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use crate::Socket;
use crate::protocol::{ClientMessage, ServerMessage};

/// A connected channel carrying complete, ordered, duplicate-free byte messages.
/// Reads must be cancellation-safe. Report disconnection as an error.
/// The transport owns framing, keepalives, and connection-level deadlines.
/// Writes must make progress while the peer writes, without a concurrent read.
/// After a failed or cancelled write, the owner must discard the connection.
pub trait Connection: Send + Sized {
    fn new(url: &str) -> impl Future<Output = Result<Self, String>> + Send;
    fn read(&mut self) -> impl Future<Output = Result<Vec<u8>, String>> + Send;
    fn write(&mut self, message: Vec<u8>) -> impl Future<Output = Result<(), String>> + Send;
}

/// A resumable Air client. Dropping a response receiver cancels its subscription.
pub struct Client {
    tx: MAsyncTx<mpsc::List<Command>>,
    reconnect: Arc<Notify>,
}

impl Client {
    pub async fn new(identity: Identity, method: &str) -> Result<Self, String> {
        match method {
            "ws" | "wss" => {
                let host = identity
                    .connection()
                    .get(method)
                    .and_then(|hosts| hosts.first())
                    .ok_or_else(|| format!("identity has no {method} host"))?;
                let host = host.trim_matches(['[', ']']);
                let authority =
                    if host.contains(':') { format!("[{host}]") } else { host.to_owned() };
                let port = if method == "ws" { 5702 } else { 443 };
                Self::run::<Socket>(identity, format!("{method}://{authority}:{port}/")).await
            }
            _ => Err(format!("unsupported connection method: {method}")),
        }
    }

    pub async fn send(&self, request: Request) -> AsyncRx<spsc::List<Response>> {
        let (tx, rx) = spsc::build(spsc::List::new());
        if self.tx.send((request, tx)).await.is_err() {
            eprintln!("air client worker stopped before accepting a request");
        }
        rx
    }

    /// Refresh the transport while keeping pending requests and session receipts.
    pub fn reconnect(&self) {self.reconnect.notify_one();}

    pub fn is_closed(&self) -> bool {self.tx.get_rx_count() == 0}

    async fn run<C: Connection + 'static>(identity: Identity, url: String) -> Result<Self, String> {
        let mut resume = Resume { token: Id::random(), known: false, received: 0, seen: 0 };
        let first =
            resume.connect::<C>(&identity, &url).await.map_err(|error| error.to_string())?;
        let (tx, mut rx): (MAsyncTx<mpsc::List<Command>>, AsyncRx<mpsc::List<Command>>) =
            mpsc::build(mpsc::List::new());
        let reconnect = Arc::new(Notify::new());
        let refresh = reconnect.clone();
        tokio::spawn(async move {
            let mut initial = Some(first);
            let mut closed = false;
            let mut next = 0u64;
            let mut requests = BTreeMap::<u64, Pending>::new();
            let mut queued = VecDeque::<Command>::new();
            loop {
                if closed && requests.is_empty() && queued.is_empty() { return; }
                let opened = if let Some(connection) = initial.take() {
                    Ok(connection)
                } else {
                    let opening = resume.connect::<C>(&identity, &url);
                    tokio::pin!(opening);
                    loop {
                        tokio::select! {
                            _ = refresh.notified() => break Err(Failure::Reconnect),
                            result = &mut opening => break result,
                            command = rx.recv(), if !closed => match command {
                                Ok(command) => queued.push_back(command),
                                Err(_) => closed = true,
                            },
                        }
                        if closed && requests.is_empty() && queued.is_empty() { return; }
                    }
                };
                let running = async {
                    let rx = &mut rx;
                    let mut session = opened?;
                    if resume.received > next {
                        return Err(Failure::Rejected("server accepted unsent requests".into()));
                    }
                    // The server's durable watermark, not socket delivery,
                    // decides which requests may be transmitted again.
                    let mut sending = resume.received;
                    let mut cancel_sent = BTreeSet::new();
                    let mut request_deadline = None;
                    let mut cancel_deadline = None;
                    let mut response_deadline = requests.range(..resume.received)
                        .any(|(_, pending)| pending.awaiting_response())
                        .then(|| Instant::now() + Duration::from_secs(15));
                    let mut cleanup = tokio::time::interval(Duration::from_secs(1));
                    cleanup.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                    let mut last_cleanup = SystemTime::now();
                    loop {
                        while let Some(command) = queued.pop_front() {
                            let pending = Pending::new(command);
                            if !pending.live() { continue; }
                            requests.insert(next, pending);
                            next = next.checked_add(1).unwrap();
                        }
                        if closed && requests.is_empty() { return Ok(()); }
                        let cancelled: Vec<_> = requests
                            .iter()
                            .filter(|(index, pending)| {
                                **index < resume.received
                                    && !pending.live()
                                    && !cancel_sent.contains(*index)
                            })
                            .map(|(index, _)| *index)
                            .take(256)
                            .collect();
                        if cancel_sent.is_empty() && !cancelled.is_empty() {
                            session
                                .write(&ClientMessage::Cancel { indexes: cancelled.clone() })
                                .await?;
                            cancel_sent.extend(cancelled);
                            cancel_deadline = Some(Instant::now() + Duration::from_secs(15));
                        }
                        tokio::select! {
                            command = rx.recv(), if !closed => match command {
                                Ok(command) => queued.push_back(command),
                                Err(_) => closed = true,
                            },
                            message = session.read(&identity) => {
                                match message? {
                                    ServerMessage::Received { received } => {
                                        if received < resume.received
                                            || received > sending
                                        {
                                            return Err(Failure::Rejected(
                                                "invalid request receipt".into(),
                                            ));
                                        }
                                        resume.received = received;
                                        if resume.received == sending {request_deadline = None;}
                                        if response_deadline.is_none() && requests.range(..received)
                                            .any(|(_, pending)| pending.awaiting_response()) {
                                            response_deadline = Some(Instant::now() + Duration::from_secs(15));
                                        }
                                    }
                                    ServerMessage::Response {
                                        sequence, index, hash, response,
                                    } => {
                                        if sequence > resume.seen
                                            || index >= resume.received
                                        {
                                            return Err(Failure::Rejected(
                                                "invalid response sequence".into(),
                                            ));
                                        }
                                        if sequence == resume.seen {
                                            if let Some(pending) =
                                                requests.get_mut(&index)
                                            {
                                                if pending.hash != hash {
                                                    return Err(Failure::Rejected(
                                                        "response request hash mismatch"
                                                            .into(),
                                                    ));
                                                }
                                                let keep = matches!(
                                                    response,
                                                    Response::Read(_, None),
                                                );
                                                pending.subscribed = keep;
                                                let _ = pending.responder
                                                    .send(response).await;
                                                if !keep { requests.remove(&index); }
                                            }
                                            resume.seen = resume.seen.checked_add(1).unwrap();
                                            response_deadline = requests.range(..resume.received)
                                                .any(|(_, pending)| pending.awaiting_response())
                                                .then(|| Instant::now() + Duration::from_secs(15));
                                        }
                                        // Save seen before writing, so a lost
                                        // ACK cannot duplicate local delivery.
                                        session.write(&ClientMessage::Ack {
                                            seen: resume.seen,
                                        }).await?;
                                    }
                                    ServerMessage::Cancelled { indexes } => {
                                        for index in indexes {
                                            if !cancel_sent.remove(&index) {
                                                return Err(Failure::Rejected(
                                                    "unexpected cancellation receipt"
                                                        .into(),
                                                ));
                                            }
                                            requests.remove(&index);
                                        }
                                        if cancel_sent.is_empty() {cancel_deadline = None;}
                                        if !requests.range(..resume.received)
                                            .any(|(_, pending)| pending.awaiting_response()) {
                                            response_deadline = None;
                                        }
                                    }
                                    ServerMessage::Rejected { reason } => {
                                        return Err(Failure::rejected(reason));
                                    }
                                    _ => {
                                        return Err(Failure::Rejected(
                                            "unexpected session message".into(),
                                        ));
                                    }
                                }
                            }
                            _ = cleanup.tick() => {
                                let now = Instant::now();
                                let wall = SystemTime::now();
                                let suspended = wall.duration_since(last_cleanup)
                                    .is_ok_and(|elapsed| elapsed > Duration::from_secs(15));
                                last_cleanup = wall;
                                // Device sleep may pause monotonic clocks as well as tasks.
                                // A long wall-clock gap refreshes the same logical session.
                                if suspended {return Err(Failure::Reconnect);}
                                if request_deadline.is_some_and(|deadline| now >= deadline) {
                                    return Err(Failure::Transport("AIR request receipt timed out".into()));
                                }
                                if cancel_deadline.is_some_and(|deadline| now >= deadline) {
                                    return Err(Failure::Transport("AIR cancellation receipt timed out".into()));
                                }
                                if response_deadline.is_some_and(|deadline| now >= deadline) {
                                    return Err(Failure::Transport("AIR initial response timed out".into()));
                                }
                            }
                            _ = std::future::ready(()),
                                if sending < next && sending == resume.received =>
                            {
                                let pending = requests.get(&sending).unwrap();
                                session.write(&ClientMessage::Request {
                                    index: sending, request: pending.request.clone(),
                                }).await?;
                                sending += 1;
                                request_deadline = Some(Instant::now() + Duration::from_secs(15));
                            }
                        }
                    }
                };
                let result: Result<(), Failure> = tokio::select! {
                    _ = refresh.notified() => Err(Failure::Reconnect),
                    result = running => result,
                };
                match result {
                    Ok(()) => return,
                    Err(Failure::Reconnect) => continue,
                    Err(Failure::SessionLost(error)) => {
                        eprintln!("air session lost: {error}; rebuilding pending requests");
                        // AIR records are immutable: retry the exact signed Create, never
                        // regenerate a higher-level message. Existing records return Read
                        // and AIR reconciles the original payload as the same Create.
                        requests = requests.into_values().filter(Pending::live)
                            .enumerate().map(|(index, mut pending)| {
                                pending.subscribed = false;
                                (index as u64, pending)
                            }).collect();
                        next = requests.len() as u64;
                        resume = Resume {token: Id::random(), known: false, received: 0, seen: 0};
                    }
                    Err(error) => eprintln!("air reconnect: {error}"),
                }
                let retry = tokio::time::sleep(Duration::from_secs(1));
                tokio::pin!(retry);
                loop {
                    tokio::select! {
                        _ = refresh.notified() => break,
                        _ = &mut retry => break,
                        command = rx.recv(), if !closed => match command {
                            Ok(command) => queued.push_back(command),
                            Err(_) => closed = true,
                        },
                    }
                }
            }
        });
        Ok(Client {tx, reconnect})
    }
}

type Responder = AsyncTx<spsc::List<Response>>;
type Command = (Request, Responder);

enum Failure {Transport(String), Rejected(String), SessionLost(String), Reconnect}

impl Failure {
    fn rejected(reason: String) -> Failure {
        if reason == "server has no retained session state" {Failure::SessionLost(reason)}
        else {Failure::Rejected(reason)}
    }
}

impl From<String> for Failure {
    fn from(error: String) -> Self { Self::Transport(error) }
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Failure::Transport(error) | Failure::Rejected(error) | Failure::SessionLost(error) => {
                f.write_str(error)
            }
            Failure::Reconnect => f.write_str("connection refresh requested"),
        }
    }
}

struct Resume {
    token: Id,
    known: bool,
    received: u64,
    seen: u64,
}

impl Resume {
    async fn connect<C: Connection>(&mut self, identity: &Identity, url: &str) -> Result<Session<C>, Failure> {
        tokio::time::timeout(Duration::from_secs(10), async {
            let mut connection = C::new(url).await?;
            let (crypto, hello) = Stream::send(identity, &[]);
            let context = Id::hash(&hello);
            let (mut encrypt, mut decrypt) = crypto.split();
            connection
                .write(postcard::to_allocvec(&hello).map_err(|error| error.to_string())?)
                .await?;
            let challenge =
                match ServerMessage::decode(&connection.read().await?, identity, context)? {
                    ServerMessage::Challenge { challenge } => challenge,
                    _ => { return Err(Failure::Rejected("expected server challenge".into())); }
                };
            connection
                .write(
                    encrypt.encrypt(
                        ClientMessage::Resume {
                            token: self.token,
                            known: self.known,
                            seen: self.seen,
                            challenge,
                        }
                        .encode()?,
                    ),
                )
                .await?;
            let context = Id::hash(&(context, challenge, Id::hash(&self.token)));
            let bytes =
                decrypt.decrypt(connection.read().await?).map_err(|error| error.to_string())?;
            match ServerMessage::decode(&bytes, identity, context)? {
                ServerMessage::Ready { received } => {
                    if received < self.received {
                        return Err(Failure::SessionLost(
                            "server lost committed session state".into(),
                        ));
                    }
                    self.received = received;
                    self.known = true;
                    Ok(Session { connection, encrypt, decrypt, context })
                }
                // Resume checks the saved response watermark before returning Ready.
                // A rolled-back session can reject that ACK before its request
                // watermark regression is visible; reconcile in a fresh session.
                ServerMessage::Rejected { reason } if reason == "invalid response acknowledgement" => {
                    Err(Failure::SessionLost(reason))
                }
                ServerMessage::Rejected { reason } => Err(Failure::rejected(reason)),
                _ => Err(Failure::Rejected("expected session ready".into())),
            }
        })
        .await
        .map_err(|_| Failure::Transport("session handshake timed out".into()))?
    }
}

struct Session<C: Connection> {
    connection: C,
    encrypt: Sink,
    decrypt: Drain,
    context: Id,
}

impl<C: Connection> Session<C> {
    async fn read(&mut self, identity: &Identity) -> Result<ServerMessage, String> {
        let bytes = self
            .decrypt
            .decrypt(self.connection.read().await?)
            .map_err(|error| error.to_string())?;
        ServerMessage::decode(&bytes, identity, self.context)
    }

    async fn write(&mut self, message: &ClientMessage) -> Result<(), String> {
        self.connection.write(self.encrypt.encrypt(message.encode()?)).await
    }
}

struct Pending {
    request: Request,
    hash: Id,
    responder: Responder,
    subscribed: bool,
}

impl Pending {
    fn new((request, responder): Command) -> Self {
        Self { hash: Id::hash(&request), request, responder, subscribed: false }
    }

    fn live(&self) -> bool { self.responder.get_rx_count() > 0 }
    fn awaiting_response(&self) -> bool {!self.subscribed && self.live()}
}
