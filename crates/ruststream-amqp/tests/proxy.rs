//! A TCP proxy between a client and the stand, so a test can cut or freeze one connection while
//! the broker, which other tests share, keeps running. It forwards whole AMQP frames, which lets
//! a test stop the traffic at an exact point of the protocol.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep_until};
use url::Url;

const ATTACH: u8 = 0x12;
const TRANSFER: u8 = 0x14;
const FLOW: u8 = 0x13;
const DISPOSITION: u8 = 0x15;
const DETACH: u8 = 0x16;
const END: u8 = 0x17;
/// An empty frame, which a client only takes as a sign of life.
const HEARTBEAT: [u8; 8] = [0, 0, 0, 8, 2, 0, 0, 0];
/// A performative AMQP does not define, so the client that reads it gives the connection up.
const GARBAGE: [u8; 12] = [0, 0, 0, 12, 2, 0, 0, 0, 0x00, 0x53, 0xff, 0x45];

/// A frame and when it reached the proxy.
type Frame = (Instant, Vec<u8>);

#[derive(Debug, Clone, Copy, Default)]
struct State {
    /// Raised by a cut: every connection opened before it closes.
    generation: u64,
    /// Frames to the client are held back; the sockets stay open.
    to_client_frozen: bool,
    /// The performatives the broker sends that are dropped, a bit for each code.
    withheld: u64,
    /// Freeze as soon as the next transfer to the client has been forwarded.
    freeze_after_transfer: bool,
    /// How long every frame is on its way, in each direction.
    delay: Duration,
}

#[derive(Debug, Default)]
struct Seen {
    /// The channel and handle of the client's latest sender link.
    sender: Option<(u16, u32)>,
    /// Detaches the broker sent to the client.
    server_detaches: usize,
    /// Ends the client sent towards the broker.
    client_ends: usize,
    /// Ends the broker sent to the client.
    server_ends: usize,
    /// The client's answer to a detach this proxy asked for is not the broker's to see.
    swallow_detach: Option<(u16, u32)>,
    /// The same for an end this proxy asked for, by channel.
    swallow_end: Option<u16>,
    /// The way to the broker of the latest connection.
    to_server: Option<mpsc::UnboundedSender<Frame>>,
    /// The same towards the client.
    to_client: Option<mpsc::UnboundedSender<Frame>>,
    /// Sockets to the client that no longer take anything.
    clients_gone: usize,
}

impl Seen {
    /// Sends the broker a performative in the client's name, on `channel`.
    fn ask_broker(&self, channel: u16, performative: &[u8]) {
        let mut frame = vec![0, 0, 0, 0, 2, 0];
        frame.extend(channel.to_be_bytes());
        frame.extend(performative);
        let size = u32::try_from(frame.len()).expect("a short frame");
        frame[..4].copy_from_slice(&size.to_be_bytes());
        self.to_server
            .as_ref()
            .expect("a connection is open")
            .send((Instant::now(), frame))
            .expect("the connection is open");
    }
}

#[derive(Debug)]
struct Shared {
    state: watch::Sender<State>,
    seen: Mutex<Seen>,
    /// Woken when a detach of the broker's has been forwarded to the client, and when a frame of
    /// the client's has been swallowed.
    moved: Notify,
}

impl Shared {
    fn seen(&self) -> std::sync::MutexGuard<'_, Seen> {
        self.seen.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn until(&self, happened: impl Fn(&Seen) -> bool) {
        loop {
            // Created before the look, so what happens in between still wakes it.
            let moved = self.moved.notified();
            if happened(&self.seen()) {
                return;
            }
            moved.await;
        }
    }
}

#[derive(Debug)]
pub(crate) struct Proxy {
    url: String,
    shared: Arc<Shared>,
}

impl Proxy {
    /// Listens on a local port and forwards every connection to the broker at `url`.
    pub(crate) async fn start(url: &str) -> Self {
        let mut url = Url::parse(url).expect("the broker URL parses");
        let upstream = url
            .socket_addrs(|| Some(5672))
            .expect("the broker address resolves")[0];
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("the proxy binds");
        let address = listener.local_addr().expect("the proxy has an address");
        url.set_host(Some("127.0.0.1")).expect("the host is set");
        url.set_port(Some(address.port())).expect("the port is set");

        let shared = Arc::new(Shared {
            state: watch::Sender::default(),
            seen: Mutex::default(),
            moved: Notify::new(),
        });
        let accepting = Arc::clone(&shared);
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                tokio::spawn(connection(client, upstream, Arc::clone(&accepting)));
            }
        });
        Self {
            url: url.to_string(),
            shared,
        }
    }

    /// The broker URL that goes through this proxy.
    pub(crate) fn url(&self) -> String {
        self.url.clone()
    }

    /// Closes both sockets of every open connection, dropping the frames held back, and lets new
    /// connections through at once.
    pub(crate) fn cut(&self) {
        self.shared.state.send_modify(|state| {
            *state = State {
                generation: state.generation + 1,
                ..State::default()
            };
        });
    }

    pub(crate) fn freeze_to_client(&self) {
        self.shared
            .state
            .send_modify(|state| state.to_client_frozen = true);
    }

    pub(crate) fn freeze_after_next_transfer_to_client(&self) {
        self.shared
            .state
            .send_modify(|state| state.freeze_after_transfer = true);
    }

    /// Drops the broker's outcomes from here on, so a publish stays in flight while the rest of
    /// the traffic goes through.
    pub(crate) fn withhold_outcomes(&self) {
        self.shared
            .state
            .send_modify(|state| state.withheld |= 1 << DISPOSITION);
    }

    /// Drops the broker's answers to the attaches from here on, so an attach stays unanswered
    /// while the rest of the traffic goes through.
    pub(crate) fn withhold_attaches(&self) {
        self.shared
            .state
            .send_modify(|state| state.withheld |= 1 << ATTACH | 1 << FLOW);
    }

    /// Puts the broker `delay` away: every frame takes that long in each direction, however many
    /// are on their way.
    pub(crate) fn delay(&self, delay: Duration) {
        self.shared.state.send_modify(|state| state.delay = delay);
    }

    /// Forwards what was frozen, and every outcome and attach from here on. What was dropped
    /// meanwhile is gone.
    pub(crate) fn thaw(&self) {
        self.shared.state.send_modify(|state| {
            state.to_client_frozen = false;
            state.withheld = 0;
        });
    }

    /// Sends the client of the latest connection a frame it cannot read. The broker's side of the
    /// connection stays as it is.
    pub(crate) fn garble(&self) {
        self.shared
            .seen()
            .to_client
            .as_ref()
            .expect("a connection is open")
            .send((Instant::now(), GARBAGE.to_vec()))
            .expect("the connection is open");
    }

    /// Resolves once the client's socket is gone altogether: a socket only closed for writing
    /// still takes what the proxy goes on sending.
    pub(crate) async fn client_gone(&self) {
        while self.shared.seen().clients_gone == 0 {
            if let Some(to_client) = &self.shared.seen().to_client {
                // Refused once the writer has ended, which the counter then says.
                let _ = to_client.send((Instant::now(), HEARTBEAT.to_vec()));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Resolves once a detach of the broker's has been forwarded to the client. Forwarded is not
    /// yet read: it is ahead of everything the broker sends next.
    pub(crate) async fn broker_detached(&self) {
        self.shared.until(|seen| seen.server_detaches > 0).await;
    }

    /// Resolves once the broker's end of a session has been forwarded to the client.
    pub(crate) async fn broker_ended_a_session(&self) {
        self.shared.until(|seen| seen.server_ends > 0).await;
    }

    /// Resolves once the client has answered the detach this proxy asked for, so it has read it.
    pub(crate) async fn client_answered_the_detach(&self) {
        // The count too: the client can answer before the writer has counted what it forwarded.
        self.shared
            .until(|seen| seen.server_detaches > 0 && seen.swallow_detach.is_none())
            .await;
    }

    /// Resolves once the client has sent an end of a session.
    pub(crate) async fn client_ended_a_session(&self) {
        while self.shared.seen().client_ends == 0 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    pub(crate) fn server_detaches(&self) -> usize {
        self.shared.seen().server_detaches
    }

    pub(crate) fn server_ends(&self) -> usize {
        self.shared.seen().server_ends
    }

    /// Makes the broker detach the client's latest sender link: the proxy asks for the detach in
    /// the client's name, so the broker really closes the link, and the client receives the
    /// broker's detach for a link it never asked to close.
    pub(crate) fn detach_sender_from_the_broker_side(&self) {
        let mut seen = self.shared.seen();
        let (channel, handle) = seen.sender.expect("the client attached a sender");
        let handle = u8::try_from(handle).expect("a small handle");
        seen.swallow_detach = Some((channel, u32::from(handle)));
        seen.ask_broker(
            channel,
            &[0x00, 0x53, DETACH, 0xc0, 0x04, 0x02, 0x52, handle, 0x41],
        );
    }

    /// The same for the session of that link: the broker ends it, and the connection stays up.
    pub(crate) fn end_session_from_the_broker_side(&self) {
        let mut seen = self.shared.seen();
        let (channel, _) = seen.sender.expect("the client attached a sender");
        seen.swallow_end = Some(channel);
        seen.ask_broker(channel, &[0x00, 0x53, END, 0x45]);
    }
}

async fn connection(client: TcpStream, upstream: SocketAddr, shared: Arc<Shared>) {
    let generation = shared.state.borrow().generation;
    let server = TcpStream::connect(upstream)
        .await
        .expect("the broker accepts");
    let (client_read, client_write) = client.into_split();
    let (server_read, server_write) = server.into_split();
    let (to_server, server_frames) = mpsc::unbounded_channel();
    let (to_client, client_frames) = mpsc::unbounded_channel();
    {
        let mut seen = shared.seen();
        seen.to_server = Some(to_server.clone());
        seen.to_client = Some(to_client.clone());
    }

    let mut readers = JoinSet::new();
    readers.spawn(read(client_read, to_server, Arc::clone(&shared), true));
    readers.spawn(read(server_read, to_client, Arc::clone(&shared), false));
    let mut writers = JoinSet::new();
    writers.spawn(write(
        server_write,
        server_frames,
        Arc::clone(&shared),
        generation,
        false,
    ));
    writers.spawn(write(
        client_write,
        client_frames,
        Arc::clone(&shared),
        generation,
        true,
    ));

    // A writer ends once it has forwarded all its side had to say, the closing frames included.
    let mut state = shared.state.subscribe();
    tokio::select! {
        _ = state.wait_for(|state| state.generation != generation) => {}
        _ = writers.join_next() => {}
    }
    // Stopping the tasks drops the four halves, which closes both sockets.
    readers.shutdown().await;
    writers.shutdown().await;
}

async fn frame(from: &mut OwnedReadHalf) -> Option<Vec<u8>> {
    let mut frame = vec![0; 4];
    from.read_exact(&mut frame).await.ok()?;
    let size = if frame == b"AMQP" {
        8
    } else {
        u32::from_be_bytes(frame[..4].try_into().ok()?) as usize
    };
    frame.resize(size.max(4), 0);
    from.read_exact(&mut frame[4..]).await.ok()?;
    Some(frame)
}

async fn read(
    mut from: OwnedReadHalf,
    to: mpsc::UnboundedSender<Frame>,
    shared: Arc<Shared>,
    from_client: bool,
) {
    while let Some(frame) = frame(&mut from).await {
        if from_client && inspect(&mut shared.seen(), &frame) {
            shared.moved.notify_waiters();
            continue;
        }
        if to.send((Instant::now(), frame)).is_err() {
            break;
        }
    }
}

/// Notes what the client sends; `true` for a frame the broker is not to see.
fn inspect(seen: &mut Seen, frame: &[u8]) -> bool {
    match performative(frame) {
        Some((channel, ATTACH, fields)) => {
            if let Some((handle, false)) = attach(fields) {
                seen.sender = Some((channel, handle));
            }
        }
        Some((channel, DETACH, fields)) => {
            let detached = first_uint(fields).map(|handle| (channel, handle));
            if detached.is_some() && detached == seen.swallow_detach {
                seen.swallow_detach = None;
                return true;
            }
        }
        Some((channel, END, _)) => {
            if seen.swallow_end == Some(channel) {
                seen.swallow_end = None;
                return true;
            }
            seen.client_ends += 1;
        }
        _ => {}
    }
    false
}

async fn write(
    mut to: OwnedWriteHalf,
    mut frames: mpsc::UnboundedReceiver<Frame>,
    shared: Arc<Shared>,
    generation: u64,
    towards_client: bool,
) {
    let mut state = shared.state.subscribe();
    while let Some((arrived, frame)) = frames.recv().await {
        let delay = state.borrow().delay;
        if !delay.is_zero() {
            sleep_until(arrived + delay).await;
        }
        if towards_client {
            // A cut ends the wait without letting the held frame through.
            let now = state
                .wait_for(|state| state.generation != generation || !state.to_client_frozen)
                .await
                .map(|state| *state);
            let Ok(now) = now else { break };
            if now.generation != generation {
                break;
            }
            let code = performative(&frame).map(|(_, code, _)| code);
            if code.is_some_and(|code| code < 64 && now.withheld & (1 << code) != 0) {
                continue;
            }
        }
        if to.write_all(&frame).await.is_err() {
            if towards_client {
                shared.seen().clients_gone += 1;
            }
            break;
        }
        if towards_client {
            match performative(&frame) {
                Some((_, TRANSFER, _)) => shared.state.send_if_modified(|state| {
                    let freeze = state.freeze_after_transfer;
                    state.freeze_after_transfer = false;
                    state.to_client_frozen |= freeze;
                    freeze
                }),
                Some((_, DETACH, _)) => {
                    shared.seen().server_detaches += 1;
                    shared.moved.notify_waiters();
                    false
                }
                Some((_, END, _)) => {
                    shared.seen().server_ends += 1;
                    shared.moved.notify_waiters();
                    false
                }
                _ => false,
            };
        }
    }
}

/// The channel, the descriptor code and the list's fields of an AMQP frame.
fn performative(frame: &[u8]) -> Option<(u16, u8, &[u8])> {
    if frame.len() < 8 || frame.starts_with(b"AMQP") || frame[5] != 0 {
        return None;
    }
    let channel = u16::from_be_bytes([frame[6], frame[7]]);
    let body = frame.get(usize::from(frame[4]) * 4..)?;
    let [0x00, 0x53, code, rest @ ..] = body else {
        return None;
    };
    let fields = match rest.first()? {
        0xc0 => rest.get(3..)?,
        0xd0 => rest.get(9..)?,
        0x45 => &[],
        _ => return None,
    };
    Some((channel, *code, fields))
}

fn first_uint(field: &[u8]) -> Option<u32> {
    match field {
        [0x43, ..] => Some(0),
        [0x52, value, ..] => Some(u32::from(*value)),
        [0x70, a, b, c, d, ..] => Some(u32::from_be_bytes([*a, *b, *c, *d])),
        _ => None,
    }
}

/// The handle and the role (`true` for a receiver) of an attach's fields: name, handle, role.
fn attach(fields: &[u8]) -> Option<(u32, bool)> {
    let after_name = match fields {
        [0xa1, length, rest @ ..] => rest.get(usize::from(*length)..)?,
        [0xb1, a, b, c, d, rest @ ..] => {
            rest.get(u32::from_be_bytes([*a, *b, *c, *d]) as usize..)?
        }
        _ => return None,
    };
    let handle = first_uint(after_name)?;
    let width = match after_name.first()? {
        0x43 => 1,
        0x52 => 2,
        _ => 5,
    };
    Some((handle, *after_name.get(width)? == 0x41))
}
