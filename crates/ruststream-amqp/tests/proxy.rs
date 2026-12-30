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
enum Rewrite {
    #[default]
    Nothing,
    /// A detach carries an error, as for a queue that was deleted.
    Detaches,
    /// A message has a body section the client cannot decode.
    Bodies,
}

#[derive(Debug, Clone, Copy, Default)]
// Each is a fault of its own that a test switches on, and they combine freely.
#[allow(clippy::struct_excessive_bools)]
struct State {
    /// Raised by a cut: every connection opened before it closes.
    generation: u64,
    /// Frames to the client are held back; the sockets stay open.
    to_client_frozen: bool,
    /// What is changed in the frames to the client.
    rewrite: Rewrite,
    /// The performatives the broker sends that are dropped, a bit for each code.
    withheld: u64,
    /// Freeze as soon as the next transfer to the client has been forwarded.
    freeze_after_transfer: bool,
    /// Withhold the broker's outcomes once the next transfer to the client has been forwarded.
    withhold_after_transfer: bool,
    /// How long every frame is on its way, in each direction.
    delay: Duration,
    /// The performatives of which the broker's next one is kept back until released, a bit for
    /// each code.
    hold: u64,
}

#[derive(Debug, Default)]
struct Seen {
    /// The channel and handle of the client's latest sender link.
    sender: Option<(u16, u32)>,
    /// The same for every sender link it attached.
    senders: Vec<(u16, u32)>,
    /// The same for its latest receiver link.
    receiver: Option<(u16, u32)>,
    /// How many receiver links it attached.
    receivers: usize,
    /// Outcomes of the broker's that were withheld.
    outcomes_withheld: usize,
    /// Transfers the broker sent to the client.
    server_transfers: usize,
    /// Transfers the client sent to the broker.
    client_transfers: usize,
    /// The outcome kept back.
    held_outcome: Option<Vec<u8>>,
    /// The end of a session kept back.
    held_end: Option<Vec<u8>>,
    /// Detaches the broker sent to the client.
    server_detaches: usize,
    /// Ends the client sent towards the broker.
    client_ends: usize,
    /// Ends the broker sent to the client.
    server_ends: usize,
    /// The latest of them, as it was sent.
    server_end: Option<Vec<u8>>,
    /// The client's answers to the detaches this proxy asked for are not the broker's to see.
    swallow_detach: Vec<(u16, u32)>,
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
    /// Where the broker's performative `code` is kept while it is held back.
    fn held(&mut self, code: u8) -> &mut Option<Vec<u8>> {
        if code == END {
            &mut self.held_end
        } else {
            &mut self.held_outcome
        }
    }

    /// Sends the client a frame of the broker's.
    fn forward(&self, frame: Vec<u8>) {
        self.to_client
            .as_ref()
            .expect("a connection is open")
            .send((Instant::now(), frame))
            .expect("the connection is open");
    }

    /// Asks the broker, in the client's name, to close the link `handle` of `channel`.
    fn ask_detach(&mut self, channel: u16, handle: u32, closed: bool) {
        self.swallow_detach.push((channel, handle));
        let handle = u8::try_from(handle).expect("a small handle");
        self.ask_broker(
            channel,
            &[
                0x00,
                0x53,
                DETACH,
                0xc0,
                0x04,
                0x02,
                0x52,
                handle,
                0x42 - u8::from(closed),
            ],
        );
    }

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
    /// Woken when a transfer or a detach of the broker's has been forwarded to the client, when an
    /// outcome has been withheld, and when a frame of the client's has been swallowed.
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

    /// From the next transfer to the client on, the broker's outcomes are withheld.
    pub(crate) fn withhold_outcomes_after_next_transfer_to_client(&self) {
        self.shared
            .state
            .send_modify(|state| state.withhold_after_transfer = true);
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

    /// Drops the broker's flow frames from here on, so a sender link gets no credit.
    pub(crate) fn withhold_flows(&self) {
        self.shared
            .state
            .send_modify(|state| state.withheld |= 1 << FLOW);
    }

    /// Keeps the broker's next answer to an attach back for good, while the rest goes through.
    pub(crate) fn hold_next_attach(&self) {
        self.shared
            .state
            .send_modify(|state| state.hold |= 1 << ATTACH);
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

    /// Resolves once the client has answered the detaches this proxy asked for, so it has read
    /// them.
    pub(crate) async fn client_answered_the_detach(&self) {
        // The count too: the client can answer before the writer has counted what it forwarded.
        self.shared
            .until(|seen| seen.server_detaches > 0 && seen.swallow_detach.is_empty())
            .await;
    }

    /// Resolves once an outcome of the broker's has been withheld.
    pub(crate) async fn broker_outcome_withheld(&self) {
        self.shared.until(|seen| seen.outcomes_withheld > 0).await;
    }

    /// Resolves once the client has sent `count` transfers since the proxy started.
    pub(crate) async fn client_transferred(&self, count: usize) {
        self.shared
            .until(|seen| seen.client_transfers >= count)
            .await;
    }

    /// Keeps the broker's next outcome back, until [`Proxy::release_outcome`].
    pub(crate) fn hold_next_outcome(&self) {
        self.shared
            .state
            .send_modify(|state| state.hold |= 1 << DISPOSITION);
    }

    /// Resolves once an outcome is held.
    pub(crate) async fn outcome_held(&self) {
        self.shared.until(|seen| seen.held_outcome.is_some()).await;
    }

    /// Sends the client the outcome held, rewritten to say `released` when `refused` is set.
    pub(crate) fn release_outcome(&self, refused: bool) {
        let mut seen = self.shared.seen();
        let mut frame = seen.held_outcome.take().expect("an outcome is held");
        if refused {
            const ACCEPTED: [u8; 3] = [0x00, 0x53, 0x24];
            let state = frame.windows(ACCEPTED.len()).rposition(|b| b == ACCEPTED);
            frame[state.expect("the outcome is accepted") + 2] = 0x26;
        }
        seen.forward(frame);
    }

    /// Keeps the broker's next end of a session back, until [`Proxy::release_end`].
    pub(crate) fn hold_next_end(&self) {
        self.shared
            .state
            .send_modify(|state| state.hold |= 1 << END);
    }

    /// Resolves once an end of a session is held.
    pub(crate) async fn end_held(&self) {
        self.shared.until(|seen| seen.held_end.is_some()).await;
    }

    /// Resolves once the broker has sent an answer to an attach or an end of a session that is
    /// held: whichever of the two it gave.
    pub(crate) async fn answer_held(&self) {
        self.shared
            .until(|seen| seen.held_outcome.is_some() || seen.held_end.is_some())
            .await;
    }

    /// Sends the client the end held.
    pub(crate) fn release_end(&self) {
        let mut seen = self.shared.seen();
        let frame = seen.held_end.take().expect("an end is held");
        seen.forward(frame);
    }

    /// Resolves once a transfer of the broker's has been forwarded to the client.
    pub(crate) async fn broker_transferred(&self) {
        self.shared.until(|seen| seen.server_transfers > 0).await;
    }

    /// How many transfers the broker has sent to the client.
    pub(crate) fn broker_transfers(&self) -> usize {
        self.shared.seen().server_transfers
    }

    /// How many sender links the client has attached.
    pub(crate) fn senders_attached(&self) -> usize {
        self.shared.seen().senders.len()
    }

    /// How many receiver links the client has attached.
    pub(crate) fn receivers_attached(&self) -> usize {
        self.shared.seen().receivers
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

    /// From here on the broker's detaches say that the resource was deleted.
    pub(crate) fn report_detaches_as_deletions(&self) {
        self.shared
            .state
            .send_modify(|state| state.rewrite = Rewrite::Detaches);
    }

    /// From here on the client cannot decode the body of a message the broker sends.
    pub(crate) fn spoil_bodies(&self) {
        self.shared
            .state
            .send_modify(|state| state.rewrite = Rewrite::Bodies);
    }

    /// Makes the broker detach the client's latest sender link: the proxy asks for the detach in
    /// the client's name, so the broker really closes the link, and the client receives the
    /// broker's detach for a link it never asked to close.
    pub(crate) fn detach_sender_from_the_broker_side(&self) {
        let mut seen = self.shared.seen();
        let (channel, handle) = seen.sender.expect("the client attached a sender");
        seen.ask_detach(channel, handle, true);
    }

    /// The same, except that the broker detaches the link and does not close it.
    pub(crate) fn detach_sender_without_closing_it(&self) {
        let mut seen = self.shared.seen();
        let (channel, handle) = seen.sender.expect("the client attached a sender");
        seen.ask_detach(channel, handle, false);
    }

    /// The same for every sender link the client attached.
    pub(crate) fn detach_every_sender_from_the_broker_side(&self) {
        let mut seen = self.shared.seen();
        for (channel, handle) in seen.senders.clone() {
            seen.ask_detach(channel, handle, true);
        }
    }

    /// The same for the client's latest receiver link.
    pub(crate) fn detach_receiver_from_the_broker_side(&self) {
        let mut seen = self.shared.seen();
        let (channel, handle) = seen.receiver.expect("the client attached a receiver");
        seen.ask_detach(channel, handle, true);
    }

    /// Has the broker end the session of the client's latest receiver link, which the client did
    /// not ask for.
    pub(crate) fn end_receiving_session_from_the_broker_side(&self) {
        let mut seen = self.shared.seen();
        let (channel, _) = seen.receiver.expect("the client attached a receiver");
        seen.swallow_end = Some(channel);
        seen.ask_broker(channel, &[0x00, 0x53, END, 0x45]);
    }

    /// The same for the session of that link: the broker ends it, and the connection stays up.
    pub(crate) fn end_session_from_the_broker_side(&self) {
        let mut seen = self.shared.seen();
        let (channel, _) = seen.sender.expect("the client attached a sender");
        seen.swallow_end = Some(channel);
        seen.ask_broker(channel, &[0x00, 0x53, END, 0x45]);
    }

    /// Sends the client the broker's latest end of a session once more. The client has no session
    /// for it any more, so it closes the whole connection itself. No session must have been begun
    /// since, or it is that one which is ended.
    pub(crate) fn repeat_the_session_end(&self) {
        let seen = self.shared.seen();
        let end = seen.server_end.clone().expect("the broker ended a session");
        seen.to_client
            .as_ref()
            .expect("a connection is open")
            .send((Instant::now(), end))
            .expect("the connection is open");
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
    while let Some(mut frame) = frame(&mut from).await {
        pair(&mut frame, from_client);
        let forwarded = if from_client {
            // Noted and queued under one lock: a test that has seen a frame of the client's then
            // speaks to the broker after it, never ahead of it.
            let mut seen = shared.seen();
            let swallowed = inspect(&mut seen, &frame);
            let forwarded = swallowed || to.send((Instant::now(), frame)).is_ok();
            drop(seen);
            shared.moved.notify_waiters();
            forwarded
        } else {
            to.send((Instant::now(), frame)).is_ok()
        };
        if !forwarded {
            break;
        }
    }
}

/// Notes what the client sends; `true` for a frame the broker is not to see.
fn inspect(seen: &mut Seen, frame: &[u8]) -> bool {
    match performative(frame) {
        Some((channel, ATTACH, fields)) => match attach(fields) {
            Some((handle, false)) => {
                seen.sender = Some((channel, handle));
                seen.senders.push((channel, handle));
            }
            Some((handle, true)) => {
                seen.receiver = Some((channel, handle));
                seen.receivers += 1;
            }
            None => {}
        },
        Some((channel, DETACH, fields)) => {
            let detached = first_uint(fields).map(|handle| (channel, handle));
            if let Some(at) = seen
                .swallow_detach
                .iter()
                .position(|asked| Some(*asked) == detached)
            {
                seen.swallow_detach.swap_remove(at);
                return true;
            }
        }
        Some((_, TRANSFER, _)) => seen.client_transfers += 1,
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
            if let Some(code) = code
                && code < 64
                && now.hold & (1 << code) != 0
            {
                shared.state.send_modify(|state| state.hold &= !(1 << code));
                *shared.seen().held(code) = Some(frame);
                shared.moved.notify_waiters();
                continue;
            }
            if code.is_some_and(|code| code < 64 && now.withheld & (1 << code) != 0) {
                if code == Some(DISPOSITION) {
                    shared.seen().outcomes_withheld += 1;
                    shared.moved.notify_waiters();
                }
                continue;
            }
        }
        let rewrite = state.borrow().rewrite;
        let frame = match rewrite {
            Rewrite::Detaches if towards_client => deleted(frame),
            Rewrite::Bodies if towards_client => spoiled(frame),
            _ => frame,
        };
        if to.write_all(&frame).await.is_err() {
            if towards_client {
                shared.seen().clients_gone += 1;
            }
            break;
        }
        if towards_client {
            match performative(&frame) {
                Some((_, TRANSFER, _)) => {
                    shared.seen().server_transfers += 1;
                    shared.moved.notify_waiters();
                    shared.state.send_if_modified(|state| {
                        let freeze = state.freeze_after_transfer;
                        state.freeze_after_transfer = false;
                        state.to_client_frozen |= freeze;
                        let withhold = state.withhold_after_transfer;
                        state.withhold_after_transfer = false;
                        state.withheld |= u64::from(withhold) << DISPOSITION;
                        freeze || withhold
                    })
                }
                Some((_, DETACH, _)) => {
                    shared.seen().server_detaches += 1;
                    shared.moved.notify_waiters();
                    false
                }
                Some((_, END, _)) => {
                    let mut seen = shared.seen();
                    seen.server_ends += 1;
                    seen.server_end = Some(frame.clone());
                    drop(seen);
                    shared.moved.notify_waiters();
                    false
                }
                _ => false,
            };
        }
    }
}

/// A detach, rewritten to carry `amqp:resource-deleted`; any other frame as it is.
fn deleted(frame: Vec<u8>) -> Vec<u8> {
    const CONDITION: &[u8] = b"amqp:resource-deleted";
    let Some((channel, DETACH, fields)) = performative(&frame) else {
        return frame;
    };
    let handle = first_uint(fields).and_then(|handle| u8::try_from(handle).ok());
    let handle = handle.expect("a detach names a small handle");
    let condition = u8::try_from(CONDITION.len()).expect("a short symbol");
    // An error is a described list of one symbol.
    let mut error = vec![0x00, 0x53, 0x1d, 0xc0, condition + 3, 0x01, 0xa3, condition];
    error.extend(CONDITION);
    let size = u8::try_from(error.len() + 4).expect("a short list");
    let mut body = vec![0x00, 0x53, DETACH, 0xc0, size, 0x03, 0x52, handle, 0x41];
    body.extend(error);
    let size = u32::try_from(body.len() + 8).expect("a short frame");
    let mut rewritten = size.to_be_bytes().to_vec();
    rewritten.extend([2, 0]);
    rewritten.extend(channel.to_be_bytes());
    rewritten.extend(body);
    rewritten
}

/// Gives the data section of a transfer a descriptor AMQP does not define; any other frame stays
/// as it is.
fn spoiled(mut frame: Vec<u8>) -> Vec<u8> {
    const DATA: [u8; 3] = [0x00, 0x53, 0x75];
    if !matches!(performative(&frame), Some((_, TRANSFER, _))) {
        return frame;
    }
    let data = frame.windows(DATA.len()).rposition(|bytes| bytes == DATA);
    frame[data.expect("the message has a data section") + 2] = 0x7f;
    frame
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

/// Gives two links of the client's one name towards the broker, and their own names back towards
/// the client. A management on `AMQP` is a sender and a receiver of one name on one session, which
/// the client refuses to attach: here it names them `paired.s` and `paired.r`.
fn pair(frame: &mut [u8], from_client: bool) {
    const PAIR: &[u8] = b"paired.";
    let Some((_, ATTACH, fields)) = performative(frame) else {
        return;
    };
    let receiver = attach(fields).map(|(_, receiver)| receiver);
    let Some(at) = frame.windows(PAIR.len()).position(|bytes| bytes == PAIR) else {
        return;
    };
    // The broker's attach has the role opposite to the client's link.
    frame[at + PAIR.len()] = match (from_client, receiver) {
        (true, _) => b'p',
        (false, Some(true)) => b's',
        (false, _) => b'r',
    };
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
