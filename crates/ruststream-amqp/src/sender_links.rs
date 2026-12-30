//! The sender links a connection keeps: a bounded cache which closes the least recently used idle
//! one.

use std::collections::HashMap;
use std::error::Error as StdError;
use std::fmt;
use std::future::Future;
use std::mem;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use fe2o3_amqp::Sender;
use fe2o3_amqp::link::{DetachError, ErrorRecovery, LinkStateError, SendError, SessionStopReason};
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use tokio::runtime::Handle;
use tokio::sync::{Mutex, RwLock};
use tokio::task::{JoinSet, unconstrained};

use crate::dead_letter::Turns;
use crate::error::{AmqpError, box_err};
use crate::session::{Ended, Watch, session_end};

/// How many sender links stay attached for later publishes.
// Why bounded, and why this low: a server limits the links of a session (`RabbitMQ` allows 256 by
// default), and the shared session also carries the transaction control links. A service that
// publishes to more steady addresses than this still works, it re-attaches.
const MAX_SENDER_LINKS: usize = 128;

/// Why a send on a link failed.
pub(crate) struct SendFailure {
    source: Box<dyn StdError + Send + Sync>,
    /// The link cannot carry another message.
    link_lost: bool,
    /// The session stopped under the link, which its owner is about to tell.
    session_stopped: bool,
}

impl SendFailure {
    /// The session ended, for this reason, under a send or under the wait for its outcome.
    fn stopped(why: SessionStopReason) -> Self {
        Self {
            source: box_err(LinkStateError::SessionStopped(why)),
            link_lost: true,
            session_stopped: true,
        }
    }

    /// A failure after which the client says `recovery` is what the link needs.
    pub(crate) fn new<E>(error: E, recovery: ErrorRecovery) -> Self
    where
        E: StdError + Send + Sync + 'static,
    {
        Self {
            source: box_err(error),
            link_lost: recovery != ErrorRecovery::UseLink,
            session_stopped: stops_the_session(recovery),
        }
    }
}

/// Whether the client says the session is gone, with the connection or without it.
pub(crate) const fn stops_the_session(recovery: ErrorRecovery) -> bool {
    matches!(
        recovery,
        ErrorRecovery::ReconnectSession | ErrorRecovery::ReconnectConnection
    )
}

/// Whether `error` is the client's answer for an outcome it has no reason for.
fn is_unexplained(error: &(dyn StdError + Send + Sync + 'static)) -> bool {
    matches!(
        error.downcast_ref::<SendError>(),
        Some(SendError::LinkStateError(LinkStateError::IllegalState))
    )
}

impl From<SendError> for SendFailure {
    fn from(error: SendError) -> Self {
        let recovery = error.recovery();
        Self::new(error, recovery)
    }
}

// A slot is made once per link and lives behind an `Arc`, so its size is not moved around, and
// boxing the sender would put a pointer chase into every publish.
#[allow(clippy::large_enum_variant)]
enum Slot {
    Live(Sender),
    /// A publish found the link unusable, for this reason.
    Failed(String),
    Closed,
}

/// One sender link on the shared publisher session, held in a slot the connection can empty.
///
/// Why the slot, and why the connection owns the link at all: the client detaches a link from
/// its `Drop`, which cannot await, so a dropped link only queues its closing detach. The session
/// survives that for a sender, but its end was then at times slow on `ActiveMQ` Artemis. So the
/// cache closes a link it evicts, and shutdown closes every link it still holds before it ends the
/// session carrying them; both wait for the peer's answer, and that takes the link itself rather
/// than a handle that may already be gone. Emptying the slot hands the link to `close`, which
/// awaits that answer, and leaves a publish that raced the teardown with an empty slot to report
/// `NotConnected` against rather than a link the peer has already forgotten.
pub(crate) struct SenderLink {
    /// Held for one send at a time, which keeps the order of the transfers, and not while a
    /// publish waits for its outcome.
    slot: Mutex<Slot>,
    /// Read by every publish that waits for an outcome. The close takes it for writing, so it
    /// detaches only once no outcome is due.
    due: RwLock<()>,
    ended: Ended,
    /// Set with [`Slot::Failed`], and by the session's owner once the session is over, for the
    /// cache to read without waiting for the slot.
    failed: Arc<AtomicBool>,
    /// Where the publishes to a dead-letter address wait for their turn, which some may still do
    /// once this link is attached.
    turns: Option<Turns>,
    /// The address the link is attached to, for what outlives the message that named it.
    address: Arc<str>,
}

impl SenderLink {
    pub(crate) fn new(sender: Sender, watch: Watch, turns: Option<Turns>, address: &str) -> Self {
        let Watch { ended, lost } = watch;
        Self {
            address: address.into(),
            ..Self::holding(Slot::Live(sender), ended, lost, turns)
        }
    }

    pub(crate) const fn address(&self) -> &Arc<str> {
        &self.address
    }

    /// Whether publishes started before this link was attached may still wait for their turn on it.
    pub(crate) fn is_waited_for(&self) -> bool {
        // Each of them holds a clone, made under the lock of the links, beside this one and the one
        // of the declared addresses. An earlier link not dropped yet counts too, which costs the
        // publishes meanwhile a turn and nothing else.
        self.turns
            .as_ref()
            .is_some_and(|turns| Arc::strong_count(turns) > 2)
    }

    fn holding(slot: Slot, ended: Ended, failed: Arc<AtomicBool>, turns: Option<Turns>) -> Self {
        Self {
            slot: Mutex::new(slot),
            due: RwLock::new(()),
            ended,
            failed,
            turns,
            address: Arc::default(),
        }
    }

    /// Sends over the live link and waits for the outcome, or reports [`AmqpError::NotConnected`]
    /// once the link is closed.
    ///
    /// `start` sends and hands out the outcome still to come. The link is held for `start` alone,
    /// so publishes overlap and their transfers keep the order in which they were started. The
    /// outcome is asked for before the session's end, so one that has arrived wins over it.
    ///
    /// # Cancel safety
    ///
    /// A future dropped while it waits for the outcome leaves the other publishes as they are.
    // The guard of `slot` intentionally spans `start`: the client's sender takes one send at a time.
    #[allow(clippy::significant_drop_tightening)]
    pub(crate) async fn send<F, S, T>(&self, address: &str, start: F) -> Result<T, AmqpError>
    where
        F: AsyncFnOnce(&mut Sender) -> Result<S, SendFailure>,
        S: Future<Output = Result<T, SendFailure>>,
    {
        let publish = |source| AmqpError::Publish {
            address: address.to_owned(),
            source,
        };
        let mut ended = self.ended.clone();
        let (outcome, _due) = {
            let mut slot = self.slot.lock().await;
            let failure = match &mut *slot {
                Slot::Live(sender) => {
                    let started = tokio::select! {
                        biased;
                        // Uninterrupted by the task's cooperative budget: a send dropped between
                        // two transfers of one message leaves the link unusable.
                        started = unconstrained(start(sender)) => started,
                        why = session_end(&mut ended) => Err(SendFailure::stopped(why)),
                    };
                    match started {
                        // Never waits: only the close writes, once it has emptied the slot.
                        Ok(outcome) => Ok((outcome, self.due.read().await)),
                        Err(failure) => Err(failure),
                    }
                }
                Slot::Failed(why) => {
                    return Err(publish(Box::from(format!(
                        "the link failed under an earlier publish, so this message was not sent: \
                         {why}"
                    ))));
                }
                Slot::Closed => return Err(AmqpError::NotConnected),
            };
            match failure {
                Ok(started) => started,
                Err(failure) => {
                    // The client can answer a send before the session's owner has heard of the
                    // end. The publish returns only once every link of that session is marked,
                    // so the next one uses none of them. The wait ends with the session: the
                    // owner is at most attaching on it, and that attach fails as it stops.
                    if failure.session_stopped {
                        session_end(&mut ended).await;
                    }
                    if failure.link_lost {
                        self.lose(&mut slot, failure.source.to_string());
                    }
                    return Err(publish(failure.source));
                }
            }
        };
        let answer = tokio::select! {
            biased;
            answer = outcome => answer,
            why = session_end(&mut ended) => Err(SendFailure::stopped(why)),
        };
        let failure = match answer {
            Ok(value) => return Ok(value),
            Err(failure) => failure,
        };
        if failure.session_stopped {
            session_end(&mut ended).await;
        }
        // The message was sent, so the reason is this publish's own. The one exception is the
        // client's "illegal state": it is all that is left to say for an outcome whose link was
        // dropped by the publish that found it detached, and that one holds the reason.
        let unexplained = is_unexplained(&*failure.source);
        if !failure.link_lost && !unexplained {
            return Err(publish(failure.source));
        }
        let mut slot = self.slot.lock().await;
        if let (true, Slot::Failed(why)) = (unexplained, &*slot) {
            return Err(publish(Box::from(why.clone())));
        }
        if failure.link_lost {
            self.lose(&mut slot, failure.source.to_string());
        }
        Err(publish(failure.source))
    }

    /// Marks the link unusable, so the next publish to the address attaches one of its own.
    /// Dropping the client's sender here resolves the outcomes still pending on it.
    fn lose(&self, slot: &mut Slot, why: String) {
        if matches!(slot, Slot::Live(_)) {
            *slot = Slot::Failed(why);
        }
        self.failed.store(true, Ordering::Release);
    }

    async fn close(&self, address: &str) -> Result<(), AmqpError> {
        // Take the link out under the lock and close it outside: a publish that races the
        // teardown then finds an empty slot instead of waiting on the close.
        let taken = mem::replace(&mut *self.slot.lock().await, Slot::Closed);
        let Slot::Live(sender) = taken else {
            return Ok(());
        };
        // The outcomes still due come first: a detach can be answered ahead of them.
        drop(self.due.write().await);
        // There is nothing to close a link on once its session is over.
        if self.failed.load(Ordering::Acquire) {
            return Ok(());
        }
        match close_sender(sender).await {
            Ok(())
            | Err(DetachError::SessionStopped(
                SessionStopReason::RemoteEnded | SessionStopReason::RemoteEndedWithError(_),
            )) => Ok(()),
            Err(e) => Err(AmqpError::Detach {
                address: address.to_owned(),
                source: box_err(e),
            }),
        }
    }
}

/// Closes `sender`, unless the broker has detached it already.
///
/// The client's `close()` does not look for that: it sends its detach under the old handle, which
/// the session may have given to another link by then, and the broker closes that one. So the
/// detach is read first. A window stays: between this read and the close's detach reaching the
/// session, the session may still free the handle and give it away. Only the client can shut it.
pub(crate) async fn close_sender(mut sender: Sender) -> Result<(), DetachError> {
    // One poll, so a live link is not waited on. Unconstrained, because the detach is read from a
    // tokio channel, and a task out of its cooperative budget is told "not yet" by a full one,
    // which a shutdown closing a full cache of links can be.
    match unconstrained(sender.on_detach()).now_or_never() {
        // The session is gone rather than the link: the close reports that.
        None | Some(DetachError::SessionStopped(_)) => match sender.close().await {
            // The broker's own detach crossed the close, or answered it: the link is closed, and
            // what the broker says of the address, such as a reply queue that went with its
            // reader, is no failure to close it.
            Err(DetachError::RemoteClosedWithError(_)) => Ok(()),
            closed => closed,
        },
        Some(_) => Ok(()),
    }
}

impl fmt::Debug for SenderLink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SenderLink").finish_non_exhaustive()
    }
}

struct Cached {
    link: Arc<SenderLink>,
    last_used: u64,
}

/// The sender links of one connection, one per address.
#[derive(Default)]
pub(crate) struct SenderLinks {
    links: HashMap<String, Cached>,
    uses: u64,
    /// The closes of evicted links still waiting for the peer's answer.
    closing: JoinSet<()>,
}

impl SenderLinks {
    /// The link attached for `address`, marked as just used. A link a publish found unusable, or
    /// one whose session is over, is dropped instead.
    pub(crate) fn get(&mut self, address: &str) -> Option<Arc<SenderLink>> {
        let cached = self.links.get_mut(address)?;
        if cached.link.failed.load(Ordering::Acquire) {
            self.links.remove(address);
            return None;
        }
        self.uses += 1;
        cached.last_used = self.uses;
        Some(Arc::clone(&cached.link))
    }

    /// Keeps `link` for `address` and closes, on `runtime`, the idle links that no longer fit.
    ///
    /// A close runs in a task of its own: a publish must not pay its round trip, and a cancelled
    /// publish must not cancel it half way.
    pub(crate) fn insert(
        &mut self,
        address: &str,
        link: SenderLink,
        runtime: &Handle,
    ) -> Arc<SenderLink> {
        self.uses += 1;
        let link = Arc::new(link);
        let cached = Cached {
            link: Arc::clone(&link),
            last_used: self.uses,
        };
        self.links.insert(address.to_owned(), cached);
        // The clone returned below is already held, so the new link is never the victim.
        while let Some((address, idle)) = self.take_excess() {
            while self.closing.try_join_next().is_some() {}
            self.closing.spawn_on(
                async move {
                    // A private reply address is often gone by now, so nobody has to act on this.
                    if let Err(err) = idle.close(&address).await {
                        tracing::debug!(%address, error = %err, "amqp sender detach failed");
                    }
                },
                runtime,
            );
        }
        link
    }

    /// Removes the least recently used idle link while more than the maximum are kept.
    fn take_excess(&mut self) -> Option<(String, Arc<SenderLink>)> {
        if self.links.len() <= MAX_SENDER_LINKS {
            return None;
        }
        // Clones are handed out only through `&mut self`, so a count of one means that no
        // publisher holds the link and none can get it while it is being removed.
        let address = self
            .links
            .iter()
            .filter(|(_, cached)| Arc::strong_count(&cached.link) == 1)
            .min_by_key(|(_, cached)| cached.last_used)
            .map(|(address, _)| address.clone())?;
        self.links
            .remove_entry(&address)
            .map(|(address, cached)| (address, cached.link))
    }

    /// Closes every link, reporting the first failure once all of them have been attempted, and
    /// waits for the closes already in progress.
    ///
    /// The links close together: each close is a round trip, and a full cache of them one after
    /// another would outlast the shutdown's limit on a broker that is only far away.
    pub(crate) async fn close(mut self) -> Result<(), AmqpError> {
        let mut closes: FuturesUnordered<_> = self
            .links
            .into_iter()
            .map(async |(address, cached)| cached.link.close(&address).await)
            .collect();
        let mut first_error = None;
        while let Some(closed) = closes.next().await {
            if let Err(err) = closed {
                first_error.get_or_insert(err);
            }
        }
        while self.closing.join_next().await.is_some() {}
        first_error.map_or(Ok(()), Err)
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::watch;

    use super::*;

    /// A link with nothing attached, which needs no server and closes at once.
    fn detached() -> SenderLink {
        SenderLink::holding(Slot::Closed, watch::channel(None).1, Arc::default(), None)
    }

    fn add(links: &mut SenderLinks, address: &str) -> Arc<SenderLink> {
        links.insert(address, detached(), &Handle::current())
    }

    fn address(index: usize) -> String {
        format!("address-{index}")
    }

    /// A cache holding exactly the maximum, `address-0` the least recently used.
    fn full() -> SenderLinks {
        let mut links = SenderLinks::default();
        for index in 0..MAX_SENDER_LINKS {
            add(&mut links, &address(index));
        }
        links
    }

    fn kept(links: &SenderLinks, index: usize) -> bool {
        links.links.contains_key(&address(index))
    }

    #[tokio::test]
    async fn a_link_whose_session_is_over_is_forgotten() {
        let mut links = SenderLinks::default();
        let lost = Arc::new(AtomicBool::new(false));
        let ended = watch::channel(None).1;
        let link = SenderLink::holding(Slot::Closed, ended, Arc::clone(&lost), None);
        links.insert("gone", link, &Handle::current());
        add(&mut links, "kept");

        lost.store(true, Ordering::Release);

        assert!(links.get("gone").is_none());
        assert!(links.get("kept").is_some());
        assert_eq!(links.links.len(), 1);
    }

    #[test]
    fn only_a_stopped_session_is_waited_for() {
        assert!(stops_the_session(ErrorRecovery::ReconnectSession));
        assert!(stops_the_session(ErrorRecovery::ReconnectConnection));
        assert!(!stops_the_session(ErrorRecovery::ReattachLink));
        assert!(!stops_the_session(ErrorRecovery::NewLink));
        assert!(!stops_the_session(ErrorRecovery::UseLink));
    }

    #[tokio::test]
    async fn the_least_recently_used_link_goes_first() {
        let mut links = full();

        add(&mut links, "one-more");

        assert_eq!(links.links.len(), MAX_SENDER_LINKS);
        assert!(!kept(&links, 0));
        assert!(kept(&links, 1));
        assert!(links.links.contains_key("one-more"));
    }

    #[tokio::test]
    async fn a_use_keeps_a_link_longer() {
        let mut links = full();

        assert!(links.get(&address(0)).is_some());
        add(&mut links, "one-more");

        assert!(kept(&links, 0));
        assert!(!kept(&links, 1));
    }

    #[tokio::test]
    async fn a_link_a_publisher_holds_is_never_closed() {
        let mut links = SenderLinks::default();
        let held: Vec<_> = (0..MAX_SENDER_LINKS)
            .map(|index| add(&mut links, &address(index)))
            .collect();

        let newest = add(&mut links, "one-more");

        assert_eq!(links.links.len(), MAX_SENDER_LINKS + 1);
        assert!((0..MAX_SENDER_LINKS).all(|index| kept(&links, index)));
        drop((held, newest));
    }

    #[tokio::test]
    async fn an_idle_link_goes_before_an_older_one_in_use() {
        let mut links = full();
        let oldest = links.links[&address(0)].link.clone();

        add(&mut links, "one-more");

        assert!(kept(&links, 0));
        assert!(!kept(&links, 1));
        drop(oldest);
    }

    #[tokio::test]
    async fn released_links_bring_the_cache_back_to_the_maximum() {
        let mut links = SenderLinks::default();
        let held: Vec<_> = (0..MAX_SENDER_LINKS + 3)
            .map(|index| add(&mut links, &address(index)))
            .collect();
        assert_eq!(links.links.len(), MAX_SENDER_LINKS + 3);

        drop(held);
        add(&mut links, "one-more");

        assert_eq!(links.links.len(), MAX_SENDER_LINKS);
        assert!((0..4).all(|index| !kept(&links, index)));
        assert!(kept(&links, 4));
    }
}
