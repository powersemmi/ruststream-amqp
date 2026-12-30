//! The crate-level error type.

use std::error::Error as StdError;

use fe2o3_amqp::link::{ReceiverAttachError, SenderAttachError};
use fe2o3_amqp_types::definitions::{AmqpError as Condition, ErrorCondition};

/// Errors returned by the AMQP 1.0 broker.
///
/// One enum for the whole crate, variants by source, per the `RustStream` broker conventions. The
/// wrapped sources are boxed `std` errors so the public API does not leak `fe2o3-amqp` types.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum AmqpError {
    /// Opening the connection (TCP, TLS, SASL, or the AMQP handshake) failed.
    #[error("amqp connection error: {0}")]
    Connect(#[source] Box<dyn StdError + Send + Sync>),

    /// Beginning a session on the live connection failed.
    #[error("amqp session error: {0}")]
    Session(#[source] Box<dyn StdError + Send + Sync>),

    /// Attaching a link (sender or receiver) failed.
    /// [`is_address_not_found`](Self::is_address_not_found) tells a missing address from the rest.
    #[error("amqp link attach error for '{address}': {source}")]
    Attach {
        /// The address the link was attached to.
        address: String,
        /// The client's attach failure.
        #[source]
        source: Box<dyn StdError + Send + Sync>,
    },

    /// Closing a link during shutdown failed, so the peer may still consider it attached.
    #[error("amqp link close error for '{address}': {source}")]
    Detach {
        /// The address the link was attached to.
        address: String,
        /// The client's detach failure.
        #[source]
        source: Box<dyn StdError + Send + Sync>,
    },

    /// The transport failed while sending a message: the connection or its session ended, or the
    /// peer detached the link. The message may have reached the broker all the same.
    ///
    /// When the broker ends the session and keeps the connection, the publishes waiting at that
    /// moment return this error and the next publish opens a new session.
    #[error("amqp publish error to '{address}': {source}")]
    Publish {
        /// The address the message was published to.
        address: String,
        /// The client's send failure.
        #[source]
        source: Box<dyn StdError + Send + Sync>,
    },

    /// The peer settled an outgoing message with a non-accepted outcome (rejected, released, or
    /// modified), so the message is not on the broker.
    #[error("amqp publish to '{address}' not accepted: {outcome}")]
    PublishNotAccepted {
        /// The address the message was published to.
        address: String,
        /// A description of the peer's outcome, including the error condition when one was
        /// carried.
        outcome: String,
    },

    /// A header that rides the `AMQP` `properties` section has a value its property cannot hold,
    /// so the message is not sent. `reply-to` and `partition-key` (as `group-id`) are strings and
    /// take UTF-8 only; `content-type` is a symbol and takes ASCII only.
    #[error("amqp publish to '{address}' refused: header '{header}' {reason}")]
    UnsupportedHeader {
        /// The address the message was published to.
        address: String,
        /// The name of the header.
        header: String,
        /// What the property takes that the value is not.
        reason: &'static str,
    },

    /// The transport failed while receiving a message: on a subscription, or on the reply link of a
    /// request that waits for its answer.
    #[error("amqp receive error on '{address}': {source}")]
    Receive {
        /// The source address of the subscription, or `(dynamic)` for a reply link.
        address: String,
        /// The client's receive failure.
        #[source]
        source: Box<dyn StdError + Send + Sync>,
    },

    /// A delivery arrived whose body the crate cannot expose as bytes: an `AMQP` value section
    /// that is neither binary nor a string, or `amqp-sequence` sections. The subscription rejects
    /// the delivery, so it is not redelivered.
    #[error("amqp delivery on '{address}' has an unsupported body section")]
    UnsupportedBody {
        /// The source address of the subscription.
        address: String,
    },

    /// A request carries a setting the requester sets itself, so it is not sent.
    #[error("amqp request refused: {0}")]
    InvalidRequest(String),

    /// A request ran out of time: [`RequestReply::request`](ruststream::RequestReply) had no
    /// response in time, or a request sent through the publish builder was not sent in time.
    #[error("amqp request timed out")]
    RequestTimeout,

    /// The handle is used before `connect` filled the shared connection, or after `shutdown`.
    #[error("amqp broker is not connected")]
    NotConnected,

    /// A subscription descriptor is invalid.
    #[error("invalid amqp address: {0}")]
    InvalidAddress(String),

    /// A transaction operation was invoked in a state that cannot serve it.
    #[cfg(feature = "transaction")]
    #[error("amqp transaction error: {0}")]
    Transaction(String),
}

impl AmqpError {
    /// Whether the broker refused a link because it has no such address: the `amqp:not-found`
    /// condition on an [`Attach`](Self::Attach), of a sender or of a subscription.
    ///
    /// Sending to that address again fails the same way for as long as the address is missing, so
    /// a handler drops a reply or a forward that answers `true` instead of retrying it.
    ///
    /// `ActiveMQ` Artemis answers so for an address it does not create on demand, and `RabbitMQ`
    /// from 4.2 on for a queue or an exchange that does not exist. `RabbitMQ` 4.0 and 4.1 end the
    /// session instead of refusing the link, and the method answers `false`.
    ///
    /// Every other variant answers `false`: the method repeats only what the broker said when it
    /// refused the link, so `false` does not mean that the address exists. A
    /// [`Publish`](Self::Publish) reports what happened to a link attached earlier, which may no
    /// longer hold: the next publish attaches anew and answers for the address as it is. A
    /// [`PublishNotAccepted`](Self::PublishNotAccepted) and a refused commit carry no condition
    /// this method reads: Artemis, for one, rejects a send over a link whose address was deleted
    /// under it with a condition that names no reason.
    ///
    /// # Examples
    ///
    /// A responder drops a request whose requester is gone:
    ///
    /// ```
    /// use std::error::Error;
    ///
    /// use ruststream_amqp::prelude::*;
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Deserialize)]
    /// struct Question {
    ///     text: String,
    /// }
    ///
    /// #[derive(Serialize, Outgoing)]
    /// struct Answer {
    ///     text: String,
    /// }
    ///
    /// #[subscriber(AmqpAddress::queue("questions"))]
    /// async fn respond(
    ///     question: &Question,
    ///     ctx: &mut Context<'_, AmqpContext>,
    ///     Ctx(correlation): Ctx<ReplyCorrelation>,
    ///     Out(replies): Out<impl Publisher<Options = AmqpPublishOptions>>,
    /// ) -> HandlerOutcome {
    ///     let Some(reply_to) = ctx.headers().reply_to().map(str::to_owned) else {
    ///         return HandlerOutcome::drop();
    ///     };
    ///     let answer = Answer {
    ///         text: question.text.to_uppercase(),
    ///     };
    ///     let sent = replies
    ///         .message(&answer)
    ///         .to(reply_to.as_str())
    ///         .correlation_id(correlation)
    ///         .publish()
    ///         .await;
    ///     match sent {
    ///         Ok(()) => HandlerOutcome::ack(),
    ///         Err(err) if requester_is_gone(&err) => HandlerOutcome::drop(),
    ///         Err(_) => HandlerOutcome::retry(),
    ///     }
    /// }
    ///
    /// /// Whether the publish failed on an address the broker does not have.
    /// fn requester_is_gone(err: &(dyn Error + 'static)) -> bool {
    ///     let mut cause = Some(err);
    ///     while let Some(err) = cause {
    ///         if let Some(amqp) = err.downcast_ref::<AmqpError>() {
    ///             return amqp.is_address_not_found();
    ///         }
    ///         cause = err.source();
    ///     }
    ///     false
    /// }
    ///
    /// #[ruststream::app]
    /// fn service() -> impl App<State = ()> {
    ///     RustStream::new(AppInfo::new("responder", "0.1.0")).with_broker(
    ///         AmqpBroker::new("amqp://localhost:5672"),
    ///         |b| {
    ///             b.include(respond)
    ///                 .max_attempts(nonzero!(5u32))
    ///                 .out(DefaultSlot, Publish)
    ///         },
    ///     )
    /// }
    /// ```
    #[must_use]
    pub fn is_address_not_found(&self) -> bool {
        let Self::Attach { source, .. } = self else {
            return false;
        };
        let ((Some(SenderAttachError::RemoteClosedWithError(refusal)), _)
        | (_, Some(ReceiverAttachError::RemoteClosedWithError(refusal)))) =
            (source.downcast_ref(), source.downcast_ref())
        else {
            return false;
        };
        matches!(
            refusal.condition,
            ErrorCondition::AmqpError(Condition::NotFound)
        )
    }
}

/// Boxes a client error into the crate's `Box<dyn StdError>` source form.
pub(crate) fn box_err<E>(err: E) -> Box<dyn StdError + Send + Sync>
where
    E: StdError + Send + Sync + 'static,
{
    Box::new(err)
}

#[cfg(test)]
mod tests {
    use fe2o3_amqp::link::{LinkStateError, SessionStopReason};
    use fe2o3_amqp_types::definitions::Error as Refusal;

    use super::*;

    fn attach(source: impl StdError + Send + Sync + 'static) -> AmqpError {
        AmqpError::Attach {
            address: "orders".to_owned(),
            source: box_err(source),
        }
    }

    fn refusal(condition: Condition) -> Refusal {
        Refusal::new(condition, None, None)
    }

    #[test]
    fn a_refused_sender_link_to_a_missing_address_is_not_found() {
        let error = attach(SenderAttachError::RemoteClosedWithError(refusal(
            Condition::NotFound,
        )));
        assert!(error.is_address_not_found(), "{error}");
    }

    #[test]
    fn a_refused_receiver_link_to_a_missing_address_is_not_found() {
        let error = attach(ReceiverAttachError::RemoteClosedWithError(refusal(
            Condition::NotFound,
        )));
        assert!(error.is_address_not_found(), "{error}");
    }

    #[test]
    fn a_link_refused_for_another_reason_is_not_not_found() {
        for condition in [
            Condition::UnauthorizedAccess,
            Condition::ResourceDeleted,
            Condition::InternalError,
            Condition::ResourceLimitExceeded,
        ] {
            let sender = attach(SenderAttachError::RemoteClosedWithError(refusal(
                condition.clone(),
            )));
            assert!(!sender.is_address_not_found(), "{sender}");
            let receiver = attach(ReceiverAttachError::RemoteClosedWithError(refusal(
                condition,
            )));
            assert!(!receiver.is_address_not_found(), "{receiver}");
        }
    }

    #[test]
    fn an_attach_the_peer_did_not_answer_is_not_not_found() {
        let stopped = attach(SenderAttachError::SessionStopped(
            SessionStopReason::RemoteEnded,
        ));
        assert!(!stopped.is_address_not_found(), "{stopped}");
        let unnamed = AmqpError::Attach {
            address: "(dynamic)".to_owned(),
            source: Box::from("the broker did not assign a dynamic reply address"),
        };
        assert!(!unnamed.is_address_not_found(), "{unnamed}");
    }

    /// A send over a link attached earlier reports what the peer did to that link, which may no
    /// longer hold for the address.
    #[test]
    fn a_send_over_a_link_the_peer_detached_is_not_not_found() {
        for condition in [Condition::NotFound, Condition::ResourceDeleted] {
            let error = AmqpError::Publish {
                address: "orders".to_owned(),
                source: box_err(LinkStateError::RemoteClosedWithError(refusal(condition))),
            };
            assert!(!error.is_address_not_found(), "{error}");
        }
    }

    #[test]
    fn an_error_that_names_no_link_is_not_not_found() {
        for error in [
            AmqpError::PublishNotAccepted {
                address: "orders".to_owned(),
                outcome: "Rejected".to_owned(),
            },
            AmqpError::NotConnected,
            AmqpError::RequestTimeout,
        ] {
            assert!(!error.is_address_not_found(), "{error}");
        }
    }
}
