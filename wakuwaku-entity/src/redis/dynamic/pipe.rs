//! One-way message pipes from one sender to one receiver.
//!
//! The receiver gets each message in the order they were sent, until the
//! sender closes the pipe. A message leaves the pipe only when the receiver
//! asks for the one after it, so a dropped or failed
//! [`recv`](PipeReceiver::recv) loses nothing, and a receiver that replaces
//! a failed one may get the last message of the failed one again. See the
//! [pipes guide](https://www.wakuwaku.rs/en/docs/data/redis/pipe).
//!
//! ```no_run
//! use std::time::Duration;
//! use futures_util::StreamExt;
//! use kanau::message::{DeserializeError, MessageDe, MessageSer, SerializeError};
//! use kanau::processor::Processor;
//! use wakuwaku_entity::redis::RedisSource;
//! use wakuwaku_entity::redis::dynamic::pipe::Pipe;
//! use wakuwaku_entity::redis::watch_hub::WatchHub;
//! use wakuwaku_entity::{Db, ReadWrite};
//!
//! struct Frame(String);
//! # impl MessageSer for Frame {
//! #     type SerError = SerializeError;
//! #     fn to_bytes(self) -> Result<Box<[u8]>, SerializeError> { Ok(self.0.into_bytes().into()) }
//! # }
//! # impl MessageDe for Frame {
//! #     type DeError = DeserializeError;
//! #     fn from_bytes(bytes: &[u8]) -> Result<Self, DeserializeError> {
//! #         Ok(Self(String::from_utf8_lossy(bytes).into_owned()))
//! #     }
//! # }
//!
//! const TO_CLIENT: Pipe<str, Frame> = Pipe::new("to-client", Duration::from_secs(60));
//!
//! # async fn run(db: Db<RedisSource, ReadWrite>, hub: WatchHub) -> redis::RedisResult<()> {
//! // Sender
//! db.process(TO_CLIENT.send("session-1", Frame("hello".into()))).await?;
//! db.process(TO_CLIENT.close("session-1")).await?;
//!
//! // Receiver, woken by the process's hub
//! let receiver = db.process(TO_CLIENT.receive("session-1", &hub)).await?;
//! let mut frames = std::pin::pin!(receiver.into_stream());
//! while let Some(frame) = frames.next().await {
//!     let Frame(text) = frame?;
//!     println!("{text}");
//! }
//! # Ok(())
//! # }
//! ```

use super::gone;
use crate::effect::io::Write;
use crate::effect::markers::Entity;
use crate::query::{Execute, Query};
use crate::redis::watch_hub::{Waiter, WatchHub};
use crate::redis::{
    Name, RedisSource, corrupted, deserialize_error, item_key, millis, serialize_error,
};
use futures_util::Stream;
use kanau::message::{MessageDe, MessageSer};
use redis::aio::ConnectionLike;
use redis::{RedisError, RedisResult, Script, Value};
use std::fmt::{self, Debug, Formatter};
use std::marker::PhantomData;
use std::sync::LazyLock;
use std::time::Duration;
use tokio::time::Instant;

/// Names `N` and messages `B` of a pipe, without owning either.
type Items<N, B> = PhantomData<fn(&N) -> B>;

/// Unless the list `KEYS[1]` ends with the close frame `c`, appends the
/// message frame `m` followed by `ARGV[1]`, restarts the TTL of the list to
/// `ARGV[2]` ms, and wakes the receiver. A new list starts with a count of
/// 0 messages taken.
static SEND: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
local last = redis.call('LINDEX', KEYS[1], -1)
if last == 'c' then return end
if not last then redis.call('RPUSH', KEYS[1], '0') end
redis.call('RPUSH', KEYS[1], 'm' .. ARGV[1])
redis.call('PEXPIRE', KEYS[1], ARGV[2])
redis.call('PUBLISH', KEYS[1], '')
",
    )
});

/// Unless the list `KEYS[1]` already ends with the close frame `c`, appends
/// it, restarts the TTL of the list to `ARGV[1]` ms, and wakes the receiver.
/// A new list starts with a count of 0 messages taken.
static CLOSE: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
local last = redis.call('LINDEX', KEYS[1], -1)
if last == 'c' then return end
if not last then redis.call('RPUSH', KEYS[1], '0') end
redis.call('RPUSH', KEYS[1], 'c')
redis.call('PEXPIRE', KEYS[1], ARGV[1])
redis.call('PUBLISH', KEYS[1], '')
",
    )
});

/// The list `KEYS[1]` starts with the count of messages taken from it. If
/// the receiver has delivered `ARGV[1]` messages, one more than that count,
/// pops the first message frame and raises the count; retried, this pops
/// nothing more. Then returns the count and the body of the first message
/// frame, leaving it in place. Returns 0 if the first frame is the close,
/// nil without a frame or a list, -1 if `ARGV[1]` is neither 0, the count
/// nor one more, or -2 if the list does not start with a count.
static TAKE: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
local header = redis.call('LINDEX', KEYS[1], 0)
if not header then return nil end
local taken = tonumber(header)
if not taken then return -2 end
local frame = redis.call('LINDEX', KEYS[1], 1)
local delivered = tonumber(ARGV[1])
if delivered > 0 and delivered ~= taken then
  if delivered ~= taken + 1 or not frame or frame == 'c' then return -1 end
  redis.call('LSET', KEYS[1], 1, ARGV[1])
  redis.call('LPOP', KEYS[1])
  taken = delivered
  frame = redis.call('LINDEX', KEYS[1], 1)
end
if not frame then return nil end
if frame == 'c' then return 0 end
return {taken, string.sub(frame, 2)}
",
    )
});

/// Pipes of messages `B`, named by `N`.
///
/// A pipe is one list holding the count of messages taken from it, the
/// messages not taken yet and then the close, so the receiver sees the
/// close after every message sent before it and none sent after. Every send
/// and the close restart the TTL of the list, so a pipe whose sender
/// stopped without closing it disappears one TTL later, and a receiver that
/// gets nothing for a whole TTL fails instead of waiting forever.
///
/// The close stays in the list until it expires, one TTL after the close,
/// so a closed name takes a new pipe only after that.
pub struct Pipe<N: ?Sized, B> {
    namespace: &'static str,
    ttl: Duration,
    items: Items<N, B>,
}

impl<N: ?Sized, B> Pipe<N, B> {
    /// The pipes in `namespace`, abandoned after `ttl` without a message. A
    /// TTL under a millisecond counts as one.
    pub const fn new(namespace: &'static str, ttl: Duration) -> Self {
        Self {
            namespace,
            ttl,
            items: PhantomData,
        }
    }

    /// Namespace of the pipes.
    pub const fn namespace(&self) -> &'static str {
        self.namespace
    }

    /// How long a pipe lives without a message.
    pub const fn ttl(&self) -> Duration {
        self.ttl
    }
}

impl<N: Name + ?Sized, B> Pipe<N, B> {
    /// Send `body` through `name`.
    ///
    /// Sending after [`close`](Self::close) is allowed but changes nothing:
    /// the receiver never reads it.
    pub fn send(&self, name: &N, body: B) -> PipeSend<N, B> {
        PipeSend {
            key: self.key(name),
            ttl: self.ttl,
            body,
            items: PhantomData,
        }
    }

    /// Close `name`: its receiver ends after taking the messages sent
    /// before. Closing it again changes nothing.
    pub fn close(&self, name: &N) -> PipeClose<N, B> {
        PipeClose {
            key: self.key(name),
            ttl: self.ttl,
            items: PhantomData,
        }
    }

    /// Receive the messages of `name`, woken by `hub`.
    ///
    /// Messages leave the pipe as the receiver moves past them, so a pipe
    /// must have one receiver at a time.
    pub fn receive(&self, name: &N, hub: &WatchHub) -> PipeReceive<N, B> {
        PipeReceive {
            key: self.key(name),
            ttl: self.ttl,
            hub: hub.clone(),
            items: PhantomData,
        }
    }

    /// The list of `name`, also the channel that wakes its receiver.
    fn key(&self, name: &N) -> Vec<u8> {
        item_key("Pipe", self.namespace, name)
    }
}

impl<N: ?Sized, B> Clone for Pipe<N, B> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<N: ?Sized, B> Copy for Pipe<N, B> {}

impl<N: ?Sized, B> Debug for Pipe<N, B> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pipe")
            .field("namespace", &self.namespace)
            .field("ttl", &self.ttl)
            .finish()
    }
}

impl<N: ?Sized, B> Entity for Pipe<N, B> {}

/// Query from [`Pipe::send`].
pub struct PipeSend<N: ?Sized, B> {
    key: Vec<u8>,
    ttl: Duration,
    body: B,
    items: Items<N, B>,
}

impl<N: ?Sized, B: Send> Query for PipeSend<N, B> {
    type Effect = Write<Pipe<N, B>>;
}

impl<N, B, C> Execute<RedisSource<C>> for PipeSend<N, B>
where
    N: ?Sized,
    B: MessageSer + Send,
    C: ConnectionLike + Clone + Send + Sync,
{
    type Output = ();
    type Error = RedisError;

    async fn execute(self, conn: &mut C) -> RedisResult<()> {
        let body = self.body.to_bytes().map_err(serialize_error)?;
        SEND.key(&self.key)
            .arg(&*body)
            .arg(millis(self.ttl))
            .invoke_async(conn)
            .await
    }
}

/// Query from [`Pipe::close`].
pub struct PipeClose<N: ?Sized, B> {
    key: Vec<u8>,
    ttl: Duration,
    items: Items<N, B>,
}

impl<N: ?Sized, B> Query for PipeClose<N, B> {
    type Effect = Write<Pipe<N, B>>;
}

impl<N, B, C> Execute<RedisSource<C>> for PipeClose<N, B>
where
    N: ?Sized,
    C: ConnectionLike + Clone + Send + Sync,
{
    type Output = ();
    type Error = RedisError;

    async fn execute(self, conn: &mut C) -> RedisResult<()> {
        CLOSE
            .key(&self.key)
            .arg(millis(self.ttl))
            .invoke_async(conn)
            .await
    }
}

/// Query from [`Pipe::receive`]. Receiving removes messages, so it is a
/// write.
pub struct PipeReceive<N: ?Sized, B> {
    key: Vec<u8>,
    ttl: Duration,
    hub: WatchHub,
    items: Items<N, B>,
}

impl<N: ?Sized, B> Query for PipeReceive<N, B> {
    type Effect = Write<Pipe<N, B>>;
}

impl<N, B, C> Execute<RedisSource<C>> for PipeReceive<N, B>
where
    N: ?Sized,
    B: MessageDe,
    C: ConnectionLike + Clone + Send + Sync,
{
    type Output = PipeReceiver<B, C>;
    type Error = RedisError;

    async fn execute(self, conn: &mut C) -> RedisResult<PipeReceiver<B, C>> {
        Ok(PipeReceiver {
            conn: conn.clone(),
            waiter: self.hub.waiter(self.key.clone()),
            key: self.key,
            ttl: self.ttl,
            delivered: 0,
            closed: false,
            bodies: PhantomData,
        })
    }
}

/// What one take found.
enum Taken {
    /// The message after the first `number - 1` ones of the pipe.
    Message {
        number: u64,
        body: Vec<u8>,
    },
    Closed,
    Empty,
}

/// Move past the first `delivered` messages of the list `key`, then read
/// the next one or find its close.
async fn take(
    key: &[u8],
    delivered: u64,
    conn: &mut (impl ConnectionLike + Send),
) -> RedisResult<Taken> {
    let reply: Value = TAKE.key(key).arg(delivered).invoke_async(conn).await?;
    match reply {
        Value::Array(reply) => match <[Value; 2]>::try_from(reply) {
            Ok([Value::Int(taken), Value::BulkString(body)]) => u64::try_from(taken)
                .ok()
                .and_then(|taken| taken.checked_add(1))
                .map(|number| Taken::Message { number, body })
                .ok_or_else(|| corrupted("invalid pipe taken count")),
            _ => Err(corrupted("unexpected pipe take reply")),
        },
        Value::Int(0) => Ok(Taken::Closed),
        Value::Nil => Ok(Taken::Empty),
        Value::Int(-1) => Err(gone(
            "the pipe changed under its receiver: another receiver read it, or a new pipe took its name",
        )),
        Value::Int(-2) => Err(corrupted("pipe list without a taken count")),
        _ => Err(corrupted("unexpected pipe take reply")),
    }
}

/// The receiving end of a [`Pipe`], from [`Pipe::receive`], reading on a
/// clone of the [`RedisSource`] connection `C`.
pub struct PipeReceiver<B, C> {
    conn: C,
    waiter: Waiter,
    key: Vec<u8>,
    ttl: Duration,
    /// Messages returned so far, counted from the start of the pipe. The
    /// next take moves past them.
    delivered: u64,
    closed: bool,
    bodies: PhantomData<fn() -> B>,
}

impl<B: MessageDe, C: ConnectionLike + Send> PipeReceiver<B, C> {
    /// Take the next message, waiting for it. `None` once the sender closed
    /// the pipe.
    ///
    /// Cancel-safe: the message leaves the pipe only on the next call, so
    /// if this future is dropped or fails, for example on a response
    /// timeout, the next call returns the same message. A message that
    /// cannot be decoded is skipped: this call returns its error and the
    /// next one moves on.
    ///
    /// Fails if nothing arrives for a whole TTL: the pipe is then
    /// abandoned. Also fails if the pipe changed under this receiver, as
    /// when a second receiver moved past messages this one did not get.
    pub async fn recv(&mut self) -> RedisResult<Option<B>> {
        if self.closed {
            return Ok(None);
        }
        let mut turns = self.waiter.turns(Instant::now().checked_add(self.ttl));
        while turns.next().await {
            match take(&self.key, self.delivered, &mut self.conn).await? {
                Taken::Message { number, body } => {
                    // Counted only once nothing can stop this call from
                    // returning it.
                    self.delivered = number;
                    return B::from_bytes(&body).map(Some).map_err(deserialize_error);
                }
                Taken::Closed => {
                    self.closed = true;
                    return Ok(None);
                }
                Taken::Empty => {}
            }
        }
        Err(gone("the pipe received nothing for its whole TTL"))
    }

    /// The messages as a stream, ending when the sender closes the pipe.
    pub fn into_stream(self) -> impl Stream<Item = RedisResult<B>> {
        futures_util::stream::unfold(self, |mut receiver| async move {
            receiver
                .recv()
                .await
                .transpose()
                .map(|item| (item, receiver))
        })
    }
}

impl<B, C> Debug for PipeReceiver<B, C> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("PipeReceiver")
            .field("key", &String::from_utf8_lossy(&self.key))
            .field("ttl", &self.ttl)
            .field("delivered", &self.delivered)
            .field("closed", &self.closed)
            .finish_non_exhaustive()
    }
}
