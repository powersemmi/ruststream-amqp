//! The socket the client runs a connection on, which this crate can tell it to give up.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::oneshot;

/// A [`TcpStream`] that ends once it is told to: a read reports the end of the stream and a write
/// fails, so the client stops on its own and closes the socket.
///
/// Why: the client only asks the peer to close, and a peer may never answer. A second handle on the
/// socket could shut it down, but would also hold it open after the client has closed it.
///
/// The signal is looked at only where the socket has nothing to give or to take, so it costs
/// nothing while data moves.
#[derive(Debug)]
pub(crate) struct Socket {
    stream: TcpStream,
    signal: Option<oneshot::Receiver<()>>,
    abandoned: bool,
}

impl Socket {
    /// Wraps `stream`; sending on the returned handle abandons it. Dropping the handle does not.
    pub(crate) fn new(stream: TcpStream) -> (Self, oneshot::Sender<()>) {
        let (abandon, signal) = oneshot::channel();
        let socket = Self {
            stream,
            signal: Some(signal),
            abandoned: false,
        };
        (socket, abandon)
    }

    /// Whether the socket was abandoned, registering for the news if it was not yet.
    fn poll_abandoned(&mut self, cx: &mut Context<'_>) -> bool {
        if let Some(signal) = &mut self.signal
            && let Poll::Ready(told) = Pin::new(signal).poll(cx)
        {
            self.signal = None;
            self.abandoned = told.is_ok();
        }
        self.abandoned
    }

    fn or_abandoned<T>(
        &mut self,
        cx: &mut Context<'_>,
        polled: Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        if polled.is_pending() && self.poll_abandoned(cx) {
            return Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into()));
        }
        polled
    }
}

impl AsyncRead for Socket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let polled = Pin::new(&mut self.stream).poll_read(cx, buf);
        if polled.is_pending() && self.poll_abandoned(cx) {
            // Nothing added to `buf`, which is how a stream says it has ended.
            return Poll::Ready(Ok(()));
        }
        polled
    }
}

impl AsyncWrite for Socket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let polled = Pin::new(&mut self.stream).poll_write(cx, buf);
        self.or_abandoned(cx, polled)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let polled = Pin::new(&mut self.stream).poll_write_vectored(cx, bufs);
        self.or_abandoned(cx, polled)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::time::timeout;

    use super::*;

    /// How long a case waits for what should happen at once.
    const HUNG: Duration = Duration::from_secs(10);
    /// How long a call that should still be waiting is watched.
    const HELD: Duration = Duration::from_millis(200);

    /// An abandonable socket and its peer, which neither reads nor writes unless a case says so.
    async fn pair() -> io::Result<(Socket, oneshot::Sender<()>, TcpStream)> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let near = TcpStream::connect(listener.local_addr()?).await?;
        let (far, _) = listener.accept().await?;
        let (socket, abandon) = Socket::new(near);
        Ok((socket, abandon, far))
    }

    #[tokio::test]
    async fn an_abandoned_socket_ends_a_read_that_was_waiting() -> io::Result<()> {
        let (mut socket, abandon, _far) = pair().await?;
        let reading = tokio::spawn(async move { socket.read(&mut [0; 16]).await });

        abandon.send(()).expect("the socket is there");

        let read = timeout(HUNG, reading).await.expect("the read returns")??;
        assert_eq!(read, 0);
        Ok(())
    }

    /// A peer that does not read leaves the writer waiting, and nothing polls a read meanwhile.
    #[tokio::test]
    async fn an_abandoned_socket_fails_a_write_the_peer_never_takes() -> io::Result<()> {
        let (mut socket, abandon, _far) = pair().await?;
        let mut writing = tokio::spawn(async move {
            let chunk = vec![0; 64 * 1024];
            loop {
                socket.write_all(&chunk).await?;
            }
        });
        assert!(timeout(HELD, &mut writing).await.is_err(), "it is stuck");

        abandon.send(()).expect("the socket is there");

        let written: io::Result<()> = timeout(HUNG, writing).await.expect("the write returns")?;
        assert_eq!(
            written.map_err(|e| e.kind()),
            Err(io::ErrorKind::ConnectionAborted)
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_dropped_handle_leaves_the_socket_working() -> io::Result<()> {
        let (mut socket, abandon, mut far) = pair().await?;
        drop(abandon);
        let reading = tokio::spawn(async move {
            let mut got = [0; 4];
            socket.read_exact(&mut got).await.map(|_| got)
        });

        far.write_all(b"ping").await?;

        let got = timeout(HUNG, reading).await.expect("the read returns")??;
        assert_eq!(&got, b"ping");
        Ok(())
    }
}
