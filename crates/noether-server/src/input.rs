use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use tokio::io::{AsyncRead, ReadBuf};
use zeroize::{Zeroize, Zeroizing};

/// Reads through a buffer that can be wiped, because a password can come in it: a
/// client can send a login when none is expected. Dropping it wipes everything.
pub(crate) struct Input<R> {
    from: R,
    buffer: Zeroizing<Vec<u8>>,
    /// Part of the buffer still to be read.
    start: usize,
    end: usize,
}

impl<R> Input<R> {
    pub(crate) fn new(from: R, size: usize) -> Self {
        Input {
            from,
            buffer: Zeroizing::new(vec![0; size]),
            start: 0,
            end: 0,
        }
    }

    /// Wipes everything but what is still to be read.
    pub(crate) fn wipe(&mut self) {
        self.buffer[..self.start].zeroize();
        self.buffer[self.end..].zeroize();
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for Input<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let from = Pin::new(&mut this.from);
        if this.start == this.end {
            if out.remaining() >= this.buffer.len() {
                return from.poll_read(context, out);
            }
            let mut read = ReadBuf::new(&mut this.buffer);
            ready!(from.poll_read(context, &mut read))?;
            (this.start, this.end) = (0, read.filled().len());
        }
        let len = out.remaining().min(this.end - this.start);
        out.put_slice(&this.buffer[this.start..this.start + len]);
        this.start += len;
        Poll::Ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::AsyncReadExt;

    use super::*;

    #[tokio::test]
    async fn everything_arrives_in_order_whatever_the_sizes() {
        let bytes: Vec<u8> = (0..1000_u32).map(|n| (n % 251) as u8).collect();
        for size in [1, 7, 64, 2000] {
            let mut input = Input::new(&bytes[..], size);
            let mut read = Vec::new();
            for len in [1, 3, 10, 200, 0, 5, 781] {
                let mut part = vec![0; len];
                input.read_exact(&mut part).await.unwrap();
                read.extend(part);
                input.wipe();
            }
            assert_eq!(read, bytes);
            assert_eq!(input.read(&mut [0]).await.unwrap(), 0);
        }
    }

    #[tokio::test]
    async fn wiping_leaves_only_what_is_still_to_be_read() {
        let mut input = Input::new(&b"secretnext"[..], 32);
        input.read_exact(&mut [0; 6]).await.unwrap();
        assert!(input.buffer.starts_with(b"secret"));
        input.wipe();
        assert_eq!(&input.buffer[..10], b"\0\0\0\0\0\0next");

        // The start of a secret, left behind by a second read that was shorter.
        let mut input = Input::new((&b"..secret"[..]).chain(&b"s"[..]), 8);
        input.read_exact(&mut [0; 1]).await.unwrap();
        input.read_exact(&mut [0; 8]).await.unwrap();
        assert!(input.buffer.ends_with(b"secret"));
        input.wipe();
        assert_eq!(**input.buffer, [0; 8]);
    }

    /// Gives a few bytes at a time, and often nothing yet, like a network.
    struct Pieces<'a> {
        bytes: &'a [u8],
        random: u32,
    }

    impl AsyncRead for Pieces<'_> {
        fn poll_read(
            mut self: Pin<&mut Self>,
            context: &mut Context<'_>,
            out: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            self.random = self.random.wrapping_mul(1_103_515_245).wrapping_add(12345);
            let random = (self.random >> 16) as usize;
            if random.is_multiple_of(3) {
                context.waker().wake_by_ref();
                return Poll::Pending;
            }
            let len = (1 + random % 40).min(out.remaining()).min(self.bytes.len());
            out.put_slice(&self.bytes[..len]);
            self.bytes = &self.bytes[len..];
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn nothing_is_lost_however_the_bytes_arrive() {
        let bytes: Vec<u8> = (0..5000_u32).map(|n| (n % 251) as u8).collect();
        for seed in 0..300 {
            let mut random = seed;
            let (bytes, size) = (&bytes[..], 1 + seed as usize % 50);
            let mut input = Input::new(Pieces { bytes, random }, size);
            let mut read = Vec::new();
            while read.len() < bytes.len() {
                random = random.wrapping_mul(1_103_515_245).wrapping_add(54321);
                let len = (random >> 16) as usize % 90;
                let mut part = vec![0; len.min(bytes.len() - read.len())];
                input.read_exact(&mut part).await.unwrap();
                read.extend(part);
                if random & (1 << 20) == 0 {
                    input.wipe();
                }
            }
            assert!(read == bytes, "seed {seed}");
            assert_eq!(input.read(&mut [0]).await.unwrap(), 0);
        }
    }
}
