use crate::codec::UserError;
use crate::codec::UserError::*;
use crate::frame::{self, Frame, FrameSize};
use crate::hpack;

use bytes::{Buf, BufMut, BytesMut};
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_util::io::poll_write_buf;

use std::io::{self, Cursor, IoSlice};

// A macro to get around a method needing to borrow &mut self
macro_rules! limited_write_buf {
    ($self:expr) => {{
        let limit = $self.max_frame_size() + frame::HEADER_LEN;
        $self.buf.get_mut().limit(limit)
    }};
}

#[derive(Debug)]
pub struct FramedWrite<T, B> {
    /// Upstream `AsyncWrite`
    inner: T,
    final_flush_done: bool,

    encoder: Encoder<B>,
}

#[derive(Debug)]
struct Encoder<B> {
    /// HPACK encoder
    hpack: hpack::Encoder,

    /// Write buffer
    ///
    /// TODO: Should this be a ring buffer?
    buf: Cursor<BytesMut>,

    /// Next frame to encode
    next: Option<Next<B>>,

    chained_heads: Cursor<BytesMut>,

    /// Last data frame
    last_data_frame: Option<frame::Data<B>>,

    /// Max frame size, this is specified by the peer
    max_frame_size: FrameSize,

    /// Chain payloads bigger than this.
    chain_threshold: usize,

    /// Min buffer required to attempt to write a frame
    min_buffer_capacity: usize,

    max_chained_frames: usize,
}

#[derive(Debug)]
enum Next<B> {
    Data(ChainedData<B>),
    Continuation(frame::Continuation),
}

#[derive(Debug)]
struct ChainedData<B> {
    frame: frame::Data<B>,
    frame_rem: usize,
    frame_size: usize,
}

struct ChainedFrames<'a, B> {
    buf: &'a mut Cursor<BytesMut>,
    heads: &'a mut Cursor<BytesMut>,
    data: &'a mut ChainedData<B>,
}

/// Initialize the connection with this amount of write buffer.
///
/// The minimum MAX_FRAME_SIZE is 16kb, so always be able to send a HEADERS
/// frame that big.
const DEFAULT_BUFFER_CAPACITY: usize = 16 * 1_024;

/// Chain payloads bigger than this when vectored I/O is enabled. The remote
/// will never advertise a max frame size less than this (well, the spec says
/// the max frame size can't be less than 16kb, so not even close).
const CHAIN_THRESHOLD: usize = 256;

/// Chain payloads bigger than this when vectored I/O is **not** enabled.
/// A larger value in this scenario will reduce the number of small and
/// fragmented data being sent, and hereby improve the throughput.
const CHAIN_THRESHOLD_WITHOUT_VECTORED_IO: usize = 1024;

const MAX_IO_SLICES: usize = 64;
const LEADING_IO_SLICES: usize = 2;
const IO_SLICES_PER_CHAINED_FRAME: usize = 2;
const MAX_CHAINED_FRAMES: usize =
    1 + (MAX_IO_SLICES - LEADING_IO_SLICES) / IO_SLICES_PER_CHAINED_FRAME;
const SINGLE_FRAME: usize = 1;

// TODO: Make generic
impl<T, B> FramedWrite<T, B>
where
    T: AsyncWrite + Unpin,
    B: Buf,
{
    pub fn new(inner: T) -> FramedWrite<T, B> {
        let (chain_threshold, max_chained_frames) = if inner.is_write_vectored() {
            (CHAIN_THRESHOLD, MAX_CHAINED_FRAMES)
        } else {
            (CHAIN_THRESHOLD_WITHOUT_VECTORED_IO, SINGLE_FRAME)
        };
        FramedWrite {
            inner,
            final_flush_done: false,
            encoder: Encoder {
                hpack: hpack::Encoder::default(),
                buf: Cursor::new(BytesMut::with_capacity(DEFAULT_BUFFER_CAPACITY)),
                next: None,
                chained_heads: Cursor::new(BytesMut::new()),
                last_data_frame: None,
                max_frame_size: frame::DEFAULT_MAX_FRAME_SIZE,
                chain_threshold,
                min_buffer_capacity: chain_threshold + frame::HEADER_LEN,
                max_chained_frames,
            },
        }
    }

    /// Returns `Ready` when `send` is able to accept a frame
    ///
    /// Calling this function may result in the current contents of the buffer
    /// to be flushed to `T`.
    pub fn poll_ready(&mut self, cx: &mut Context) -> Poll<io::Result<()>> {
        if !self.encoder.has_capacity() {
            // Try flushing
            ready!(self.flush(cx))?;

            if !self.encoder.has_capacity() {
                return Poll::Pending;
            }
        }

        Poll::Ready(Ok(()))
    }

    /// Returns whether a frame can be buffered without first flushing the
    /// underlying I/O object.
    pub(crate) fn has_capacity(&self) -> bool {
        self.encoder.has_capacity()
    }

    /// Buffer a frame.
    ///
    /// `poll_ready` must be called first to ensure that a frame may be
    /// accepted.
    pub fn buffer(&mut self, item: Frame<B>) -> Result<(), UserError> {
        self.encoder.buffer(item)
    }

    /// Flush buffered data to the wire
    pub fn flush(&mut self, cx: &mut Context) -> Poll<io::Result<()>> {
        let span = tracing::trace_span!("FramedWrite::flush");
        let _e = span.enter();

        loop {
            while !self.encoder.is_empty() {
                let n = match self.encoder.next {
                    Some(Next::Data(ref mut data)) => {
                        tracing::trace!(queued_data_frame = true);
                        let mut buf = ChainedFrames {
                            buf: &mut self.encoder.buf,
                            heads: &mut self.encoder.chained_heads,
                            data,
                        };
                        ready!(poll_write_buf(Pin::new(&mut self.inner), cx, &mut buf))?
                    }
                    _ => {
                        tracing::trace!(queued_data_frame = false);
                        ready!(poll_write_buf(
                            Pin::new(&mut self.inner),
                            cx,
                            &mut self.encoder.buf
                        ))?
                    }
                };
                if n == 0 {
                    // No progress is possible; retrying would busy-loop.
                    tracing::trace!("write returned zero, but non-zero bytes remaining");
                    return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
                }
            }

            match self.encoder.unset_frame() {
                ControlFlow::Continue => (),
                ControlFlow::Break => break,
            }
        }

        tracing::trace!("flushing buffer");
        // Flush the upstream
        ready!(Pin::new(&mut self.inner).poll_flush(cx))?;

        Poll::Ready(Ok(()))
    }

    /// Close the codec
    pub fn shutdown(&mut self, cx: &mut Context) -> Poll<io::Result<()>> {
        if !self.final_flush_done {
            ready!(self.flush(cx))?;
            self.final_flush_done = true;
        }
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[must_use]
enum ControlFlow {
    Continue,
    Break,
}

impl<B> Encoder<B>
where
    B: Buf,
{
    fn unset_frame(&mut self) -> ControlFlow {
        // Clear internal buffer
        self.buf.set_position(0);
        self.buf.get_mut().clear();
        debug_assert!(!self.chained_heads.has_remaining());
        self.chained_heads.set_position(0);
        self.chained_heads.get_mut().clear();

        // The data frame has been written, so unset it
        match self.next.take() {
            Some(Next::Data(data)) => {
                self.last_data_frame = Some(data.frame);
                debug_assert!(self.is_empty());
                ControlFlow::Break
            }
            Some(Next::Continuation(frame)) => {
                // Buffer the continuation frame, then try to write again
                let mut buf = limited_write_buf!(self);
                if let Some(continuation) = frame.encode(&mut buf) {
                    self.next = Some(Next::Continuation(continuation));
                }
                ControlFlow::Continue
            }
            None => ControlFlow::Break,
        }
    }

    fn buffer(&mut self, item: Frame<B>) -> Result<(), UserError> {
        // Ensure that we have enough capacity to accept the write.
        assert!(self.has_capacity());
        let span = tracing::trace_span!("FramedWrite::buffer", frame = ?item);
        let _e = span.enter();

        tracing::debug!(frame = ?item, "send");

        match item {
            Frame::Data(mut v) => {
                // Ensure that the payload is not greater than the max frame.
                let len = v.payload().remaining();

                if len > self.max_data_len() {
                    return Err(PayloadTooBig);
                }

                if len >= self.chain_threshold {
                    let frame_size = self.max_frame_size();
                    let end_stream = v.is_end_stream();

                    // Encode the frame head to the buffer
                    let mut dst = self.buf.get_mut();
                    for start in (0..len).step_by(frame_size) {
                        let frame_len = frame_size.min(len - start);
                        v.set_end_stream(end_stream && start + frame_len == len);
                        v.head().encode(frame_len, dst);
                        dst = self.chained_heads.get_mut();
                    }

                    let mut frame_rem = len.min(frame_size);
                    if self.buf.get_ref().remaining() < self.chain_threshold {
                        let extra_bytes = self.chain_threshold - self.buf.remaining();
                        self.buf.get_mut().put(v.payload_mut().take(extra_bytes));
                        frame_rem -= extra_bytes;
                    }

                    // Save the data frame
                    self.next = Some(Next::Data(ChainedData {
                        frame: v,
                        frame_rem,
                        frame_size,
                    }));
                } else {
                    v.encode_chunk(self.buf.get_mut());

                    // The chunk has been fully encoded, so there is no need to
                    // keep it around
                    assert_eq!(v.payload().remaining(), 0, "chunk not fully encoded");

                    // Save off the last frame...
                    self.last_data_frame = Some(v);
                }
            }
            Frame::Headers(v) => {
                let mut buf = limited_write_buf!(self);
                if let Some(continuation) = v.encode(&mut self.hpack, &mut buf) {
                    self.next = Some(Next::Continuation(continuation));
                }
            }
            Frame::PushPromise(v) => {
                let mut buf = limited_write_buf!(self);
                if let Some(continuation) = v.encode(&mut self.hpack, &mut buf) {
                    self.next = Some(Next::Continuation(continuation));
                }
            }
            Frame::Settings(v) => {
                v.encode(self.buf.get_mut());
                tracing::trace!(rem = self.buf.remaining(), "encoded settings");
            }
            Frame::GoAway(v) => {
                v.encode(self.buf.get_mut());
                tracing::trace!(rem = self.buf.remaining(), "encoded go_away");
            }
            Frame::Ping(v) => {
                v.encode(self.buf.get_mut());
                tracing::trace!(rem = self.buf.remaining(), "encoded ping");
            }
            Frame::WindowUpdate(v) => {
                v.encode(self.buf.get_mut());
                tracing::trace!(rem = self.buf.remaining(), "encoded window_update");
            }

            Frame::Priority(_) => {
                /*
                v.encode(self.buf.get_mut());
                tracing::trace!("encoded priority; rem={:?}", self.buf.remaining());
                */
                unimplemented!();
            }
            Frame::Reset(v) => {
                v.encode(self.buf.get_mut());
                tracing::trace!(rem = self.buf.remaining(), "encoded reset");
            }
        }

        Ok(())
    }

    fn has_capacity(&self) -> bool {
        self.next.is_none()
            && (self.buf.get_ref().capacity() - self.buf.get_ref().len()
                >= self.min_buffer_capacity)
    }

    fn is_empty(&self) -> bool {
        match self.next {
            Some(Next::Data(ref data)) => !data.frame.payload().has_remaining(),
            _ => !self.buf.has_remaining(),
        }
    }
}

impl<B> Encoder<B> {
    fn max_frame_size(&self) -> usize {
        self.max_frame_size as usize
    }

    fn max_data_len(&self) -> usize {
        self.max_frame_size() * self.max_chained_frames
    }
}

impl<B: Buf> ChainedFrames<'_, B> {
    fn head_rem(&self) -> usize {
        frame::HEADER_LEN - self.heads.position() as usize % frame::HEADER_LEN
    }
}

impl<B: Buf> Buf for ChainedFrames<'_, B> {
    fn remaining(&self) -> usize {
        self.buf.remaining() + self.heads.remaining() + self.data.frame.payload().remaining()
    }

    fn chunk(&self) -> &[u8] {
        if self.buf.has_remaining() {
            self.buf.chunk()
        } else if self.data.frame_rem > 0 {
            let chunk = self.data.frame.payload().chunk();
            &chunk[..chunk.len().min(self.data.frame_rem)]
        } else {
            &self.heads.chunk()[..self.head_rem().min(self.heads.remaining())]
        }
    }

    fn chunks_vectored<'a>(&'a self, dst: &mut [IoSlice<'a>]) -> usize {
        let mut n = 0;
        if self.buf.has_remaining() && !dst.is_empty() {
            dst[n] = IoSlice::new(self.buf.chunk());
            n += 1;
        }

        let payload = self.data.frame.payload();
        let mut chunk = payload.chunk();
        if chunk.len() < self.data.frame_rem && n < dst.len() {
            let cnt = payload.chunks_vectored(&mut dst[n..]);
            let mut rem = self.data.frame_rem;
            let fit = dst[n..n + cnt]
                .iter()
                .take_while(|slice| {
                    let fits = slice.len() <= rem;
                    rem = rem.saturating_sub(slice.len());
                    fits
                })
                .count();

            if fit == 0 {
                dst[n] = IoSlice::new(chunk);
                return n + 1;
            }
            return n + fit;
        }

        let mut payload_rem = payload.remaining();
        let mut frame_rem = self.data.frame_rem;
        let mut heads = self.heads.chunk();
        let mut head_rem = self.head_rem();

        while n < dst.len() && payload_rem > 0 {
            if frame_rem == 0 {
                let (head, rest) = heads.split_at(head_rem);
                dst[n] = IoSlice::new(head);
                heads = rest;
                head_rem = frame::HEADER_LEN;
                frame_rem = payload_rem.min(self.data.frame_size);
            } else if chunk.is_empty() {
                break;
            } else {
                let (part, rest) = chunk.split_at(frame_rem.min(chunk.len()));
                dst[n] = IoSlice::new(part);
                chunk = rest;
                frame_rem -= part.len();
                payload_rem -= part.len();
            }
            n += 1;
        }
        n
    }

    fn advance(&mut self, mut cnt: usize) {
        let len = cnt.min(self.buf.remaining());
        self.buf.advance(len);
        cnt -= len;

        while cnt > 0 {
            if self.data.frame_rem == 0 {
                let head_rem = self.head_rem();
                let len = cnt.min(head_rem);
                self.heads.advance(len);
                cnt -= len;
                if len == head_rem {
                    let payload_rem = self.data.frame.payload().remaining();
                    self.data.frame_rem = payload_rem.min(self.data.frame_size);
                }
            } else {
                let len = cnt.min(self.data.frame_rem);
                self.data.frame.payload_mut().advance(len);
                self.data.frame_rem -= len;
                cnt -= len;
            }
        }
    }
}

impl<T, B> FramedWrite<T, B> {
    /// Returns the max frame size that can be sent
    pub fn max_frame_size(&self) -> usize {
        self.encoder.max_frame_size()
    }

    pub fn max_data_len(&self) -> usize {
        self.encoder.max_data_len()
    }

    /// Set the peer's max frame size.
    pub fn set_max_frame_size(&mut self, val: usize) {
        assert!(val <= frame::MAX_MAX_FRAME_SIZE as usize);
        self.encoder.max_frame_size = val as FrameSize;
    }

    /// Set the peer's header table size.
    pub fn set_header_table_size(&mut self, val: usize) {
        self.encoder.hpack.update_max_size(val);
    }

    /// Retrieve the last data frame that has been sent
    pub fn take_last_data_frame(&mut self) -> Option<frame::Data<B>> {
        self.encoder.last_data_frame.take()
    }

    pub fn get_mut(&mut self) -> &mut T {
        &mut self.inner
    }
}

impl<T: AsyncRead + Unpin, B> AsyncRead for FramedWrite<T, B> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

// We never project the Pin to `B`.
impl<T: Unpin, B> Unpin for FramedWrite<T, B> {}

#[cfg(feature = "unstable")]
mod unstable {
    use super::*;

    impl<T, B> FramedWrite<T, B> {
        pub fn get_ref(&self) -> &T {
            &self.inner
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frame::{Reason, StreamId};
    use crate::poll_fn;
    use bytes::buf::Chain;
    use bytes::Bytes;
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};

    const SEEDS: u64 = 300;
    const FRAME_SIZE: usize = frame::DEFAULT_MAX_FRAME_SIZE as usize;
    const FRAME_SIZES: [usize; 4] = [FRAME_SIZE, FRAME_SIZE + 1, 20_000, 65_536];

    struct Writer {
        out: Vec<u8>,
        vectored: bool,
        rng: Option<StdRng>,
    }

    impl Writer {
        fn unvectored() -> Writer {
            Writer {
                out: Vec::new(),
                vectored: false,
                rng: None,
            }
        }

        fn vectored(rng: StdRng) -> Writer {
            Writer {
                out: Vec::new(),
                vectored: true,
                rng: Some(rng),
            }
        }

        fn accept(&mut self, cx: &mut Context, bufs: &[IoSlice]) -> Poll<io::Result<usize>> {
            let len: usize = bufs.iter().map(|buf| buf.len()).sum();
            let mut n = len;
            if let Some(rng) = self.rng.as_mut() {
                if rng.gen_ratio(1, 8) {
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                let max = if rng.gen() { len.min(16) } else { len };
                n = rng.gen_range(1..=max);
            }
            let mut rem = n;
            for buf in bufs {
                let len = rem.min(buf.len());
                self.out.extend_from_slice(&buf[..len]);
                rem -= len;
            }
            Poll::Ready(Ok(n))
        }
    }

    impl AsyncWrite for Writer {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            self.accept(cx, &[IoSlice::new(buf)])
        }

        fn poll_write_vectored(
            mut self: Pin<&mut Self>,
            cx: &mut Context,
            bufs: &[IoSlice],
        ) -> Poll<io::Result<usize>> {
            assert!(self.vectored);
            self.accept(cx, bufs)
        }

        fn is_write_vectored(&self) -> bool {
            self.vectored
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[derive(Clone, Debug)]
    enum Op {
        Data(u32, Bytes, bool),
        Ping,
        WindowUpdate(u32),
        Reset(u32),
        SettingsAck,
    }

    impl Op {
        fn frames<B>(&self, max_len: usize, payload: impl Fn(&Bytes) -> B) -> Vec<Frame<B>> {
            let frame = match *self {
                Op::Data(id, ref data, eos) => {
                    let mut rest = data.clone();
                    let mut frames = Vec::new();
                    while frames.is_empty() || !rest.is_empty() {
                        let chunk = rest.split_to(rest.len().min(max_len));
                        let mut frame = frame::Data::new(StreamId::from(id), payload(&chunk));
                        frame.set_end_stream(eos && rest.is_empty());
                        frames.push(frame.into());
                    }
                    return frames;
                }
                Op::Ping => frame::Ping::new([1; 8]).into(),
                Op::WindowUpdate(id) => frame::WindowUpdate::new(id.into(), 1024).into(),
                Op::Reset(id) => frame::Reset::new(id.into(), Reason::CANCEL).into(),
                Op::SettingsAck => frame::Settings::ack().into(),
            };
            vec![frame]
        }
    }

    fn random_ops(rng: &mut StdRng) -> Vec<Op> {
        (0..rng.gen_range(1..12))
            .map(|_| match rng.gen_range(0..8) {
                0 => Op::Ping,
                1 => Op::WindowUpdate(rng.gen_range(0..4) * 2 + 1),
                2 => Op::Reset(rng.gen_range(0..4) * 2 + 1),
                3 => Op::SettingsAck,
                _ => {
                    let len = match rng.gen_range(0..3) {
                        0 => rng.gen_range(0..1024),
                        _ => rng.gen_range(0..=MAX_CHAINED_FRAMES * FRAME_SIZE),
                    };
                    let seed: u8 = rng.gen();
                    let data: Vec<u8> = (0..len).map(|i| (i % 251) as u8 ^ seed).collect();
                    Op::Data(rng.gen_range(0..4) * 2 + 1, data.into(), rng.gen())
                }
            })
            .collect()
    }

    async fn write_ops<B: Buf>(
        writer: Writer,
        ops: &[Op],
        max_frame_size: usize,
        max_len: usize,
        payload: impl Fn(&Bytes) -> B,
    ) -> Vec<u8> {
        let mut fw = FramedWrite::new(writer);
        fw.set_max_frame_size(max_frame_size);
        for frame in ops.iter().flat_map(|op| op.frames(max_len, &payload)) {
            poll_fn(|cx| fw.poll_ready(cx)).await.unwrap();
            fw.buffer(frame).unwrap();
            fw.take_last_data_frame();
        }
        poll_fn(|cx| fw.flush(cx)).await.unwrap();
        assert!(fw
            .take_last_data_frame()
            .map_or(true, |frame| !frame.payload().has_remaining()));
        fw.inner.out
    }

    fn split(data: &Bytes) -> Chain<Bytes, Bytes> {
        let mid = data.len() / 3;
        data.slice(..mid).chain(data.slice(mid..))
    }

    #[tokio::test]
    async fn chained_frames_match_unchained_frames() {
        for seed in 0..SEEDS {
            let mut rng = StdRng::seed_from_u64(seed);
            let size = FRAME_SIZES[rng.gen_range(0..FRAME_SIZES.len())];
            let ops = random_ops(&mut rng);

            let expected = write_ops(Writer::unvectored(), &ops, size, size, Bytes::clone).await;
            let writer = Writer::vectored(rng.clone());
            let contiguous = write_ops(writer, &ops, size, usize::MAX, Bytes::clone).await;
            assert!(
                expected == contiguous,
                "seed {seed}: contiguous payloads differ"
            );
            let writer = Writer::vectored(rng);
            let split = write_ops(writer, &ops, size, usize::MAX, split).await;
            assert!(expected == split, "seed {seed}: split payloads differ");
        }
    }

    #[test]
    fn unvectored_io_does_not_chain_frames() {
        let mut fw = FramedWrite::<_, Bytes>::new(Writer::unvectored());
        assert_eq!(fw.max_data_len(), fw.max_frame_size());

        let frame = Op::Data(1, Bytes::from(vec![0; FRAME_SIZE + 1]), false)
            .frames(usize::MAX, Bytes::clone)
            .remove(0);
        assert!(matches!(fw.buffer(frame), Err(PayloadTooBig)));
    }
}
