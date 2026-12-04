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

    /// Heads of the DATA frames that follow the one in flight, when a payload
    /// longer than a frame is split into several frames.
    chained_heads: Cursor<BytesMut>,

    /// Last data frame
    last_data_frame: Option<frame::Data<B>>,

    /// Max frame size, this is specified by the peer
    max_frame_size: FrameSize,

    /// Chain payloads bigger than this.
    chain_threshold: usize,

    /// Min buffer required to attempt to write a frame
    min_buffer_capacity: usize,

    /// Max frames a single DATA payload may be split into.
    max_chained_frames: usize,
}

#[derive(Debug)]
enum Next<B> {
    Data(ChainedData<B>),
    Continuation(frame::Continuation),
}

/// A DATA payload written by reference, split into frames of `frame_size`.
#[derive(Debug)]
struct ChainedData<B> {
    frame: frame::Data<B>,

    /// Payload bytes of the current frame not yet written.
    frame_rem: usize,

    frame_size: usize,
}

/// A write buffer followed by a chained DATA payload, with the heads of its
/// frames in between.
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

/// Max DATA frames that one payload is split into when vectored I/O is
/// enabled, so that they go out in a single write.
///
/// `poll_write_buf` passes at most 64 `IoSlice`s to `poll_write_vectored`.
/// The write buffer, which holds the head of the first frame, takes one, the
/// first payload takes one, and every further frame takes two, its head and
/// its payload: 1 + 1 + 2 * 31 = 64.
const MAX_CHAINED_FRAMES: usize = 32;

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
            (CHAIN_THRESHOLD_WITHOUT_VECTORED_IO, 1)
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

        // The data frame has been written, so unset it
        match self.next.take() {
            Some(Next::Data(data)) => {
                debug_assert!(!self.chained_heads.has_remaining());
                self.chained_heads.set_position(0);
                self.chained_heads.get_mut().clear();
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
                // Ensure that the payload fits in the frames that may be
                // chained into one write.
                let len = v.payload().remaining();

                if len > self.max_data_len() {
                    return Err(PayloadTooBig);
                }

                if len >= self.chain_threshold {
                    let frame_size = self.max_frame_size();
                    let first_len = len.min(frame_size);

                    // Encode the frame heads: the first to the buffer, the
                    // others, if the payload spans several frames, aside.
                    let end_stream = v.is_end_stream();
                    v.set_end_stream(end_stream && first_len == len);
                    v.head().encode(first_len, self.buf.get_mut());

                    let mut rest = len - first_len;
                    while rest > 0 {
                        let frame_len = rest.min(frame_size);
                        rest -= frame_len;
                        v.set_end_stream(end_stream && rest == 0);
                        v.head().encode(frame_len, self.chained_heads.get_mut());
                    }

                    let mut frame_rem = first_len;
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
    /// Length of the part of the head of the next frame not yet written.
    fn head_rem(&self) -> usize {
        match self.heads.remaining() % frame::HEADER_LEN {
            0 => frame::HEADER_LEN,
            rem => rem,
        }
    }

    /// Fills `dst` with the rest of the current frame, when its payload is
    /// not contiguous, leaving out any slice that crosses the frame end.
    fn current_frame_vectored<'a>(&'a self, dst: &mut [IoSlice<'a>]) -> usize {
        let payload = self.data.frame.payload();
        let cnt = payload.chunks_vectored(dst);

        let mut rem = self.data.frame_rem;
        let fit = dst[..cnt]
            .iter()
            .take_while(|slice| {
                let fits = slice.len() <= rem;
                rem = rem.saturating_sub(slice.len());
                fits
            })
            .count();

        if fit == 0 {
            dst[0] = IoSlice::new(payload.chunk());
            return 1;
        }
        fit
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
        } else if self.heads.has_remaining() {
            &self.heads.chunk()[..self.head_rem()]
        } else {
            &[]
        }
    }

    fn chunks_vectored<'a>(&'a self, dst: &mut [IoSlice<'a>]) -> usize {
        let mut n = 0;
        if self.buf.has_remaining() && n < dst.len() {
            dst[n] = IoSlice::new(self.buf.chunk());
            n += 1;
        }

        let payload = self.data.frame.payload();
        let mut chunk = payload.chunk();
        if chunk.len() < self.data.frame_rem && n < dst.len() {
            return n + self.current_frame_vectored(&mut dst[n..]);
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
                // The payload is not contiguous past this point.
                return n;
            } else {
                let len = frame_rem.min(chunk.len());
                let (part, rest) = chunk.split_at(len);
                dst[n] = IoSlice::new(part);
                chunk = rest;
                frame_rem -= len;
                payload_rem -= len;
                if frame_rem > 0 {
                    // The payload is not contiguous past this point.
                    return n + 1;
                }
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

    /// Returns the max payload of a DATA frame that can be buffered. Payloads
    /// longer than the max frame size are split into frames written at once.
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
    use bytes::buf::Chain;
    use bytes::Bytes;
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    use std::future::poll_fn;

    /// Accepts writes of random length, and sometimes none at all.
    struct Writer {
        out: Vec<u8>,
        vectored: bool,
        rng: Option<StdRng>,
        writes: usize,
    }

    impl Writer {
        fn new(vectored: bool, rng: Option<StdRng>) -> Writer {
            Writer {
                out: Vec::new(),
                vectored,
                rng,
                writes: 0,
            }
        }

        fn accept(&mut self, cx: &mut Context, len: usize) -> Poll<usize> {
            let rng = match self.rng.as_mut() {
                Some(rng) => rng,
                None => {
                    self.writes += 1;
                    return Poll::Ready(len);
                }
            };
            if rng.gen_ratio(1, 8) {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            self.writes += 1;
            let max = if rng.gen() { len.min(16) } else { len };
            Poll::Ready(rng.gen_range(1..=max))
        }
    }

    impl AsyncWrite for Writer {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            let n = ready!(self.accept(cx, buf.len()));
            self.out.extend_from_slice(&buf[..n]);
            Poll::Ready(Ok(n))
        }

        fn poll_write_vectored(
            mut self: Pin<&mut Self>,
            cx: &mut Context,
            bufs: &[IoSlice],
        ) -> Poll<io::Result<usize>> {
            assert!(self.vectored);
            let len = bufs.iter().map(|buf| buf.len()).sum();
            let n = ready!(self.accept(cx, len));
            let mut rem = n;
            for buf in bufs {
                let len = rem.min(buf.len());
                self.out.extend_from_slice(&buf[..len]);
                rem -= len;
            }
            Poll::Ready(Ok(n))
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
        fn frame<B>(&self, payload: impl Fn(&Bytes) -> B) -> Frame<B> {
            match *self {
                Op::Data(id, ref data, eos) => {
                    let mut frame = frame::Data::new(StreamId::from(id), payload(data));
                    frame.set_end_stream(eos);
                    frame.into()
                }
                Op::Ping => frame::Ping::new([1; 8]).into(),
                Op::WindowUpdate(id) => frame::WindowUpdate::new(id.into(), 1024).into(),
                Op::Reset(id) => frame::Reset::new(id.into(), Reason::CANCEL).into(),
                Op::SettingsAck => frame::Settings::ack().into(),
            }
        }
    }

    fn random_ops(rng: &mut StdRng, max_data_len: usize) -> Vec<Op> {
        (0..rng.gen_range(1..12))
            .map(|_| match rng.gen_range(0..8) {
                0 => Op::Ping,
                1 => Op::WindowUpdate(rng.gen_range(0..4) * 2 + 1),
                2 => Op::Reset(rng.gen_range(0..4) * 2 + 1),
                3 => Op::SettingsAck,
                _ => {
                    let len = match rng.gen_range(0..3) {
                        0 => rng.gen_range(0..1024),
                        _ => rng.gen_range(0..=max_data_len),
                    };
                    let seed: u8 = rng.gen();
                    let data: Vec<u8> = (0..len).map(|i| (i % 251) as u8 ^ seed).collect();
                    Op::Data(rng.gen_range(0..4) * 2 + 1, data.into(), rng.gen())
                }
            })
            .collect()
    }

    async fn write_all<B: Buf>(fw: &mut FramedWrite<Writer, B>, frames: Vec<Frame<B>>) {
        for frame in frames {
            poll_fn(|cx| fw.poll_ready(cx)).await.unwrap();
            fw.buffer(frame).unwrap();
            fw.take_last_data_frame();
        }
        poll_fn(|cx| fw.flush(cx)).await.unwrap();
        assert!(fw
            .take_last_data_frame()
            .map_or(true, |frame| !frame.payload().has_remaining()));
    }

    /// Writes `ops` the way `FramedWrite` did before payloads were chained:
    /// one frame of at most the max frame size at a time, without vectored
    /// I/O.
    async fn write_unchained(ops: &[Op], max_frame_size: usize) -> Vec<u8> {
        let mut fw = FramedWrite::new(Writer::new(false, None));
        fw.set_max_frame_size(max_frame_size);
        let mut frames = Vec::new();
        for op in ops {
            match *op {
                Op::Data(id, ref data, eos) if data.len() > max_frame_size => {
                    let mut data = data.clone();
                    while !data.is_empty() {
                        let chunk = data.split_to(data.len().min(max_frame_size));
                        frames
                            .push(Op::Data(id, chunk, eos && data.is_empty()).frame(Bytes::clone));
                    }
                }
                _ => frames.push(op.frame(Bytes::clone)),
            }
        }
        write_all(&mut fw, frames).await;
        fw.inner.out
    }

    async fn write_chained<B: Buf>(
        ops: &[Op],
        max_frame_size: usize,
        rng: StdRng,
        payload: impl Fn(&Bytes) -> B,
    ) -> Vec<u8> {
        let mut fw = FramedWrite::new(Writer::new(true, Some(rng)));
        fw.set_max_frame_size(max_frame_size);
        let frames = ops.iter().map(|op| op.frame(&payload)).collect();
        write_all(&mut fw, frames).await;
        fw.inner.out
    }

    /// Splits a payload in two chunks, so that it is not contiguous.
    fn split(data: &Bytes) -> Chain<Bytes, Bytes> {
        let mid = data.len() / 3;
        data.slice(..mid).chain(data.slice(mid..))
    }

    #[tokio::test]
    async fn chained_frames_match_unchained_frames() {
        for seed in 0..300 {
            let mut rng = StdRng::seed_from_u64(seed);
            let max_frame_size = [16_384, 16_385, 20_000, 65_536][rng.gen_range(0..4)];
            let max_data_len = max_frame_size * MAX_CHAINED_FRAMES;
            let ops = random_ops(&mut rng, max_data_len.min(MAX_CHAINED_FRAMES * 16_384));

            let expected = write_unchained(&ops, max_frame_size).await;
            let contiguous = write_chained(&ops, max_frame_size, rng.clone(), Bytes::clone).await;
            assert!(
                expected == contiguous,
                "seed {seed}: contiguous payloads differ"
            );
            let split = write_chained(&ops, max_frame_size, rng, split).await;
            assert!(expected == split, "seed {seed}: split payloads differ");
        }
    }

    #[tokio::test]
    async fn chained_frames_go_out_in_one_write() {
        let data = Bytes::from(vec![7; MAX_CHAINED_FRAMES * 16_384]);
        let ops = [Op::Ping, Op::Data(1, data, true)];
        let mut fw = FramedWrite::new(Writer::new(true, None));
        assert_eq!(fw.max_data_len(), MAX_CHAINED_FRAMES * 16_384);

        let frames = ops.iter().map(|op| op.frame(Bytes::clone)).collect();
        write_all(&mut fw, frames).await;

        assert_eq!(fw.inner.writes, 1);
        assert!(fw.inner.out == write_unchained(&ops, 16_384).await);
    }

    #[tokio::test]
    async fn chained_frames_hold_back_further_frames() {
        let mut rng = StdRng::seed_from_u64(0);
        let mut fw = FramedWrite::new(Writer::new(true, Some(rng.clone())));
        let data = Bytes::from(vec![7; 4 * 16_384]);
        fw.buffer(Op::Data(1, data.clone(), false).frame(Bytes::clone))
            .unwrap();
        assert!(!fw.has_capacity());

        poll_fn(|cx| fw.poll_ready(cx)).await.unwrap();
        let written = fw.take_last_data_frame().unwrap();
        assert!(!written.payload().has_remaining());
        assert_eq!(fw.inner.out.len(), 4 * (frame::HEADER_LEN + 16_384));

        let ops = random_ops(&mut rng, 0);
        assert!(fw.inner.out == write_unchained(&[Op::Data(1, data, false)], 16_384).await);
        write_all(
            &mut fw,
            ops.iter().map(|op| op.frame(Bytes::clone)).collect(),
        )
        .await;
    }

    #[test]
    fn unvectored_io_does_not_chain_frames() {
        let mut fw = FramedWrite::<_, Bytes>::new(Writer::new(false, None));
        assert_eq!(fw.max_data_len(), fw.max_frame_size());

        let frame = Op::Data(1, Bytes::from(vec![0; 16_385]), false).frame(Bytes::clone);
        assert!(matches!(fw.buffer(frame), Err(PayloadTooBig)));
    }
}
