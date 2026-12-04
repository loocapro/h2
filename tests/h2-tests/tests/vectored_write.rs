//! DATA payloads longer than a frame, written with vectored I/O.

use futures::StreamExt;
use h2::frame::Frame;
use h2_support::prelude::*;
use h2_support::util::yield_once;
use tokio::sync::oneshot;

const FRAME: usize = 16_384;
const WINDOW: u32 = 8 * 1024 * 1024;

fn body(len: usize) -> Bytes {
    (0..len).map(|i| (i % 251) as u8).collect::<Vec<_>>().into()
}

fn post() -> Request<()> {
    Request::builder()
        .method(Method::POST)
        .uri("https://www.example.com/")
        .body(())
        .unwrap()
}

/// Accepts the client handshake and opens the windows for large bodies.
async fn accept_client(srv: &mut mock::Handle) {
    let settings = srv
        .assert_client_handshake_with_settings(frames::settings().initial_window_size(WINDOW))
        .await;
    assert_default_settings!(settings);
    srv.send_frame(frames::window_update(0, WINDOW - 65_535))
        .await;
}

async fn recv_request(srv: &mut mock::Handle, id: u32) {
    srv.recv_frame(frames::headers(id).request("POST", "https://www.example.com/"))
        .await;
}

async fn recv_body(srv: &mut mock::Handle, id: u32, body: &[u8], eos: bool) {
    let mut chunks = body.chunks(FRAME).peekable();
    while let Some(chunk) = chunks.next() {
        let frame = frames::data(id, chunk);
        if eos && chunks.peek().is_none() {
            srv.recv_frame(frame.eos()).await;
        } else {
            srv.recv_frame(frame).await;
        }
    }
}

#[tokio::test]
async fn large_body_with_partial_vectored_writes() {
    h2_support::trace_init!();
    // Writes end inside frame heads, inside payloads and on frame bounds.
    let (io, mut srv) = mock::new_vectored(&[1, 7, 9, 10, 100, 16_393, 3, 40_000, 5, 1 << 20]);
    let data = body(50 * FRAME + 123);
    let expected = data.clone();

    let srv = async move {
        accept_client(&mut srv).await;
        recv_request(&mut srv, 1).await;
        srv.send_frame(frames::headers(1).response(200).eos()).await;
        recv_body(&mut srv, 1, &expected, true).await;
    };

    let client = async move {
        let (mut client, mut conn) = client::handshake(io).await.unwrap();
        let (response, mut stream) = client.send_request(post(), false).unwrap();
        let response = conn.drive(response).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        stream.send_data(data, true).unwrap();
        conn.await.unwrap();
    };

    join(srv, client).await;
}

#[tokio::test]
async fn large_body_chains_frames_into_few_writes() {
    h2_support::trace_init!();
    let (io, mut srv) = mock::new_vectored(&[]);
    let data = body(64 * FRAME);
    let expected = data.clone();

    let srv = async move {
        accept_client(&mut srv).await;
        recv_request(&mut srv, 1).await;
        let writes = srv.writes();
        srv.send_frame(frames::headers(1).response(200).eos()).await;
        recv_body(&mut srv, 1, &expected, true).await;

        // A vectored write takes up to 64 slices, so 32 frames at once.
        assert_eq!(srv.writes() - writes, 2);
    };

    let client = async move {
        let (mut client, mut conn) = client::handshake(io).await.unwrap();
        let (response, mut stream) = client.send_request(post(), false).unwrap();
        let response = conn.drive(response).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        stream.send_data(data, true).unwrap();
        conn.await.unwrap();
    };

    join(srv, client).await;
}

#[tokio::test]
async fn large_bodies_on_several_streams_stay_in_order() {
    h2_support::trace_init!();
    let (io, mut srv) = mock::new_vectored(&[3, 50_000, 17, 9, 70_000]);
    let ids = [1, 3, 5];
    let bodies: Vec<Bytes> = ids
        .iter()
        .map(|&id| body(20 * FRAME + id as usize))
        .collect();
    let expected = bodies.clone();

    let srv = async move {
        accept_client(&mut srv).await;
        for id in ids {
            recv_request(&mut srv, id).await;
            srv.send_frame(frames::headers(id).response(200).eos())
                .await;
        }

        let mut received = vec![Vec::new(); ids.len()];
        let mut open = ids.len();
        while open > 0 {
            let data = assert_data!(srv.next().await.unwrap().unwrap());
            let i = ids.iter().position(|&id| data.stream_id() == id).unwrap();
            assert!(data.payload().len() <= FRAME);
            received[i].extend_from_slice(data.payload());
            if data.is_end_stream() {
                assert_eq!(received[i], expected[i]);
                open -= 1;
            }
        }
    };

    let client = async move {
        let (mut client, mut conn) = client::handshake(io).await.unwrap();
        let mut streams = Vec::new();
        for _ in ids {
            let (response, stream) = client.send_request(post(), false).unwrap();
            let response = conn.drive(response).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            streams.push(stream);
        }

        for (stream, data) in streams.iter_mut().zip(bodies) {
            stream.send_data(data, true).unwrap();
        }
        conn.await.unwrap();
    };

    join(srv, client).await;
}

#[tokio::test]
async fn control_frames_and_trailers_around_chained_frames() {
    h2_support::trace_init!();
    let (io, mut srv) = mock::new_vectored(&[11, 20_000, 5, 300_000]);
    let data = body(40 * FRAME + 1);
    let expected = data.clone();

    let srv = async move {
        accept_client(&mut srv).await;
        recv_request(&mut srv, 1).await;
        srv.send_frame(frames::headers(1).response(200)).await;
        srv.send_frame(frames::ping([7; 8])).await;
        srv.send_frame(frames::settings().max_concurrent_streams(10))
            .await;
        srv.send_frame(frames::window_update(1, 1_000)).await;

        let (mut pong, mut settings_ack) = (false, false);
        let mut received = Vec::new();
        loop {
            match srv.next().await.unwrap().unwrap() {
                Frame::Data(data) => {
                    assert!(!data.is_end_stream());
                    received.extend_from_slice(data.payload());
                }
                Frame::Ping(ping) => {
                    assert!(ping.is_ack());
                    pong = true;
                }
                Frame::Settings(settings) => {
                    assert!(settings.is_ack());
                    settings_ack = true;
                }
                Frame::Headers(trailers) => {
                    assert!(trailers.is_end_stream());
                    assert_eq!(trailers.into_fields()["x-trailer"], "done");
                    break;
                }
                frame => panic!("unexpected frame: {:?}", frame),
            }
        }
        assert_eq!(received, expected);
        assert!(pong && settings_ack);
        srv.send_frame(frames::data(1, &b""[..]).eos()).await;
    };

    let client = async move {
        let (mut client, mut conn) = client::handshake(io).await.unwrap();
        let (response, mut stream) = client.send_request(post(), false).unwrap();
        let response = conn.drive(response).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        stream.send_data(data, false).unwrap();
        let mut trailers = HeaderMap::new();
        trailers.insert("x-trailer", "done".parse().unwrap());
        stream.send_trailers(trailers).unwrap();

        let body = util::concat(response.into_body());
        drop(client);
        conn.drive(body).await.unwrap();
        conn.await.unwrap();
    };

    join(srv, client).await;
}

#[tokio::test]
async fn reset_stream_with_chained_frames_in_flight() {
    h2_support::trace_init!();
    let (io, mut srv) = mock::new_vectored(&[]);
    let data = body(64 * FRAME);
    let expected = data.slice(..32 * FRAME);
    let (reset_tx, reset_rx) = oneshot::channel();
    let (done_tx, done_rx) = oneshot::channel();

    let srv = async move {
        accept_client(&mut srv).await;
        recv_request(&mut srv, 1).await;
        srv.set_write_capacity(0);
        srv.send_frame(frames::headers(1).response(200)).await;
        reset_rx.await.unwrap();

        // The frames chained into the write in flight complete, then the
        // reset follows and the rest of the body is dropped.
        srv.set_write_capacity(usize::MAX);
        recv_body(&mut srv, 1, &expected, false).await;
        srv.recv_frame(frames::reset(1).cancel()).await;
        srv.ping_pong([1; 8]).await;
        done_tx.send(()).unwrap();
    };

    let client = async move {
        let (mut client, mut conn) = client::handshake(io).await.unwrap();
        let (response, mut stream) = client.send_request(post(), false).unwrap();
        let response = conn.drive(response).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        stream.send_data(data, false).unwrap();
        conn.drive(yield_once()).await;
        stream.send_reset(Reason::CANCEL);
        reset_tx.send(()).unwrap();
        conn.drive(done_rx).await.unwrap();
    };

    join(srv, client).await;
}

#[tokio::test]
async fn chained_frames_count_toward_max_send_buffer_size() {
    h2_support::trace_init!();
    let (io, mut srv) = mock::new_vectored(&[]);
    let data = body(16 * FRAME);
    let expected = data.clone();
    let (queued_tx, queued_rx) = oneshot::channel();

    let srv = async move {
        accept_client(&mut srv).await;
        recv_request(&mut srv, 1).await;
        srv.set_write_capacity(0);
        srv.send_frame(frames::headers(1).response(200).eos()).await;
        queued_rx.await.unwrap();

        srv.set_write_capacity(usize::MAX);
        recv_body(&mut srv, 1, &expected, false).await;
        srv.recv_frame(frames::data(1, &b""[..]).eos()).await;
    };

    let client = async move {
        let (mut client, mut conn) = client::Builder::new()
            .max_send_buffer_size(4 * FRAME)
            .handshake::<_, Bytes>(io)
            .await
            .unwrap();
        let (response, mut stream) = client.send_request(post(), false).unwrap();
        let response = conn.drive(response).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        stream.reserve_capacity(32 * FRAME);
        assert_eq!(stream.capacity(), 4 * FRAME);
        stream.send_data(data, false).unwrap();
        assert_eq!(stream.capacity(), 0);

        // The whole body is now in the codec, but not yet written.
        conn.drive(yield_once()).await;
        assert_eq!(stream.capacity(), 0);
        queued_tx.send(()).unwrap();

        let mut stream = conn.drive(util::wait_for_capacity(stream, 4 * FRAME)).await;
        stream.send_data(Bytes::new(), true).unwrap();
        drop(client);
        conn.await.unwrap();
    };

    join(srv, client).await;
}
