use futures::StreamExt;
use h2::client::{Connection, SendRequest};
use h2::{RecvStream, SendStream};
use h2_support::prelude::*;
use h2_support::util::yield_once;
use tokio::sync::oneshot;

const FRAME: usize = 16_384;
const WINDOW: u32 = 8 * 1024 * 1024;
const CHAINED_FRAMES: usize = 32;

fn body(len: usize) -> Bytes {
    (0..len).map(|i| (i % 251) as u8).collect::<Vec<_>>().into()
}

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

async fn start_post(
    client: &mut SendRequest<Bytes>,
    conn: &mut Connection<mock::Mock, Bytes>,
) -> (Response<RecvStream>, SendStream<Bytes>) {
    let request = Request::post("https://www.example.com/").body(()).unwrap();
    let (response, stream) = client.send_request(request, false).unwrap();
    let response = conn.drive(response).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    (response, stream)
}

#[tokio::test]
async fn large_body_chains_frames_into_few_writes() {
    h2_support::trace_init!();
    let (io, mut srv) = mock::new_vectored();
    let data = body(2 * CHAINED_FRAMES * FRAME);
    let expected = data.clone();

    let srv = async move {
        accept_client(&mut srv).await;
        recv_request(&mut srv, 1).await;
        let writes = srv.writes();
        srv.send_frame(frames::headers(1).response(200).eos()).await;
        recv_body(&mut srv, 1, &expected, true).await;
        assert_eq!(srv.writes() - writes, 2);
    };

    let client = async move {
        let (mut client, mut conn) = client::handshake(io).await.unwrap();
        let (_response, mut stream) = start_post(&mut client, &mut conn).await;
        stream.send_data(data, true).unwrap();
        conn.await.unwrap();
    };

    join(srv, client).await;
}

#[tokio::test]
async fn large_bodies_on_several_streams_stay_in_order() {
    h2_support::trace_init!();
    let (io, mut srv) = mock::new_vectored();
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
        let mut last = None;
        while open > 0 {
            let data = assert_data!(srv.next().await.unwrap().unwrap());
            let i = ids.iter().position(|&id| data.stream_id() == id).unwrap();
            if open == ids.len() {
                assert_ne!(last, Some(i));
            }
            last = Some(i);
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
            streams.push(start_post(&mut client, &mut conn).await.1);
        }

        for (stream, data) in streams.iter_mut().zip(bodies) {
            stream.send_data(data, true).unwrap();
        }
        conn.await.unwrap();
    };

    join(srv, client).await;
}

#[tokio::test]
async fn chained_frames_count_toward_max_send_buffer_size() {
    h2_support::trace_init!();
    let (io, mut srv) = mock::new_vectored();
    let data = body(16 * FRAME);
    let expected = data.clone();
    let (queued_tx, queued_rx) = oneshot::channel();

    let srv = async move {
        accept_client(&mut srv).await;
        recv_request(&mut srv, 1).await;
        srv.pause_writes();
        srv.send_frame(frames::headers(1).response(200).eos()).await;
        queued_rx.await.unwrap();

        srv.unbounded_bytes().await;
        recv_body(&mut srv, 1, &expected, false).await;
        srv.recv_frame(frames::data(1, &b""[..]).eos()).await;
    };

    let client = async move {
        let (mut client, mut conn) = client::Builder::new()
            .max_send_buffer_size(4 * FRAME)
            .handshake::<_, Bytes>(io)
            .await
            .unwrap();
        let (_response, mut stream) = start_post(&mut client, &mut conn).await;
        stream.reserve_capacity(2 * CHAINED_FRAMES * FRAME);
        assert_eq!(stream.capacity(), 4 * FRAME);
        stream.send_data(data, false).unwrap();
        assert_eq!(stream.capacity(), 0);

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
