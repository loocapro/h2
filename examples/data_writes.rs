//! Serves bodies of a given size over loopback TCP to many connections, and
//! reports the server's write calls and, on Linux, its CPU time per body.
//!
//!     cargo run --release --example data_writes -- \
//!         <body size> <connections> <bodies per stream> [runs] [streams per connection]

use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;

use bytes::Bytes;
use h2::{client, server};
use http::{Request, Response};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

const WINDOW: u32 = 64 * 1024 * 1024;

#[derive(Default)]
struct Counters {
    writes: AtomicU64,
    pending: AtomicU64,
}

/// Counts the write calls made to the I/O, forwarding vectored writes.
struct Counting {
    io: TcpStream,
    counters: Arc<Counters>,
}

impl Counting {
    fn count<T>(&self, poll: Poll<io::Result<T>>) -> Poll<io::Result<T>> {
        let counter = match poll {
            Poll::Ready(_) => &self.counters.writes,
            Poll::Pending => &self.counters.pending,
        };
        counter.fetch_add(1, Ordering::Relaxed);
        poll
    }
}

impl AsyncRead for Counting {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl AsyncWrite for Counting {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let poll = Pin::new(&mut self.io).poll_write(cx, buf);
        self.count(poll)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let poll = Pin::new(&mut self.io).poll_write_vectored(cx, bufs);
        self.count(poll)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

/// CPU time of the calling thread in nanoseconds, where available.
fn thread_cpu_ns() -> Option<u64> {
    let stat = std::fs::read_to_string("/proc/thread-self/schedstat").ok()?;
    stat.split_whitespace().next()?.parse().ok()
}

struct Run {
    writes: u64,
    pending: u64,
    cpu_ns: Option<u64>,
    secs: f64,
}

fn serve(listener: std::net::TcpListener, body: Bytes, stop: oneshot::Receiver<()>) -> Run {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let counters = Arc::new(Counters::default());
    let cpu_start = thread_cpu_ns();
    let start = Instant::now();

    let accept = {
        let counters = counters.clone();
        async move {
            let listener = TcpListener::from_std(listener).unwrap();
            loop {
                let (io, _) = listener.accept().await.unwrap();
                io.set_nodelay(true).unwrap();
                let io = Counting {
                    io,
                    counters: counters.clone(),
                };
                let body = body.clone();
                tokio::spawn(async move {
                    let mut conn = server::Builder::new()
                        .initial_window_size(WINDOW)
                        .initial_connection_window_size(WINDOW)
                        .handshake::<_, Bytes>(io)
                        .await
                        .unwrap();
                    while let Some(request) = conn.accept().await {
                        let (_, mut respond) = request.unwrap();
                        let mut send = respond.send_response(Response::new(()), false).unwrap();
                        send.send_data(body.clone(), true).unwrap();
                    }
                });
            }
        }
    };
    rt.spawn(accept);
    rt.block_on(stop).unwrap();

    Run {
        writes: counters.writes.load(Ordering::Relaxed),
        pending: counters.pending.load(Ordering::Relaxed),
        cpu_ns: cpu_start.and_then(|start| Some(thread_cpu_ns()? - start)),
        secs: start.elapsed().as_secs_f64(),
    }
}

async fn fetch(addr: std::net::SocketAddr, streams: usize, bodies: usize, size: usize) {
    let io = TcpStream::connect(addr).await.unwrap();
    io.set_nodelay(true).unwrap();
    let (mut client, conn) = client::Builder::new()
        .initial_window_size(WINDOW)
        .initial_connection_window_size(WINDOW)
        .handshake::<_, Bytes>(io)
        .await
        .unwrap();
    tokio::spawn(async move { conn.await.unwrap() });
    client = client.ready().await.unwrap();

    let streams: Vec<_> = (0..streams)
        .map(|_| {
            let mut client = client.clone();
            tokio::spawn(async move {
                for _ in 0..bodies {
                    client = client.ready().await.unwrap();
                    let request = Request::get("http://localhost/").body(()).unwrap();
                    let (response, _) = client.send_request(request, true).unwrap();
                    let mut body = response.await.unwrap().into_body();
                    let mut received = 0;
                    while let Some(data) = body.data().await {
                        let data = data.unwrap();
                        received += data.len();
                        body.flow_control().release_capacity(data.len()).unwrap();
                    }
                    assert_eq!(received, size);
                }
            })
        })
        .collect();
    for stream in streams {
        stream.await.unwrap();
    }
}

fn run(size: usize, connections: usize, streams: usize, bodies: usize) -> Run {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let addr = listener.local_addr().unwrap();
    let body = Bytes::from(vec![0x5a; size]);
    let (stop_tx, stop_rx) = oneshot::channel();
    let server = std::thread::spawn(move || serve(listener, body, stop_rx));

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let clients: Vec<_> = (0..connections)
            .map(|_| tokio::spawn(fetch(addr, streams, bodies, size)))
            .collect();
        for client in clients {
            client.await.unwrap();
        }
    });
    stop_tx.send(()).unwrap();
    server.join().unwrap()
}

fn main() {
    let args: Vec<usize> = std::env::args()
        .skip(1)
        .map(|arg| arg.parse().expect("numeric argument"))
        .collect();
    let (size, connections, bodies) = (args[0], args[1], args[2]);
    let runs = args.get(3).copied().unwrap_or(5);
    let streams = args.get(4).copied().unwrap_or(1);
    let total = (connections * streams * bodies) as f64;

    println!("size={size} connections={connections} streams={streams} bodies_per_stream={bodies}");
    println!("run writes/body pending/body cpu_us/body wall_s");
    for i in 0..runs {
        let run = run(size, connections, streams, bodies);
        let cpu = run.cpu_ns.map_or("n/a".to_string(), |ns| {
            format!("{:.2}", ns as f64 / total / 1e3)
        });
        println!(
            "{i} {:.3} {:.3} {cpu} {:.3}",
            run.writes as f64 / total,
            run.pending as f64 / total,
            run.secs,
        );
    }
}
