use bytes::Bytes;
use drpc::{
    CallOptions, Client, ConnectionOptions, Mux, ServerOptions, Status,
    observe::{Event, Observer},
};
use drpc::{RpcConnection as _, RpcRecv as _, RpcSend as _};
use drpc_pool::{Options, Pool, PooledStream};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicIsize, Ordering},
    },
    time::Duration,
};

#[derive(Debug, Default)]
struct Drivers(AtomicIsize);
impl Observer for Drivers {
    fn event(&self, event: &Event<'_>) {
        match event {
            Event::Connected => {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
            Event::Disconnected { .. } => {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
            _ => {}
        }
    }
}

pub async fn exercise(events: &[u8]) {
    tokio::time::timeout(Duration::from_secs(2), async {
        let policy = events.first().copied().unwrap_or(0);
        let pool = Pool::new({
            let mut options = Options::default();
            options.capacity = Some(usize::from(policy & 3));
            options.key_capacity = Some(1 + usize::from((policy >> 2) & 1));
            options.expiration = (policy & 8 != 0).then_some(Duration::from_millis(2));
            options
        })
        .unwrap();
        let mut mux = Mux::new();
        mux.register("/echo", |_, mut stream| async move {
            while let Some(message) = stream
                .recv()
                .await
                .map_err(|error| Status::new(0, error.to_string()))?
            {
                stream
                    .send(message)
                    .await
                    .map_err(|error| Status::new(0, error.to_string()))?;
            }
            Ok(())
        })
        .unwrap();
        let mux = Arc::new(mux);
        let drivers = Arc::new(Drivers::default());
        let servers = Mutex::new(Vec::new());
        let probes = Mutex::new(Vec::new());
        let dial = |_| async {
            let (io, peer) = tokio::io::duplex(32);
            servers
                .lock()
                .unwrap()
                .push(tokio::spawn(drpc::serve_connection(
                    peer,
                    mux.clone(),
                    ServerOptions::default(),
                )));
            let client = Client::attach(io, {
                let mut options = ConnectionOptions::default();
                options.soft_cancel = true;
                options.observer = Some(drivers.clone());
                options
            })?;
            probes.lock().unwrap().push(client.clone());
            Ok(client)
        };
        let mut streams: [Option<PooledStream>; 4] = std::array::from_fn(|_| None);
        for &event in events.iter().take(64) {
            let slot = usize::from((event >> 3) & 3);
            let client = pool.get((event >> 5) % 3, dial);
            match event % 10 {
                0 => {
                    streams[slot] = Some(
                        client
                            .open(Bytes::from_static(b"/echo"), CallOptions::default())
                            .await
                            .unwrap(),
                    );
                }
                1 => {
                    if let Some(stream) = &mut streams[slot] {
                        let bytes = Bytes::from_static(b"abc");
                        if stream.send(bytes.clone()).await.is_ok() {
                            assert_eq!(stream.recv().await.unwrap(), Some(bytes));
                        }
                    }
                }
                2 => {
                    if let Some(mut stream) = streams[slot].take() {
                        if stream.close_send().await.is_ok() {
                            let _ = stream.recv().await;
                        }
                        let _ = stream.finish().await;
                    }
                }
                3 => {
                    if let Some(stream) = streams[slot].take() {
                        stream.cancel();
                        assert!(stream.finish().await.is_err());
                    }
                }
                4 => {
                    streams[slot] = None;
                }
                5 => pool.close(),
                6 => tokio::time::sleep(Duration::from_millis(3)).await,
                7 => {
                    let message = Bytes::from_static(b"reuse");
                    assert_eq!(
                        client
                            .unary(
                                Bytes::from_static(b"/echo"),
                                CallOptions::default(),
                                message.clone()
                            )
                            .await
                            .unwrap(),
                        message
                    );
                }
                8 => {
                    let probes = probes.lock().unwrap();
                    if !probes.is_empty() {
                        probes[usize::from(event) % probes.len()].abort();
                    }
                }
                9 => {
                    if let Some(stream) = &streams[slot] {
                        // A dropped completion wait must leave automatic return running.
                        let _ =
                            tokio::time::timeout(Duration::from_millis(1), stream.finish()).await;
                    }
                }
                _ => unreachable!(),
            }
        }
        drop(streams);
        drop(probes.into_inner().unwrap());
        pool.close();
        drop(pool);
        for server in servers.into_inner().unwrap() {
            let _ = server.await.unwrap();
        }
        // Let deferred returns and aborted client drivers finish unwinding.
        while drivers.0.load(Ordering::SeqCst) != 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("pool lifecycle or teardown exceeded virtual-time budget");
}
