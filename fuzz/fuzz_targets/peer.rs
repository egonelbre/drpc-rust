use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub fn exercise(data: &[u8]) {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    let runtime = RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
    });
    runtime.block_on(async {
        let (peer, io) = tokio::io::duplex(128);
        let shutdown = drpc::Cancellation::new();
        let mut mux = drpc::Mux::new();
        mux.register("/echo", |_, mut stream| async move {
            while let Some(bytes) = stream
                .recv()
                .await
                .map_err(|e| drpc::Status::new(0, e.to_string()))?
            {
                stream
                    .send(bytes)
                    .await
                    .map_err(|e| drpc::Status::new(0, e.to_string()))?;
            }
            Ok(())
        })
        .unwrap();
        let options = {
            let mut options = drpc::ServerOptions::default();
            options.shutdown = shutdown.clone();
            options.connection = {
                let mut options = drpc::ConnectionOptions::default();
                options.max_frame_size = 128;
                options.max_message_size = 256;
                options.max_buffered_bytes = 159;
                options.split_size = 64;
                options.shutdown_grace = Duration::from_millis(1);
                options
            };
            options
        };
        let mut server = tokio::spawn(drpc::serve_connection(io, Arc::new(mux), options));
        let (read, mut write) = tokio::io::split(peer);
        let exchange = async {
            let sending = async {
                let _ = write.write_all(data).await;
                let _ = write.shutdown().await;
            };
            let receiving = async {
                let mut response = Vec::new();
                let _ = read.take(16384).read_to_end(&mut response).await;
            };
            tokio::join!(sending, receiving);
        };
        let _ = tokio::time::timeout(Duration::from_millis(5), exchange).await;
        shutdown.cancel();
        match tokio::time::timeout(Duration::from_millis(5), &mut server).await {
            Ok(result) => {
                assert!(!result.as_ref().is_err_and(|e| e.is_panic()));
            }
            Err(_) => {
                server.abort();
                let _ = server.await;
                panic!("connection failed bounded shutdown");
            }
        }
    });
}
