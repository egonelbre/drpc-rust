//! Run a byte echo RPC over an in-memory connection.

use bytes::Bytes;
use drpc::{CallOptions, Client, ConnectionOptions, Mux, ServerOptions, Status, serve_connection};
use std::sync::Arc;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut mux = Mux::new();
    mux.register("/example.Echo/Call", |_, mut stream| async move {
        while let Some(message) = stream.recv().await.map_err(status)? {
            stream.send(message).await.map_err(status)?;
        }
        Ok(())
    })?;
    let (client_io, server_io) = tokio::io::duplex(1024);
    let server = tokio::spawn(serve_connection(
        server_io,
        Arc::new(mux),
        ServerOptions::default(),
    ));
    let client = Client::attach(client_io, ConnectionOptions::default())?;
    let reply = client
        .unary(
            "/example.Echo/Call",
            CallOptions::default(),
            Bytes::from_static(b"hello"),
        )
        .await?;
    println!("{}", String::from_utf8_lossy(&reply));
    client.shutdown().await?;
    server.await??;
    Ok(())
}
fn status(error: drpc::Error) -> Status {
    Status::new(0, error.to_string())
}
