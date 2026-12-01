//! Run a generated greeting service and client over TCP.

use drpc::{Client, ConnectionOptions, Ctx, Mux, ServerOptions, Status, serve_connection};
use std::{error::Error, sync::Arc, time::Duration};
use tokio::net::{TcpListener, TcpStream};

mod hello {
    include!(concat!(env!("OUT_DIR"), "/hello.rs"));
}
use hello::{Greeting, greeter_drpc};

struct Greeter;
impl greeter_drpc::Greeter for Greeter {
    async fn greet(&self, _ctx: Ctx, request: Greeting) -> Result<Greeting, Status> {
        Ok(Greeting {
            text: format!("Hello, {}!", request.text),
        })
    }
}

async fn round_trip() -> Result<String, Box<dyn Error + Send + Sync>> {
    let mut mux = Mux::new();
    greeter_drpc::register(&mut mux, Arc::new(Greeter))?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;

    let server = async move {
        let (io, _) = listener.accept().await?;
        serve_connection(io, Arc::new(mux), ServerOptions::default()).await?;
        Ok::<_, Box<dyn Error + Send + Sync>>(())
    };
    let client = async move {
        let io = TcpStream::connect(address).await?;
        let connection = Client::attach(io, ConnectionOptions::default())?;
        let client = greeter_drpc::GreeterClient::new(connection.clone()).with_options({
            let mut options = drpc::CallOptions::default();
            options.deadline = Some(tokio::time::Instant::now() + Duration::from_secs(5));
            options
        });
        let response = client
            .greet(&Greeting {
                text: "Rust".into(),
            })
            .await;
        let shutdown = connection.shutdown().await;
        let response = response?;
        shutdown?;
        Ok::<_, Box<dyn Error + Send + Sync>>(response.text)
    };
    let (served, response) = tokio::join!(server, client);
    served?;
    response
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let response = tokio::time::timeout(Duration::from_secs(10), round_trip()).await??;
    println!("{response}");
    Ok(())
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn tutorial_builds_and_runs() {
        let response = tokio::time::timeout(std::time::Duration::from_secs(5), super::round_trip())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response, "Hello, Rust!");
    }
}
