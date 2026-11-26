//! Run with `cargo run -p drpc-conformance --example tls`.
//! The generated localhost certificate is trusted only by this example client.
use bytes::Bytes;
use drpc::{CallOptions, Client, ConnectionOptions, ServerOptions, serve_connection};
use drpc_conformance::fixture::raw_router;
use std::{error::Error, sync::Arc, time::Duration};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::{
    TlsAcceptor, TlsConnector,
    rustls::{
        ClientConfig, RootCertStore, ServerConfig,
        pki_types::{PrivatePkcs8KeyDer, ServerName},
    },
};

type Failure = Box<dyn Error + Send + Sync>;

async fn echo(server_name: &'static str) -> Result<Bytes, Failure> {
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
    let certificate = cert.der().clone();
    let key = PrivatePkcs8KeyDer::from(signing_key.serialize_der());
    let server_config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![certificate.clone()], key.into())?;
    let mut roots = RootCertStore::empty();
    roots.add(certificate)?;
    let client_config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let acceptor = TlsAcceptor::from(Arc::new(server_config));
    let connector = TlsConnector::from(Arc::new(client_config));

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let (client_io, accepted) = tokio::join!(TcpStream::connect(address), listener.accept());
    let (server_io, _) = accepted?;
    let (client_tls, server_tls) = tokio::join!(
        connector.connect(ServerName::try_from(server_name)?, client_io?),
        acceptor.accept(server_io),
    );
    let client = Client::attach(client_tls?, ConnectionOptions::default())?;
    let server = tokio::spawn(serve_connection(
        server_tls?,
        raw_router(),
        ServerOptions::default(),
    ));
    let result = client
        .unary(
            "/echo",
            CallOptions::default(),
            Bytes::from_static(b"hello over TLS"),
        )
        .await;
    let shutdown = client.shutdown().await;
    let served = server.await?;
    shutdown?;
    served?;
    Ok(result?)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Failure> {
    let response = tokio::time::timeout(Duration::from_secs(10), echo("localhost")).await??;
    println!("{}", std::str::from_utf8(&response)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn verified_tls_carries_drpc() {
        let response = tokio::time::timeout(Duration::from_secs(5), echo("localhost"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response, "hello over TLS");
    }

    #[tokio::test]
    async fn wrong_server_name_is_rejected() {
        let error = tokio::time::timeout(Duration::from_secs(5), echo("wrong.example"))
            .await
            .unwrap()
            .unwrap_err();
        let io = error.downcast_ref::<std::io::Error>().unwrap();
        assert_eq!(io.kind(), std::io::ErrorKind::InvalidData);
        assert!(
            matches!(
                io.get_ref()
                    .and_then(|e| e.downcast_ref::<tokio_rustls::rustls::Error>()),
                Some(tokio_rustls::rustls::Error::InvalidCertificate(
                    tokio_rustls::rustls::CertificateError::NotValidForName
                        | tokio_rustls::rustls::CertificateError::NotValidForNameContext { .. }
                ))
            ),
            "unexpected TLS error: {io:?}"
        );
    }
}
