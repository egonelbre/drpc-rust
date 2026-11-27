// Failing accept needs an exhausted descriptor table. The test reruns itself
// under `ulimit -n` so only that child process runs out of descriptors.
#![cfg(unix)]

use drpc_migrate::{DRPC_HEADER, Options, Router};
use std::{fs::File, io, process::Command, time::Duration};
use tokio::net::{TcpListener, TcpStream};

const CHILD: &str = "DRPC_MIGRATE_ACCEPT_ERROR_CHILD";

#[test]
fn listener_accept_error_reaches_every_route() {
    if std::env::var_os(CHILD).is_some() {
        return child();
    }
    let status = Command::new("sh")
        .arg("-c")
        .arg(r#"ulimit -n 64 && exec "$0" --exact listener_accept_error_reaches_every_route"#)
        .arg(std::env::current_exe().unwrap())
        .env(CHILD, "1")
        .status()
        .unwrap();
    assert!(status.success());
}

#[tokio::main(flavor = "current_thread")]
async fn child() {
    tokio::time::timeout(Duration::from_secs(3), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (router, default) = Router::<TcpStream, 8>::new(Options::default()).unwrap();
        let route = router.register(*DRPC_HEADER).unwrap();
        let blocked = tokio::spawn({
            let route = route.clone();
            async move { route.accept().await }
        });
        let _peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        // With no descriptor left, accepting the queued connection fails.
        let mut files = Vec::new();
        while let Ok(file) = File::open("/dev/null") {
            files.push(file);
        }
        let error = router.run(listener).await.unwrap_err();
        drop(files);
        assert_ne!(error.kind(), io::ErrorKind::BrokenPipe);
        for result in [
            blocked.await.unwrap(),
            route.accept().await,
            default.accept().await,
        ] {
            let routed = result.unwrap_err();
            assert_eq!(routed.kind(), error.kind());
            assert_eq!(routed.to_string(), error.to_string());
        }
    })
    .await
    .expect("accept error propagation stalled");
}
