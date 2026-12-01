//! Failing accept needs an exhausted descriptor table. The test reruns itself
//! under `ulimit -n` so only that child process runs out of descriptors.
#![cfg(unix)]

use drpc_migrate::{DRPC_HEADER, Options, Router};
use std::{fs::File, process::Command, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

const CHILD: &str = "DRPC_MIGRATE_ACCEPT_ERROR_CHILD";

#[test]
fn listener_recovers_after_descriptor_exhaustion() {
    if std::env::var_os(CHILD).is_some() {
        return child();
    }
    let status = Command::new("sh")
        .arg("-c")
        .arg(r#"ulimit -n 64 && exec "$0" --exact listener_recovers_after_descriptor_exhaustion"#)
        .arg(std::env::current_exe().unwrap())
        .env(CHILD, "1")
        .status()
        .unwrap();
    assert!(status.success());
}

#[tokio::main(flavor = "current_thread")]
async fn child() {
    tokio::time::timeout(Duration::from_secs(3), async {
        for recover in [true, false] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (router, default) = Router::<TcpStream, 8>::new(Options::default()).unwrap();
            let route = router.register(*DRPC_HEADER).unwrap();
            let blocked = tokio::spawn({
                let route = route.clone();
                async move { route.accept().await }
            });
            let mut peer = TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            peer.write_all(DRPC_HEADER).await.unwrap();
            peer.write_all(b"recovered").await.unwrap();
            // With no descriptor left, accepting the queued connection fails.
            let mut files = Vec::new();
            while let Ok(file) = File::open("/dev/null") {
                files.push(file);
            }
            let mut run = Box::pin(router.run(listener));
            // The router must remain live and yield to timers while accept fails.
            tokio::select! {
                result = &mut run => panic!("exhaustion stopped the router: {result:?}"),
                _ = tokio::time::sleep(Duration::from_millis(50)) => {}
            }
            assert!(!blocked.is_finished());
            if !recover {
                router.close();
                run.await.unwrap();
                assert!(blocked.await.unwrap().is_err());
                drop(files);
                continue;
            }
            drop(files);
            // Some kernels discard the queued connection when accept fails.
            // A new connection must still reach the route after recovery.
            let mut retry = TcpStream::connect(address).await.unwrap();
            retry.write_all(DRPC_HEADER).await.unwrap();
            retry.write_all(b"recovered").await.unwrap();
            let recovered = async {
                let mut accepted = blocked.await.unwrap().unwrap();
                let mut data = [0; 9];
                accepted.read_exact(&mut data).await.unwrap();
                assert_eq!(&data, b"recovered");
                router.close();
            };
            let (result, ()) = tokio::join!(run, recovered);
            result.unwrap();
            assert!(route.accept().await.is_err());
            assert!(default.accept().await.is_err());
        }
    })
    .await
    .expect("accept did not recover after descriptors were released");
}
