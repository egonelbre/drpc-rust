use bytes::Bytes;
use drpc::{CallOptions, Client, ConnectionOptions, Error};
use std::{path::PathBuf, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    net::TcpStream,
    process::Command,
};

fn oracle() -> Option<PathBuf> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(if cfg!(windows) {
        "../target/conformance/go-oracle.exe"
    } else {
        "../target/conformance/go-oracle"
    });
    if !path.exists() {
        assert_ne!(
            std::env::var("DRPC_INTEROP").as_deref(),
            Ok("required"),
            "run scripts/prepare-go.sh"
        );
        eprintln!("Skipping live RPC oracle: run scripts/prepare-go.sh");
        return None;
    }
    Some(path)
}
#[tokio::test]
async fn rust_client_calls_go_server_and_reuses_after_soft_cancel() {
    let Some(binary) = oracle() else { return };
    let mut child = Command::new(binary)
        .arg("serve")
        .kill_on_drop(true)
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
    let line = tokio::time::timeout(Duration::from_secs(10), output.next_line())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let ready: serde_json::Value = serde_json::from_str(&line).unwrap();
    tokio::time::timeout(Duration::from_secs(15),async{
        let io=TcpStream::connect(ready["address"].as_str().unwrap()).await.unwrap();
        let client=Client::attach(io,ConnectionOptions{soft_cancel:true,soft_cancel_grace:Duration::from_millis(50),..Default::default()}).unwrap();
        for size in [0,5,128*1024,4*1024*1024] {
            let input=Bytes::from(vec![42;size]);
            assert_eq!(client.unary("/echo",CallOptions::default(),input.clone()).await.unwrap(),input);
        }
        let mut stream=client.open("/echo",CallOptions::default()).await.unwrap();
        for n in 0..10 {let input=Bytes::from(vec![n;100]);stream.send(input.clone()).await.unwrap();assert_eq!(stream.recv().await.unwrap().unwrap(),input);}
        stream.close_send().await.unwrap();assert!(stream.recv().await.unwrap().is_none());stream.finish().await.unwrap();
        let stream=client.open("/wait",CallOptions::default()).await.unwrap();stream.cancel();assert!(matches!(stream.finish().await,Err(Error::Cancelled)));
        assert_eq!(client.unary("/echo",CallOptions::default(),Bytes::from_static(b"reused")).await.unwrap(),"reused");
        assert!(matches!(client.unary("/error",CallOptions::default(),Bytes::new()).await,Err(Error::Remote(s)) if s.code==12));
        client.shutdown().await.unwrap();
    }).await.expect("Go/Rust RPC conformance timed out");
    child.kill().await.unwrap();
}
