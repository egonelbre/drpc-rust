use crate::generated::matrix::{Payload, echo_drpc::*};
use drpc::{Ctx, Status};

/// Append one echo request while keeping the encoded reply within 4 MiB.
/// At that boundary Payload.body needs a tag byte and four length bytes.
pub fn append_upload(body: &mut Vec<u8>, chunk: &[u8]) -> Result<(), Status> {
    if body.len().saturating_add(chunk.len()) > (4 << 20) - 5 {
        return Err(Status::new(0, "upload response too large"));
    }
    body.extend_from_slice(chunk);
    Ok(())
}

/// Echo fixture covering all four generated RPC shapes.
/// Server streaming defaults to three replies; test metadata `response-count`
/// can select zero, one or seventeen replies without changing the proto schema.
/// `pause-after-first=true` holds the handler until cancellation after one reply.
/// `return-after-first=true` makes client streaming respond before request EOF.
pub struct EchoService;
impl Echo for EchoService {
    async fn unary(&self, _ctx: Ctx, input: Payload) -> Result<Payload, Status> {
        Ok(input)
    }
    async fn server_stream(
        &self,
        ctx: Ctx,
        input: Payload,
        mut output: ServerStreamServerSend,
    ) -> Result<(), Status> {
        let count = match ctx
            .metadata
            .get(b"response-count".as_slice())
            .map(|value| value.as_ref())
        {
            Some(b"0") => 0,
            Some(b"1") => 1,
            Some(b"17") => 17,
            _ => 3,
        };
        for index in 0..count {
            output.send(&input).await?;
            if index == 0
                && ctx
                    .metadata
                    .get(b"pause-after-first".as_slice())
                    .is_some_and(|value| value.as_ref() == b"true")
            {
                ctx.cancellation.cancelled().await;
                return Ok(());
            }
        }
        Ok(())
    }
    async fn client_stream(
        &self,
        ctx: Ctx,
        mut input: ClientStreamServerRecv,
    ) -> Result<Payload, Status> {
        let mut body = Vec::new();
        while let Some(message) = input.recv().await? {
            append_upload(&mut body, &message.body)?;
            if ctx
                .metadata
                .get(b"return-after-first".as_slice())
                .is_some_and(|value| value.as_ref() == b"true")
            {
                return Ok(Payload { body });
            }
        }
        Ok(Payload { body })
    }
    async fn bidi(&self, _ctx: Ctx, mut stream: BidiServerStream) -> Result<(), Status> {
        while let Some(message) = stream.recv().await? {
            stream.send(&message).await?;
        }
        Ok(())
    }
}

/// Byte echo router used by transport benchmarks and stress tests.
pub fn raw_router() -> std::sync::Arc<drpc::Mux> {
    let mut mux = drpc::Mux::new();
    mux.register("/echo", |_, mut stream| async move {
        while let Some(bytes) = stream
            .recv()
            .await
            .map_err(|e| Status::new(0, e.to_string()))?
        {
            stream
                .send(bytes)
                .await
                .map_err(|e| Status::new(0, e.to_string()))?;
        }
        Ok(())
    })
    .unwrap();
    std::sync::Arc::new(mux)
}

/// Finish an echo exchange before testing orderly shutdown. A unary call can
/// return after the reply while the server is still writing CloseSend.
pub async fn drain_echo(client: &drpc::Client, payload: &bytes::Bytes) {
    let mut stream = client
        .open("/echo", drpc::CallOptions::default())
        .await
        .unwrap();
    stream.send(payload.clone()).await.unwrap();
    stream.close_send().await.unwrap();
    assert_eq!(stream.recv().await.unwrap().as_ref(), Some(payload));
    assert_eq!(stream.recv().await.unwrap(), None);
    stream.finish().await.unwrap();
}
