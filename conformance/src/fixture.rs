use crate::generated::matrix::{Payload, echo_drpc::*};
use drpc::{Ctx, Status};
/// Echo fixture covering all four generated RPC shapes.
pub struct EchoService;
impl Echo for EchoService {
    async fn unary(&self, _ctx: Ctx, input: Payload) -> Result<Payload, Status> {
        Ok(input)
    }
    async fn server_stream(
        &self,
        _ctx: Ctx,
        input: Payload,
        mut output: ServerStreamServerSend,
    ) -> Result<(), Status> {
        for _ in 0..3 {
            output.send(&input).await?;
        }
        Ok(())
    }
    async fn client_stream(
        &self,
        _ctx: Ctx,
        mut input: ClientStreamServerRecv,
    ) -> Result<Payload, Status> {
        let mut body = Vec::new();
        while let Some(message) = input.recv().await? {
            body.extend_from_slice(&message.body);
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
