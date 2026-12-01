//! Compile-time guarantees for moving RPC handles and futures between tasks.
use bytes::Bytes;
use drpc::{CallOptions, Client, RawStream, RecvHalf, SendHalf};
use drpc_pool::{Lease, PooledRecvHalf, PooledStream};

#[test]
fn public_handles_and_call_futures_are_send() {
    fn assert_send<T: Send>() {}
    fn assert_send_value<T: Send>(_: T) {}

    assert_send::<Client>();
    assert_send::<RawStream>();
    assert_send::<SendHalf>();
    assert_send::<RecvHalf>();
    assert_send::<Lease<u8>>();
    assert_send::<PooledStream>();
    assert_send::<PooledRecvHalf>();

    // Type-check the futures without starting a runtime or opening a connection.
    let _check_futures = |client: &Client, lease: Lease<u8>| {
        assert_send_value(client.open("/rpc", CallOptions::default()));
        assert_send_value(client.unary("/rpc", CallOptions::default(), Bytes::new()));
        assert_send_value(lease.release());
    };
}
