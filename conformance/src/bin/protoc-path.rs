//! Print the vendored protoc path for conformance tools.

fn main() {
    println!("{}", env!("DRPC_PROTOC"));
}
