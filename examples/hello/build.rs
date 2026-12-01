//! Generate the greeting service bindings.

fn main() -> std::io::Result<()> {
    println!("cargo:rerun-if-changed=hello.proto");
    drpc_build::configure()
        .protoc_executable(protoc_bin_vendored::protoc_bin_path().expect("vendored protoc"))
        .compile_protos(&["hello.proto"], &["."])
}
