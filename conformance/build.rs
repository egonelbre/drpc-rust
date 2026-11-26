fn main() -> std::io::Result<()> {
    println!("cargo:rerun-if-changed=proto");
    let protoc = protoc_bin_vendored::protoc_bin_path().expect("vendored protoc unavailable");
    println!("cargo:rustc-env=DRPC_PROTOC={}", protoc.display());
    drpc_build::configure()
        .protoc_executable(protoc)
        .extern_path(".external.Timestamp", "::prost_types::Timestamp")
        .include_file("bindings.rs")
        .compile_protos(
            &["proto/echo.proto", "proto/keywords.proto"],
            &[
                std::path::PathBuf::from("proto"),
                protoc_bin_vendored::include_path().expect("vendored includes unavailable"),
            ],
        )
}
