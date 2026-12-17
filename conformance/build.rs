//! Generate Rust bindings for the conformance proto fixtures.

fn main() -> std::io::Result<()> {
    println!("cargo:rerun-if-changed=proto");
    let protoc = protoc_bin_vendored::protoc_bin_path().expect("vendored protoc unavailable");
    println!("cargo:rustc-env=DRPC_PROTOC={}", protoc.display());
    let protos = [
        "proto/echo.proto",
        "proto/keywords.proto",
        "proto/collisions.proto",
        "proto/child.proto",
        "proto/alpha.proto",
        "proto/beta.proto",
    ];
    let includes = [
        std::path::PathBuf::from("proto"),
        protoc_bin_vendored::include_path().expect("vendored includes unavailable"),
    ];
    drpc_build::configure()
        .protoc_executable(protoc.clone())
        .extern_path(".collisions.ExternalPayload", "self::Payload")
        .extern_path(
            ".collisions.BoxedPayload",
            "::std::boxed::Box<self::Payload>",
        )
        .extern_path(".external.Timestamp", "::prost_types::Timestamp")
        .include_file("bindings.rs")
        .compile_protos(&protos, &includes)?;
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").expect("OUT_DIR unavailable"))
        .join("http");
    std::fs::create_dir_all(&out)?;
    let descriptors = out.join("descriptor.bin");
    drpc_build::configure_http()
        .protoc_executable(protoc)
        .extern_path(".collisions.ExternalPayload", "self::Payload")
        .extern_path(
            ".collisions.BoxedPayload",
            "::std::boxed::Box<self::Payload>",
        )
        .out_dir(&out)
        .file_descriptor_set_path(&descriptors)
        .extern_path(".external.Timestamp", "::prost_types::Timestamp")
        .include_file("bindings.rs")
        .compile_protos(&protos, &includes)?;
    pbjson_build::Builder::new()
        .out_dir(&out)
        .register_descriptors(&std::fs::read(descriptors)?)?
        .build(&[".matrix"])?;
    // include_file owns the module structure; add Serde inside the matrix module.
    use std::io::Write;
    writeln!(
        std::fs::OpenOptions::new()
            .append(true)
            .open(out.join("matrix.rs"))?,
        "#[allow(clippy::useless_borrows_in_formatting)] mod protobuf_json {{ use super::*; include!(concat!(env!(\"OUT_DIR\"), \"/http/matrix.serde.rs\")); }}"
    )?;
    Ok(())
}
