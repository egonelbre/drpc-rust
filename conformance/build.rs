//! Generate Rust bindings for the conformance proto fixtures.

use std::io::Write;

fn main() -> std::io::Result<()> {
    println!("cargo:rerun-if-changed=proto");
    let protoc = protoc_bin_vendored::protoc_bin_path().expect("vendored protoc unavailable");
    println!("cargo:rustc-env=DRPC_PROTOC={}", protoc.display());
    let protos = [
        "proto/echo.proto",
        "proto/keywords.proto",
        "proto/collisions.proto",
        "proto/child.proto",
        "proto/resolution.proto",
        "proto/alpha.proto",
        "proto/beta.proto",
    ];
    let includes = [
        std::path::PathBuf::from("proto"),
        protoc_bin_vendored::include_path().expect("vendored includes unavailable"),
    ];
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").expect("OUT_DIR unavailable"));
    let http = out.join("http");
    std::fs::create_dir_all(&http)?;
    let descriptors = http.join("descriptor.bin");
    for (mut config, dir) in [
        (drpc_build::configure(), &out),
        (drpc_build::configure_http(), &http),
    ] {
        if dir == &http {
            config.file_descriptor_set_path(&descriptors);
        }
        config
            .protoc_executable(&protoc)
            .extern_path(".collisions.ExternalPayload", "self::Payload")
            .extern_path(
                ".collisions.BoxedPayload",
                "::std::boxed::Box<self::Payload>",
            )
            .extern_path(".collisions.Text", "::std::boxed::Box<String>")
            .extern_path(".collisions.Buffer", "::std::boxed::Box<Vec<u8>>")
            .extern_path(".collisions.Shared", "::std::boxed::Box<bytes::Bytes>")
            .extern_path(
                ".collisions.Associated",
                "::std::boxed::Box<<self::Payload as self::Owned>::Owned>",
            )
            .extern_path(".collisions.SizedPayload", "self::Wrapper<{self::LEN}>")
            .extern_path(".collisions.Alias", "self::BoxedMsg")
            .extern_path(".resolution.Text", "String")
            .extern_path(".resolution.Data", "bytes::Bytes")
            .extern_path(".resolution.Alias", "u8")
            .extern_path(".external.Timestamp", "::prost_types::Timestamp")
            .out_dir(dir)
            .include_file("bindings.rs")
            .compile_protos(&protos, &includes)?;
        writeln!(
            std::fs::OpenOptions::new()
                .append(true)
                .open(dir.join("resolution.rs"))?,
            "#[allow(non_camel_case_types)] pub type u8 = String;"
        )?;
        writeln!(
            std::fs::OpenOptions::new()
                .append(true)
                .open(dir.join("collisions.rs"))?,
            "use std::borrow::ToOwned as Owned;
             const LEN: usize = 1;
             type Wrapper<const N: usize> = Payload;
             type BoxedMsg = ::std::boxed::Box<Payload>;"
        )?;
    }
    pbjson_build::Builder::new()
        .out_dir(&http)
        .register_descriptors(&std::fs::read(descriptors)?)?
        .build(&[".matrix"])?;
    // include_file owns the module structure; add Serde inside the matrix module.
    writeln!(
        std::fs::OpenOptions::new()
            .append(true)
            .open(http.join("matrix.rs"))?,
        "#[allow(clippy::useless_borrows_in_formatting)] mod protobuf_json {{ use super::*; include!(concat!(env!(\"OUT_DIR\"), \"/http/matrix.serde.rs\")); }}"
    )?;
    Ok(())
}
