//! Generate typed DRPC clients and servers through Prost's descriptor pipeline.
//! Generated applications depend on `drpc`, `prost`, and `bytes`.
//!
//! Memory use is allocation-conscious build-time work: descriptors, tokens and
//! generated source use heap storage proportional to the supplied schemas.
//!
//! Install the generator in a Cargo build script. Message definitions remain
//! owned by Prost; its extern paths and other configuration stay available.
//!
//! ```no_run
//! # fn main() -> std::io::Result<()> {
//! drpc_build::configure()
//!     .include_file("bindings.rs")
//!     .compile_protos(&["proto/service.proto"], &["proto"])?;
//! # Ok(())
//! # }
//! ```
//!
//! Include the generated `bindings.rs` from `OUT_DIR` in the application. It
//! contains package modules with typed clients, service traits and `register`.
//! Use [`configure_http`] to additionally emit `register_http` for unary and
//! server-streaming HTTP; that generated code also requires `drpc-http` and a
//! message-specific JSON codec. The default generator adds no HTTP dependency.
#![forbid(unsafe_code)]
#![deny(missing_docs)]
use std::path::Path;
mod generate;
pub use generate::{generate_service, generate_service_with_http};

/// A Prost service generator. Message generation remains owned by Prost.
#[derive(Default)]
pub struct ServiceGenerator {
    pending: Vec<prost_build::Service>,
    http: bool,
}
impl prost_build::ServiceGenerator for ServiceGenerator {
    fn generate(&mut self, service: prost_build::Service, _buffer: &mut String) {
        self.pending.push(service);
    }
    fn finalize_package(&mut self, package: &str, buffer: &mut String) {
        finalize_package(&mut self.pending, package, buffer, self.http);
    }
}
// Services are generated once the whole package is known, so their module
// names can avoid each other and the modules Prost emits for nested messages
// in any file of the package.
fn finalize_package(
    pending: &mut Vec<prost_build::Service>,
    package: &str,
    buffer: &mut String,
    http: bool,
) {
    let mut modules: std::collections::HashSet<String> = buffer
        .lines()
        .filter_map(|line| line.strip_prefix("pub mod "))
        .filter_map(|rest| rest.split([' ', '{']).next())
        .map(str::to_string)
        .collect();
    let (services, rest) = std::mem::take(pending)
        .into_iter()
        .partition(|service| service.package == package);
    *pending = rest;
    for service in services {
        match generate::generate(&service, http, &mut modules) {
            Ok(source) => buffer.push_str(&source),
            Err(error) => {
                let message = error.to_string();
                buffer.push_str(&quote::quote!(compile_error!(#message);).to_string());
            }
        }
    }
}
/// Configure Prost with opt-in unary/server-streaming HTTP registration. Supply
/// a message-specific JSON codec when calling the generated `register_http`.
pub fn configure_http() -> prost_build::Config {
    let mut config = prost_build::Config::new();
    config.service_generator(Box::new(ServiceGenerator {
        http: true,
        ..ServiceGenerator::default()
    }));
    config
}
/// Return a normal Prost Config with DRPC service generation installed.
/// Extern paths, type attributes, protoc location, and other Prost options remain available.
pub fn configure() -> prost_build::Config {
    let mut config = prost_build::Config::new();
    config.service_generator(Box::<ServiceGenerator>::default());
    config
}
/// Compile proto files with Prost messages and DRPC service bindings.
pub fn compile_protos(
    protos: &[impl AsRef<Path>],
    includes: &[impl AsRef<Path>],
) -> std::io::Result<()> {
    configure().compile_protos(protos, includes)
}

#[cfg(test)]
mod tests {
    #[test]
    fn pure_generation_is_deterministic_and_retains_wire_names() {
        let service = prost_build::Service {
            name: "Example".into(),
            proto_name: "EXAMPLE".into(),
            package: "sample".into(),
            comments: Default::default(),
            options: Default::default(),
            methods: vec![prost_build::Method {
                name: "new".into(),
                proto_name: "New".into(),
                comments: Default::default(),
                input_type: "Input".into(),
                output_type: "Output".into(),
                input_proto_type: ".sample.Input".into(),
                output_proto_type: ".sample.Output".into(),
                options: Default::default(),
                client_streaming: false,
                server_streaming: false,
            }],
        };
        let first = super::generate_service(&service).unwrap();
        let second = super::generate_service(&service).unwrap();
        assert_eq!(first, second);
        assert!(first.contains("/sample.EXAMPLE/New"));
        assert!(first.contains("pub async fn new_rpc"));
    }
}
