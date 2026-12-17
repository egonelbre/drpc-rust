//! Generate typed DRPC clients and servers through Prost's descriptor pipeline.
//! Generated applications depend on `drpc`, `prost`, and `bytes`.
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
use prost_build::{Module, Service};
use std::collections::{HashMap, HashSet};
use std::path::Path;
mod generate;
pub use generate::{generate_service, generate_service_with_http};

/// A Prost service generator. Message generation remains owned by Prost.
#[derive(Default)]
pub struct ServiceGenerator {
    pending: HashMap<Module, Vec<Service>>,
    http: bool,
}
impl prost_build::ServiceGenerator for ServiceGenerator {
    fn generate(&mut self, service: Service, _buffer: &mut String) {
        // Prost finalizes once per Rust module, even when several proto
        // packages map to it. Keep the original package on each service.
        let module = Module::from_protobuf_package_name(&service.package);
        self.pending.entry(module).or_default().push(service);
    }
    fn finalize_package(&mut self, package: &str, buffer: &mut String) {
        let module = Module::from_protobuf_package_name(package);
        if let Some(services) = self.pending.remove(&module) {
            write_services(&services, buffer, self.http);
        }
    }
}
// The package buffer includes nested messages but not child packages.
// Prost declares those separately in its include file, after this hook runs.
fn write_services(services: &[Service], buffer: &mut String, http: bool) {
    let mut items: HashSet<String> = buffer
        .lines()
        .filter_map(|line| {
            line.strip_prefix("pub mod ")
                .or_else(|| line.strip_prefix("pub struct "))
        })
        .filter_map(|rest| rest.split([' ', '{']).next())
        .map(str::to_string)
        .collect();
    for service in services {
        match generate::generate_package_service(service, http, &mut items) {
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
