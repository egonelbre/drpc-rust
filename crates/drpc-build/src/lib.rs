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
use prost_build::Service;
use std::collections::{HashMap, HashSet};
use std::path::Path;
mod generate;
pub use generate::{generate_service, generate_service_with_http};

/// A Prost service generator. Message generation remains owned by Prost.
#[derive(Default)]
pub struct ServiceGenerator {
    pending: HashMap<String, Vec<Service>>,
    http: bool,
}
impl prost_build::ServiceGenerator for ServiceGenerator {
    fn generate(&mut self, service: Service, buffer: &mut String) {
        // Config::generate lets callers group files independently of proto
        // packages. Prost passes us the shared output buffer but not its
        // Module. Mark that buffer until all its message names are known.
        if let Some(services) = buffer
            .lines()
            .next()
            .and_then(|line| self.pending.get_mut(line))
        {
            services.push(service);
            return;
        }
        let marker = format!("// drpc module {}", self.pending.len());
        buffer.insert_str(0, &format!("{marker}\n"));
        self.pending.insert(marker, vec![service]);
    }
    fn finalize_package(&mut self, _package: &str, buffer: &mut String) {
        if let Some(marker) = buffer.lines().next()
            && let Some(services) = self.pending.remove(marker)
        {
            buffer.drain(..marker.len() + 1);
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
    fn custom_prost_modules_own_their_services() {
        use prost_build::ServiceGenerator as _;
        let service = |name: &str, package: &str| prost_build::Service {
            name: name.into(),
            proto_name: name.into(),
            package: package.into(),
            comments: Default::default(),
            options: Default::default(),
            methods: Vec::new(),
        };
        let mut generator = super::ServiceGenerator::default();
        let mut first = String::new();
        let mut second = String::new();
        // Config::generate can merge unrelated packages and split packages
        // with the same normalized name. Finalization order is unspecified.
        generator.generate(service("Alpha", "mergedNames"), &mut first);
        generator.generate(service("Beta", "merged_names"), &mut second);
        generator.generate(service("Gamma", "other"), &mut first);
        generator.finalize_package("merged_names", &mut second);
        generator.finalize_package("other", &mut first);
        assert!(first.contains("AlphaClient"));
        assert!(first.contains("GammaClient"));
        assert!(!first.contains("BetaClient"));
        assert!(second.contains("BetaClient"));
        assert!(!second.contains("AlphaClient"));
    }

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
