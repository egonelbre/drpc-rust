//! Generate typed DRPC clients and servers through Prost's descriptor pipeline.
//! Generated applications depend on `drpc`, `prost`, and `bytes`.
use std::path::Path;
mod generate;
pub use generate::generate_service;

/// A Prost service generator. Message generation remains owned by Prost.
#[derive(Default)]
pub struct ServiceGenerator;
impl prost_build::ServiceGenerator for ServiceGenerator {
    fn generate(&mut self, service: prost_build::Service, buffer: &mut String) {
        match generate_service(&service) {
            Ok(source) => buffer.push_str(&source),
            Err(error) => {
                let message = error.to_string();
                buffer.push_str(&quote::quote!(compile_error!(#message);).to_string());
            }
        }
    }
}
/// Return a normal Prost Config with DRPC service generation installed.
/// Extern paths, type attributes, protoc location, and other Prost options remain available.
pub fn configure() -> prost_build::Config {
    let mut config = prost_build::Config::new();
    config.service_generator(Box::new(ServiceGenerator));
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
