//! Differential and generated-code conformance fixtures.
#![deny(warnings)]
/// The compile matrix, including nested/imported/extern types and keyword names.
pub mod generated {
    include!(concat!(env!("OUT_DIR"), "/bindings.rs"));
}

/// Shared handlers for Rust and Go interoperability tests.
pub mod fixture;

/// Opt-in HTTP generation, including keyword/imported/extern compile fixtures.
pub mod http_generated {
    include!(concat!(env!("OUT_DIR"), "/http/bindings.rs"));
}
