use heck::{ToShoutySnakeCase, ToSnakeCase, ToUpperCamelCase};
use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use std::collections::{HashMap, HashSet};

fn ident(name: &str) -> syn::Result<syn::Ident> {
    if name.starts_with(|c: char| c.is_ascii_digit()) {
        return syn::parse_str(&format!("Rpc{name}"));
    }
    if matches!(name, "self" | "Self" | "super" | "crate") {
        return syn::parse_str(&format!("{name}_"));
    }
    // syn accepts identifiers across editions; Rust 2024 reserves `gen`.
    if name == "gen" {
        return syn::parse_str("r#gen");
    }
    syn::parse_str(name).or_else(|_| syn::parse_str(&format!("r#{name}")))
}

// Keep ordinary message paths readable. For compound extern types let Rust
// resolve the entire type in Prost's package scope. Rewriting nested paths
// cannot distinguish a package item from a prelude name or an external crate.
struct PackageTypes {
    module: syn::Ident,
    parent: syn::Path,
    names: HashMap<String, syn::Ident>,
    aliases: TokenStream,
}
impl PackageTypes {
    fn resolve(&mut self, name: &str) -> syn::Result<syn::Type> {
        let ty = syn::parse_str::<syn::Type>(name)?;
        if matches!(
            name,
            "()" | "bool"
                | "char"
                | "str"
                | "i8"
                | "i16"
                | "i32"
                | "i64"
                | "i128"
                | "isize"
                | "u8"
                | "u16"
                | "u32"
                | "u64"
                | "u128"
                | "usize"
                | "f32"
                | "f64"
        ) {
            return Ok(ty);
        }
        let parent = &self.parent;
        if let syn::Type::Path(path) = &ty
            && path.qself.is_none()
            && path.path.segments.iter().all(|s| s.arguments.is_none())
        {
            if path.path.leading_colon.is_some() || path.path.segments[0].ident == "crate" {
                return Ok(ty);
            }
            let mut resolved = parent.clone();
            let skip = usize::from(path.path.segments[0].ident == "self");
            resolved
                .segments
                .extend(path.path.segments.iter().skip(skip).cloned());
            return Ok(syn::parse_quote!(#resolved));
        }
        let index = self.names.len();
        let alias = self.names.entry(name.to_owned()).or_insert_with(|| {
            let alias = format_ident!("__{}_type_{}", self.module, index);
            self.aliases.extend(quote! {
                #[allow(non_camel_case_types)]
                type #alias = #ty;
            });
            alias
        });
        Ok(syn::parse_quote!(#parent::#alias))
    }
}

/// Pure descriptor-to-source generation, independent of protoc or the filesystem.
/// Services occupy separate modules; method names colliding with client helpers
/// receive deterministic suffixes. RPC wire paths always retain their proto names.
/// The returned source is unformatted; Prost formats package output.
pub fn generate_service(service: &prost_build::Service) -> syn::Result<String> {
    generate(service, false, &mut HashSet::new(), false)
}

/// Generate opt-in HTTP registration alongside the normal DRPC bindings.
/// Unary and server-streaming methods reuse the service trait; client-streaming
/// HTTP paths explicitly return code 12. JSON conversion is supplied by a codec.
/// The returned source is unformatted; Prost formats package output.
pub fn generate_service_with_http(service: &prost_build::Service) -> syn::Result<String> {
    generate(service, true, &mut HashSet::new(), false)
}

pub(crate) fn generate_package_service(
    service: &prost_build::Service,
    http: bool,
    modules: &mut HashSet<String>,
) -> syn::Result<String> {
    generate(service, http, modules, true)
}

// Reserve the same identifiers that the wrapper templates interpolate.
struct StreamNames {
    client_recv: syn::Ident,
    client_send: syn::Ident,
    client_bidi: syn::Ident,
    client_half: syn::Ident,
    server_recv: syn::Ident,
    server_send: syn::Ident,
    server_bidi: syn::Ident,
    http_inner: syn::Ident,
}

impl StreamNames {
    fn new(prefix: &str) -> Self {
        Self {
            client_recv: format_ident!("{prefix}ClientRecv"),
            client_send: format_ident!("{prefix}ClientSend"),
            client_bidi: format_ident!("{prefix}ClientStream"),
            client_half: format_ident!("{prefix}ClientSendHalf"),
            server_recv: format_ident!("{prefix}ServerRecv"),
            server_send: format_ident!("{prefix}ServerSend"),
            server_bidi: format_ident!("{prefix}ServerStream"),
            http_inner: format_ident!("{prefix}ServerSendInner"),
        }
    }

    fn reserved(&self) -> impl Iterator<Item = &syn::Ident> {
        [
            &self.client_recv,
            &self.client_send,
            &self.client_bidi,
            &self.client_half,
            &self.server_recv,
            &self.server_send,
            &self.server_bidi,
            &self.http_inner,
        ]
        .into_iter()
    }
}

/// Generate one service whose module name avoids `modules`, the top-level
/// module names already used in the same package, and record the chosen name.
fn generate(
    service: &prost_build::Service,
    http: bool,
    modules: &mut HashSet<String>,
    wrapped: bool,
) -> syn::Result<String> {
    // Prost normalizes an all-underscore service to an empty name.
    let service_name = if service.name.trim_matches('_').is_empty() {
        "Service"
    } else {
        &service.name
    };
    let mut candidate = service_name.to_snake_case();
    let module_name = loop {
        let mut module_name = format!("{candidate}_drpc");
        if module_name.starts_with(|c: char| c.is_ascii_digit()) {
            module_name.insert_str(0, "rpc_");
        }
        if modules.insert(module_name.clone()) {
            break module_name;
        }
        candidate.push_str("_rpc");
    };
    let module = ident(&module_name)?;
    let trait_name = ident(service_name)?;
    let client = format_ident!("{}Client", trait_name);
    // Preserve the existing escaped Self_Client public name. Only this
    // declaration needs an exception to Rust's type-naming convention.
    let client_style = (client == "Self_Client").then(|| quote!(#[allow(non_camel_case_types)]));
    let full_service = if service.package.is_empty() {
        service.proto_name.clone()
    } else {
        format!("{}.{}", service.package, service.proto_name)
    };
    // On an owned client, the prelude's by-value conversion methods win
    // method lookup before Rust borrows the client for an RPC.
    let mut names =
        HashSet::from(["new", "with_options", "clone", "into", "try_into"].map(str::to_owned));
    let mut prefixes = HashSet::new();
    let mut constant_names = HashSet::new();
    let mut type_names = HashSet::from([trait_name.clone(), client.clone()]);
    let mut client_methods = Vec::new();
    let mut trait_methods = Vec::new();
    let mut registrations = Vec::new();
    let mut http_registrations = Vec::new();
    let mut codec_bounds = Vec::new();
    let mut codec_types = HashSet::new();
    let mut wrappers = Vec::new();
    let mut constants = Vec::new();
    let mut package = PackageTypes {
        module: module.clone(),
        parent: if wrapped {
            syn::parse_quote!(super::super)
        } else {
            syn::parse_quote!(super)
        },
        names: HashMap::new(),
        aliases: TokenStream::new(),
    };
    // Both streaming clients must preserve a peer's rejection or cancellation
    // when the request write also fails. See CallState::request_error in drpc.
    let peer_error = quote!(::drpc::Error::Remote(_) | ::drpc::Error::Cancelled);
    for method in &service.methods {
        let mut candidate = method.name.trim_start_matches("r#").to_string();
        // Prost normalizes an all-underscore method to an empty name.
        if candidate.trim_matches('_').is_empty() {
            candidate = "rpc".to_owned();
        }
        let (name, streams, constant) = loop {
            let name = ident(&candidate)?;
            let mut prefix = name
                .to_string()
                .trim_start_matches("r#")
                .to_upper_camel_case();
            if prefix.is_empty() || prefix.starts_with(|c: char| c.is_ascii_digit()) {
                prefix.insert_str(0, "Rpc");
            }
            let mut streams = StreamNames::new(&prefix);
            // The HTTP-only enum is private. Rename it before considering
            // a suffix for the public RPC in either generation mode.
            if type_names.contains(&streams.http_inner) {
                streams.http_inner = format_ident!("_{}", streams.http_inner);
            }
            let constant = format!("{}_RPC", prefix.to_shouty_snake_case());
            if !names.contains(&name.to_string())
                && !prefixes.contains(&prefix)
                && !constant_names.contains(&constant)
                && streams.reserved().all(|name| !type_names.contains(name))
            {
                names.insert(name.to_string());
                prefixes.insert(prefix);
                type_names.extend(streams.reserved().cloned());
                constant_names.insert(constant.clone());
                break (name, streams, format_ident!("{constant}"));
            }
            // Prost already appends an underscore to self, super and crate.
            if !candidate.ends_with('_') {
                candidate.push('_');
            }
            candidate.push_str("rpc");
        };
        let input = package.resolve(&method.input_type)?;
        let output = package.resolve(&method.output_type)?;
        let path = format!("/{full_service}/{}", method.proto_name);
        constants.push(quote! {
            #[doc = "Canonical RPC wire path."]
            pub const #constant: &str = #path;
        });
        let StreamNames {
            client_recv,
            client_send,
            client_bidi,
            client_half,
            server_recv,
            server_send,
            server_bidi,
            http_inner,
        } = streams;
        let unimplemented = quote!(async {
            Err(::drpc::Status::new(
                ::drpc::UNIMPLEMENTED,
                "method not implemented",
            ))
        });
        let decode_input = quote! {
            let input = stream
                .recv()
                .await
                .map_err(status)?
                .ok_or_else(|| ::drpc::Status::new(0, "missing request"))?;
            let input: #input = decode(input).map_err(status)?;
        };
        let (client_method, trait_method, registration) = match (
            method.client_streaming,
            method.server_streaming,
        ) {
            (false, false) => (
                quote! {
                    #[doc = "Invoke one request/response RPC. Dropping cancels the owned call."]
                    pub async fn #name(
                        &self,
                        input: &#input,
                    ) -> ::core::result::Result<#output, ::drpc::Error> {
                        decode(
                            self.conn
                                .unary(
                                    ::bytes::Bytes::from_static(#constant.as_bytes()),
                                    self.options.clone(),
                                    encode(input),
                                )
                                .await?,
                        )
                    }
                },
                quote! {
                    #[doc = "Handle a unary RPC."]
                    fn #name(
                        &self,
                        _ctx: ::drpc::Ctx,
                        _input: #input,
                    ) -> impl ::core::future::Future<
                        Output = ::core::result::Result<#output, ::drpc::Status>,
                    > + ::core::marker::Send {
                        #unimplemented
                    }
                },
                quote! {
                    #decode_input
                    let output = <T as self::#trait_name>::#name(&*service, ctx, input).await?;
                    stream.send(encode(&output)).await.map_err(status)?;
                    Ok(())
                },
            ),
            (false, true) => {
                wrappers.push(recv_wrapper(&client_recv, &output, Side::Client));
                let server_inner = if http {
                    wrappers.push(http_send_wrapper(&server_send, &http_inner, &output));
                    quote!(inner: #http_inner::Drpc(inner))
                } else {
                    wrappers.push(send_wrapper(&server_send, &output, Side::Server));
                    quote!(inner)
                };
                (
                    quote! {
                        #[doc = "Send one request and stream the replies."]
                        #[doc = "Dropping the future abandons a queued call or cancels an active one,"]
                        #[doc = "even while sending the request. Dropping the receiver cancels the call."]
                        pub async fn #name(
                            &self,
                            input: &#input,
                        ) -> ::core::result::Result<
                            #client_recv<
                                <<C as ::drpc::RpcConnection>::Stream as ::drpc::RpcStream>::RecvHalf,
                            >,
                            ::drpc::Error,
                        > {
                            let mut stream = self
                                .conn
                                .open(
                                    ::bytes::Bytes::from_static(#constant.as_bytes()),
                                    self.options.clone(),
                                )
                                .await?;
                            let sent = match stream.send(encode(input)).await {
                                Ok(()) => stream.close_send().await,
                                Err(error) => Err(error),
                            };
                            // A peer can reject the request mid-write. An adapter
                            // can also fail a send while still open for replies.
                            // Close before waiting, preserving the original error
                            // if our own Close ends the stream.
                            match sent {
                                Err(error @ (
                                    ::drpc::Error::SendClosed
                                        | ::drpc::Error::Closed
                                        | ::drpc::Error::Cancelled
                                        | ::drpc::Error::Deadline
                                        | ::drpc::Error::Shutdown
                                        | ::drpc::Error::Transport(_)
                                        | ::drpc::Error::Protocol(_)
                                )) => {
                                    let _ = stream.close().await;
                                    return Err(match (error, stream.finish().await) {
                                        (error, Err(::drpc::Error::Closed)) => error,
                                        (::drpc::Error::SendClosed, Err(reason)) => reason,
                                        (_, Err(peer @ (#peer_error))) => peer,
                                        (error, _) => error,
                                    });
                                }
                                result => result?,
                            }
                            let (_, inner) = stream.split();
                            Ok(#client_recv { inner })
                        }
                    },
                    quote! {
                        #[doc = "Handle a request with streamed responses."]
                        fn #name(
                            &self,
                            _ctx: ::drpc::Ctx,
                            _input: #input,
                            _output: #server_send,
                        ) -> impl ::core::future::Future<
                            Output = ::core::result::Result<(), ::drpc::Status>,
                        > + ::core::marker::Send {
                            #unimplemented
                        }
                    },
                    quote! {
                        #decode_input
                        let (inner, _) = stream.split();
                        <T as self::#trait_name>::#name(
                            &*service,
                            ctx,
                            input,
                            #server_send { #server_inner },
                        )
                        .await
                    },
                )
            }
            (true, false) => {
                wrappers.push(recv_wrapper(&server_recv, &input, Side::Server));
                wrappers.push(quote! {
                    #[doc = "Typed client-streaming call."]
                    pub struct #client_send<S: ::drpc::RpcStream = ::drpc::RawStream> {
                        inner: S,
                    }
                    impl<S: ::drpc::RpcStream> #client_send<S> {
                        #[doc = "Enqueue a request. Accepted sends survive dropping this future."]
                        pub async fn send(
                            &mut self,
                            input: &#input,
                        ) -> ::core::result::Result<(), ::drpc::Error> {
                            self.inner.send(encode(input)).await
                        }
                        #[doc = "Half-close, receive the first response and close the stream."]
                        #[doc = "Wait for local cleanup without requiring peer EOF. Dropping cancels the call."]
                        #[doc = "A failed final Close does not replace a received response."]
                        pub async fn finish(
                            mut self,
                        ) -> ::core::result::Result<#output, ::drpc::Error> {
                            let response = match self.inner.close_send().await {
                                Ok(()) => self.inner.recv().await,
                                Err(error) => Err(error),
                            };
                            // Even a failed receive can precede the Cancel flush.
                            // A failed half-close or EOF can hide a rejection.
                            let _ = self.inner.close().await;
                            let message = match (response, self.inner.finish().await) {
                                (Ok(Some(message)), _) => message,
                                (Ok(None), Err(reason)) => return Err(reason),
                                (Ok(None), Ok(())) => return Err(::drpc::Error::Protocol("missing response")),
                                (Err(_), Err(peer @ (#peer_error))) => return Err(peer),
                                (Err(error), _) => return Err(error),
                            };
                            decode(message)
                        }
                    }
                });
                (
                    quote! {
                        #[doc = "Stream requests and receive one reply."]
                        #[doc = "Dropping the future abandons a queued call or cancels an active one."]
                        #[doc = "Dropping the stream cancels the call."]
                        pub async fn #name(
                            &self,
                        ) -> ::core::result::Result<#client_send<C::Stream>, ::drpc::Error> {
                            Ok(#client_send {
                                inner: self
                                    .conn
                                    .open(
                                        ::bytes::Bytes::from_static(#constant.as_bytes()),
                                        self.options.clone(),
                                    )
                                    .await?,
                            })
                        }
                    },
                    quote! {
                        #[doc = "Handle streamed requests and return one response."]
                        fn #name(
                            &self,
                            _ctx: ::drpc::Ctx,
                            _input: #server_recv,
                        ) -> impl ::core::future::Future<
                            Output = ::core::result::Result<#output, ::drpc::Status>,
                        > + ::core::marker::Send {
                            #unimplemented
                        }
                    },
                    quote! {
                        let (mut send, inner) = stream.split();
                        let output =
                            <T as self::#trait_name>::#name(&*service, ctx, #server_recv { inner })
                                .await?;
                        send.send(encode(&output)).await.map_err(status)?;
                        Ok(())
                    },
                )
            }
            (true, true) => {
                wrappers.push(send_wrapper(&client_half, &input, Side::Client));
                wrappers.push(recv_wrapper(&client_recv, &output, Side::Client));
                wrappers.push(send_wrapper(&server_send, &output, Side::Server));
                wrappers.push(recv_wrapper(&server_recv, &input, Side::Server));
                wrappers.push(bidi_wrapper(
                    &client_bidi,
                    &input,
                    &output,
                    &client_half,
                    &client_recv,
                    Side::Client,
                ));
                wrappers.push(bidi_wrapper(
                    &server_bidi,
                    &output,
                    &input,
                    &server_send,
                    &server_recv,
                    Side::Server,
                ));
                (
                    quote! {
                        #[doc = "Open a bidirectional stream."]
                        #[doc = "Dropping the future abandons a queued call or cancels an active one."]
                        #[doc = "Dropping the stream cancels the call."]
                        pub async fn #name(
                            &self,
                        ) -> ::core::result::Result<#client_bidi<C::Stream>, ::drpc::Error> {
                            Ok(#client_bidi {
                                inner: self
                                    .conn
                                    .open(
                                        ::bytes::Bytes::from_static(#constant.as_bytes()),
                                        self.options.clone(),
                                    )
                                    .await?,
                            })
                        }
                    },
                    quote! {
                        #[doc = "Handle a bidirectional stream."]
                        fn #name(
                            &self,
                            _ctx: ::drpc::Ctx,
                            _stream: #server_bidi,
                        ) -> impl ::core::future::Future<
                            Output = ::core::result::Result<(), ::drpc::Status>,
                        > + ::core::marker::Send {
                            #unimplemented
                        }
                    },
                    quote! {
                        <T as self::#trait_name>::#name(
                            &*service,
                            ctx,
                            #server_bidi { inner: stream },
                        )
                        .await
                    },
                )
            }
        };
        if http {
            if method.client_streaming {
                http_registrations.push(quote! {
                    mux.register(#constant, |_, _, _| async {
                        Err(::drpc_http::service::RpcError::new(
                            ::drpc::UNIMPLEMENTED,
                            "HTTP client streaming is not supported",
                        ))
                    })?;
                });
            } else {
                for message in [&input, &output] {
                    if codec_types.insert(quote!(#message).to_string()) {
                        codec_bounds.push(quote!(::drpc_http::encoding::JsonCodec<#message>));
                    }
                }
                let invocation = if method.server_streaming {
                    quote! {
                        mux.register_stream(#constant, move |ctx, encoding, input, sender| {
                            let service = service.clone();
                            async move {
                                let input: #input = http_decode::<#input, C>(input, encoding)?;
                                let ctx = ::drpc::Ctx {
                                    metadata: ctx.metadata,
                                    cancellation: ctx.cancellation,
                                };
                                let output = #server_send {
                                    inner: #http_inner::Http {
                                        sender,
                                        encoding,
                                        encode: http_encode::<#output, C>,
                                    },
                                };
                                <T as self::#trait_name>::#name(&*service, ctx, input, output)
                                    .await
                                    .map_err(::core::convert::Into::into)
                            }
                        })?;
                    }
                } else {
                    quote! {
                        mux.register(#constant, move |ctx, encoding, input| {
                            let service = service.clone();
                            async move {
                                let input: #input = http_decode::<#input, C>(input, encoding)?;
                                let ctx = ::drpc::Ctx {
                                    metadata: ctx.metadata,
                                    cancellation: ctx.cancellation,
                                };
                                let output =
                                    <T as self::#trait_name>::#name(&*service, ctx, input).await?;
                                http_encode::<#output, C>(&output, encoding)
                                    .map_err(::core::convert::Into::into)
                            }
                        })?;
                    }
                };
                http_registrations.push(quote! {
                    {
                        let service = service.clone();
                        #invocation
                    }
                });
            }
        }
        // Schema names like FromBytes and Into don't imply conversions.
        // Every RPC borrows its service.
        let convention = (candidate.starts_with("into_") || candidate.starts_with("from_"))
            .then(|| quote!(#[allow(clippy::wrong_self_convention)]));
        client_methods.push(client_method);
        trait_methods.push(quote! { #convention #trait_method });
        registrations.push(quote! {
            {
                let service = service.clone();
                mux.register(#constant, move |ctx, #[allow(unused_mut)] mut stream| {
                    let service = service.clone();
                    async move { #registration }
                })?;
            }
        });
    }
    let register = registration_body(&registrations);
    let empty_connection = service
        .methods
        .is_empty()
        .then(|| quote!(#[allow(dead_code)]));
    let http_helpers = if http {
        let register_http = registration_body(&http_registrations);
        // Upload-only services register code-12 stubs without invoking the service.
        let http_service = if !service.methods.is_empty()
            && service.methods.iter().all(|method| method.client_streaming)
        {
            quote!(_service)
        } else {
            quote!(service)
        };
        quote! {
            #[allow(dead_code)]
            fn http_decode<
                M: ::prost::Message + ::core::default::Default,
                C: ::drpc_http::encoding::JsonCodec<M>,
            >(
                input: ::bytes::Bytes,
                encoding: ::drpc_http::protocol::Encoding,
            ) -> ::core::result::Result<M, ::drpc::Status> {
                match encoding {
                    ::drpc_http::protocol::Encoding::Protobuf => decode(input).map_err(status),
                    ::drpc_http::protocol::Encoding::Json => C::decode(&input),
                }
            }
            #[allow(dead_code)]
            fn http_encode<M: ::prost::Message, C: ::drpc_http::encoding::JsonCodec<M>>(
                message: &M,
                encoding: ::drpc_http::protocol::Encoding,
            ) -> ::core::result::Result<::bytes::Bytes, ::drpc::Status> {
                match encoding {
                    ::drpc_http::protocol::Encoding::Protobuf => {
                        if message.encoded_len() > ::drpc_http::grpc_web::MAX_MESSAGE_SIZE {
                            return Err(::drpc::Status::new(0, "message too large"));
                        }
                        Ok(encode(message))
                    }
                    ::drpc_http::protocol::Encoding::Json => C::encode(message),
                }
            }
            #[doc = "Register unary and server-streaming HTTP paths with the supplied JSON codec."]
            #[doc = "Client-streaming paths return code 12. A duplicate leaves the router unchanged."]
            pub fn register_http<T: self::#trait_name + 'static, C>(
                mux: &mut ::drpc_http::service::Mux,
                #http_service: ::std::sync::Arc<T>,
            ) -> ::core::result::Result<(), ::drpc::Error>
            where
                C: ::core::marker::Send + ::core::marker::Sync + 'static #(+ #codec_bounds)*,
            {
                #register_http
            }
        }
    } else {
        quote!()
    };
    let tokens = quote! {
        #[doc = "Typed DRPC bindings for this service."]
        pub mod #module {
            #[allow(unused_imports)]
            use ::drpc::{RpcConnection as _, RpcRecv as _, RpcSend as _, RpcStream as _};
            #(#constants)*
            #[allow(dead_code)]
            fn encode<M: ::prost::Message>(message: &M) -> ::bytes::Bytes {
                message.encode_to_vec().into()
            }
            #[allow(dead_code)]
            fn decode<M: ::prost::Message + ::core::default::Default>(
                bytes: ::bytes::Bytes,
            ) -> ::core::result::Result<M, ::drpc::Error> {
                M::decode(bytes).map_err(|error| ::drpc::Error::Decode(error.to_string().into()))
            }
            #[allow(dead_code)]
            fn status(error: ::drpc::Error) -> ::drpc::Status {
                match error {
                    ::drpc::Error::Remote(status) => status,
                    other => ::drpc::Status::new(0, other.to_string()),
                }
            }
            #[doc = "Cloneable typed client over a DRPC connection adapter."]
            #[derive(Clone)]
            #client_style
            pub struct #client<C: ::drpc::RpcConnection = ::drpc::Client> {
                #empty_connection
                conn: C,
                options: ::drpc::CallOptions,
            }
            impl<C: ::drpc::RpcConnection> #client<C> {
                #[doc = "Wrap an existing DRPC connection."]
                pub fn new(conn: C) -> Self {
                    Self {
                        conn,
                        options: ::drpc::CallOptions::default(),
                    }
                }
                #[doc = "Set metadata, cancellation and an absolute deadline for subsequent calls."]
                #[doc = "Clones share the cancellation token and deadline. Set fresh options on a"]
                #[doc = "clone to give one call its own timeout."]
                #[must_use = "use the returned client to apply these call options"]
                pub fn with_options(mut self, options: ::drpc::CallOptions) -> Self {
                    self.options = options;
                    self
                }
                #(#client_methods)*
            }
            #[doc = "Implement service methods. Omitted methods return code 12."]
            // An extern_path alias can require a boxed request by value.
            #[allow(clippy::boxed_local)]
            pub trait #trait_name: ::core::marker::Send + ::core::marker::Sync {
                #(#trait_methods)*
            }
            #[doc = "Register all service paths. A duplicate leaves the router unchanged."]
            pub fn register<T: self::#trait_name + 'static>(
                mux: &mut ::drpc::Mux,
                service: ::std::sync::Arc<T>,
            ) -> ::core::result::Result<(), ::drpc::Error> {
                #register
            }
            #http_helpers
            #(#wrappers)*
        }
    };
    let aliases = package.aliases;
    if !wrapped {
        return Ok(quote!(#aliases #tokens).to_string());
    }
    // A private module per service lets multiple generated files share a
    // scope. A child package can shadow the glob but not the explicit alias,
    // since Prost strips leading underscores from alphabetic package names.
    let scope = format_ident!("__{module}");
    let alias = format_ident!("_{module}");
    Ok(quote! {
        #aliases
        mod #scope { #tokens }
        #[allow(unused_imports)]
        pub use self::#scope::{#module as #alias, *};
    }
    .to_string())
}

fn registration_body(handlers: &[TokenStream]) -> TokenStream {
    if handlers.is_empty() {
        return quote! {
            let _ = (mux, service);
            Ok(())
        };
    }
    quote! {
        mux.register_group(|mux| {
            #(#handlers)*
            Ok(())
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Side {
    Client,
    Server,
}

impl Side {
    fn error(self) -> TokenStream {
        match self {
            Self::Client => quote!(::drpc::Error),
            Self::Server => quote!(::drpc::Status),
        }
    }

    fn result(self, expression: TokenStream) -> TokenStream {
        match self {
            Self::Client => expression,
            Self::Server => quote!(#expression.map_err(status)),
        }
    }
}

fn recv_wrapper(name: &syn::Ident, message: &syn::Type, side: Side) -> TokenStream {
    let (declaration, implementation, inner) = if side == Side::Server {
        (quote!(#name), quote!(impl #name), quote!(::drpc::RecvHalf))
    } else {
        (
            quote!(#name<R: ::drpc::RpcRecv = ::drpc::RecvHalf>),
            quote!(impl<R: ::drpc::RpcRecv> #name<R>),
            quote!(R),
        )
    };
    let error = side.error();
    let recv = side.result(quote!(self.inner.recv().await));
    let decode = side.result(quote!(decode(bytes)));
    let finish = if side == Side::Server {
        TokenStream::new()
    } else {
        quote! {
            #[doc = "Wait for terminal status without consuming it. Dropping does not cancel."]
            pub async fn finish(&self) -> ::core::result::Result<(), ::drpc::Error> {
                self.inner.finish().await
            }
        }
    };
    quote! {
        #[doc = "Owned typed receiving half."]
        pub struct #declaration {
            inner: #inner,
        }
        #implementation {
            #[doc = "Receive one message. Dropping before delivery consumes nothing."]
            pub async fn recv(
                &mut self,
            ) -> ::core::result::Result<::core::option::Option<#message>, #error> {
                match #recv? {
                    Some(bytes) => Ok(Some(#decode?)),
                    None => Ok(None),
                }
            }
            #finish
        }
    }
}
fn send_wrapper(name: &syn::Ident, message: &syn::Type, side: Side) -> TokenStream {
    let (declaration, implementation, inner) = if side == Side::Server {
        (quote!(#name), quote!(impl #name), quote!(::drpc::SendHalf))
    } else {
        (
            quote!(#name<S: ::drpc::RpcSend = ::drpc::SendHalf>),
            quote!(impl<S: ::drpc::RpcSend> #name<S>),
            quote!(S),
        )
    };
    let error = side.error();
    let send = side.result(quote!(self.inner.send(encode(message)).await));
    let close = side.result(quote!(self.inner.close_send().await));
    quote! {
        #[doc = "Owned typed sending half."]
        pub struct #declaration {
            inner: #inner,
        }
        #implementation {
            #[doc = "Enqueue a message. Accepted sends survive dropping the future."]
            pub async fn send(&mut self, message: &#message) -> ::core::result::Result<(), #error> {
                #send
            }
            #[doc = "Enqueue a half-close. Accepted closes survive dropping the future."]
            pub async fn close_send(&mut self) -> ::core::result::Result<(), #error> {
                #close
            }
        }
    }
}
fn bidi_wrapper(
    name: &syn::Ident,
    input: &syn::Type,
    output: &syn::Type,
    send: &syn::Ident,
    recv: &syn::Ident,
    side: Side,
) -> TokenStream {
    let (declaration, implementation, inner, halves) = if side == Side::Server {
        (
            quote!(#name),
            quote!(impl #name),
            quote!(::drpc::RawStream),
            quote!((#send, #recv)),
        )
    } else {
        (
            quote!(#name<S: ::drpc::RpcStream = ::drpc::RawStream>),
            quote!(impl<S: ::drpc::RpcStream> #name<S>),
            quote!(S),
            quote!((#send<S::SendHalf>, #recv<S::RecvHalf>)),
        )
    };
    let error = side.error();
    let send_call = side.result(quote!(self.inner.send(encode(message)).await));
    let recv_call = side.result(quote!(self.inner.recv().await));
    let decode = side.result(quote!(decode(bytes)));
    let close = side.result(quote!(self.inner.close_send().await));
    let finish = side.result(quote!(self.inner.finish().await));
    quote! {
        #[doc = "Owned typed bidirectional call."]
        pub struct #declaration {
            inner: #inner,
        }
        #implementation {
            #[doc = "Enqueue a message. Dropping after enqueue does not interrupt delivery."]
            pub async fn send(&mut self, message: &#input) -> ::core::result::Result<(), #error> {
                #send_call
            }
            #[doc = "Receive without consuming an undelivered message if dropped."]
            pub async fn recv(
                &mut self,
            ) -> ::core::result::Result<::core::option::Option<#output>, #error> {
                match #recv_call? {
                    Some(bytes) => Ok(Some(#decode?)),
                    None => Ok(None),
                }
            }
            #[doc = "Half-close. After enqueue the driver completes it even if dropped."]
            pub async fn close_send(&mut self) -> ::core::result::Result<(), #error> {
                #close
            }
            #[doc = "Wait for terminal status. Dropping this wait consumes nothing."]
            pub async fn finish(&self) -> ::core::result::Result<(), #error> {
                #finish
            }
            #[doc = "Transfer independently spawnable owned halves."]
            #[must_use = "discarding both halves drops the stream"]
            pub fn split(self) -> #halves {
                let (send, recv) = self.inner.split();
                (#send { inner: send }, #recv { inner: recv })
            }
        }
    }
}

fn http_send_wrapper(name: &syn::Ident, inner: &syn::Ident, message: &syn::Type) -> TokenStream {
    quote! {
        enum #inner {
            Drpc(::drpc::SendHalf),
            Http {
                sender: ::drpc_http::stream::Sender,
                encoding: ::drpc_http::protocol::Encoding,
                encode: fn(
                    &#message,
                    ::drpc_http::protocol::Encoding,
                ) -> ::core::result::Result<::bytes::Bytes, ::drpc::Status>,
            },
        }
        #[doc = "Typed server output over DRPC or HTTP, preserving the service method signature."]
        pub struct #name {
            inner: #inner,
        }
        impl #name {
            #[doc = "Send one encoded response with backpressure. Dropping the future"]
            #[doc = "leaves accepted DRPC sends in progress and discards a pending HTTP send."]
            pub async fn send(
                &mut self,
                message: &#message,
            ) -> ::core::result::Result<(), ::drpc::Status> {
                match &mut self.inner {
                    #inner::Drpc(inner) => inner.send(encode(message)).await.map_err(status),
                    #inner::Http {
                        sender,
                        encoding,
                        encode,
                    } => sender
                        .send_with(|| encode(message, *encoding).map_err(::core::convert::Into::into))
                        .await
                        .map_err(|error| ::drpc::Status::new(error.code, error.message)),
                }
            }
            #[doc = "Half-close DRPC output. The driver completes an accepted close even if"]
            #[doc = "the future is dropped. HTTP CloseSend returns immediately without sending."]
            pub async fn close_send(&mut self) -> ::core::result::Result<(), ::drpc::Status> {
                match &mut self.inner {
                    #inner::Drpc(inner) => inner.close_send().await.map_err(status),
                    #inner::Http { .. } => Ok(()),
                }
            }
        }
    }
}
