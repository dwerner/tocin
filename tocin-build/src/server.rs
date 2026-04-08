use std::collections::HashSet;

use super::{Attributes, Method, Service};
use crate::{
    format_method_name, format_method_path, format_service_name, generate_doc_comment,
    generate_doc_comments, naive_snake_case,
};
use proc_macro2::{Span, TokenStream};
use quote::quote;
use syn::{Ident, Lit, LitStr};

#[allow(clippy::too_many_arguments)]
pub(crate) fn generate_internal<T: Service>(
    service: &T,
    emit_package: bool,
    proto_path: &str,
    compile_well_known_types: bool,
    attributes: &Attributes,
    disable_comments: &HashSet<String>,
    use_arc_self: bool,
    generate_default_stubs: bool,
) -> TokenStream {
    let methods = generate_methods(
        service,
        emit_package,
        proto_path,
        compile_well_known_types,
        use_arc_self,
        generate_default_stubs,
    );

    let server_service = quote::format_ident!("{}Server", service.name());
    let server_trait = quote::format_ident!("{}", service.name());
    let server_mod = quote::format_ident!("{}_server", naive_snake_case(service.name()));
    let trait_attributes = attributes.for_trait(service.name());
    let generated_trait = generate_trait(
        service,
        emit_package,
        proto_path,
        compile_well_known_types,
        server_trait.clone(),
        disable_comments,
        use_arc_self,
        generate_default_stubs,
        trait_attributes,
    );
    let package = if emit_package { service.package() } else { "" };
    // Transport based implementations
    let service_name = format_service_name(service, emit_package);

    let service_doc = if disable_comments.contains(&service_name) {
        TokenStream::new()
    } else {
        generate_doc_comments(service.comment())
    };

    let named = generate_named(&server_service, &service_name);
    let mod_attributes = attributes.for_mod(package);
    let struct_attributes = attributes.for_struct(&service_name);

    let configure_compression_methods = quote! {
        /// Enable decompressing requests with the given encoding.
        #[must_use]
        pub fn accept_compressed(mut self, encoding: CompressionEncoding) -> Self {
            self.accept_compression_encodings.enable(encoding);
            self
        }

        /// Compress responses with the given encoding, if the client supports it.
        #[must_use]
        pub fn send_compressed(mut self, encoding: CompressionEncoding) -> Self {
            self.send_compression_encodings.enable(encoding);
            self
        }
    };

    let configure_max_message_size_methods = quote! {
        /// Limits the maximum size of a decoded message.
        ///
        /// Default: `4MB`
        #[must_use]
        pub fn max_decoding_message_size(mut self, limit: usize) -> Self {
            self.max_decoding_message_size = Some(limit);
            self
        }

        /// Limits the maximum size of an encoded message.
        ///
        /// Default: `usize::MAX`
        #[must_use]
        pub fn max_encoding_message_size(mut self, limit: usize) -> Self {
            self.max_encoding_message_size = Some(limit);
            self
        }
    };

    quote! {
        /// Generated server implementations.
        #(#mod_attributes)*
        pub mod #server_mod {
            #![allow(
                unused_variables,
                dead_code,
                missing_docs,
                clippy::wildcard_imports,
                // will trigger if compression is disabled
                clippy::let_unit_value,
            )]
            use tocin::codegen::*;

            #generated_trait

            #service_doc
            #(#struct_attributes)*
            #[derive(Debug)]
            pub struct #server_service<T> {
                inner: Arc<T>,
                accept_compression_encodings: EnabledCompressionEncodings,
                send_compression_encodings: EnabledCompressionEncodings,
                max_decoding_message_size: Option<usize>,
                max_encoding_message_size: Option<usize>,
            }

            impl<T> #server_service<T> {
                pub fn new(inner: T) -> Self {
                    Self::from_arc(Arc::new(inner))
                }

                pub fn from_arc(inner: Arc<T>) -> Self {
                    Self {
                        inner,
                        accept_compression_encodings: Default::default(),
                        send_compression_encodings: Default::default(),
                        max_decoding_message_size: None,
                        max_encoding_message_size: None,
                    }
                }

                // Note: with_interceptor is not supported in tocin due to monoio's !Send constraint
                // Interceptors would require tower::Service which expects Send futures

                #configure_compression_methods

                #configure_max_message_size_methods
            }

            impl<T> GrpcService for #server_service<T>
                where
                    T: #server_trait,
            {
                type CallFuture<'arena> = std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), tocin::Status>> + 'arena>>
                where
                    Self: 'arena;

                fn call<'arena>(
                    &'arena mut self,
                    arena: &'arena defiant::Arena,
                    req: http::Request<h2::RecvStream>,
                    mut respond: h2::server::SendResponse<Bytes>,
                ) -> Self::CallFuture<'arena> {
                    Box::pin(async move {
                    match req.uri().path() {
                        #methods

                        _ => {
                            // Send unimplemented status
                            let status = tocin::Status::unimplemented(
                                format!("Unknown method {}", req.uri().path())
                            );
                            let response = http::Response::builder()
                                .status(http::StatusCode::OK)
                                .header(http::header::CONTENT_TYPE, tocin::metadata::GRPC_CONTENT_TYPE)
                                .body(())
                                .map_err(|e| tocin::Status::internal(format!("Failed to build error response: {}", e)))?;

                            let mut send_stream = respond
                                .send_response(response, false)
                                .map_err(|e| tocin::Status::internal(format!("h2 error: {}", e)))?;

                            let trailers = status.to_header_map()?;
                            send_stream
                                .send_trailers(trailers)
                                .map_err(|e| tocin::Status::internal(format!("h2 error: {}", e)))?;

                            Ok(())
                        }
                    }
                    })
                }
            }

            impl<T> Clone for #server_service<T> {
                fn clone(&self) -> Self {
                    let inner = self.inner.clone();
                    Self {
                        inner,
                        accept_compression_encodings: self.accept_compression_encodings,
                        send_compression_encodings: self.send_compression_encodings,
                        max_decoding_message_size: self.max_decoding_message_size,
                        max_encoding_message_size: self.max_encoding_message_size,
                    }
                }
            }

            #named
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn generate_trait<T: Service>(
    service: &T,
    emit_package: bool,
    proto_path: &str,
    compile_well_known_types: bool,
    server_trait: Ident,
    disable_comments: &HashSet<String>,
    use_arc_self: bool,
    generate_default_stubs: bool,
    trait_attributes: Vec<syn::Attribute>,
) -> TokenStream {
    let methods = generate_trait_methods(
        service,
        emit_package,
        proto_path,
        compile_well_known_types,
        disable_comments,
        use_arc_self,
        generate_default_stubs,
    );
    let trait_doc = generate_doc_comment(format!(
        " Generated trait containing gRPC methods that should be implemented for use with {}Server.",
        service.name()
    ));

    quote! {
        #trait_doc
        #(#trait_attributes)*
        #[async_trait(?Send)]
        pub trait #server_trait : 'static {
            #methods
        }
    }
}

fn generate_trait_methods<T: Service>(
    service: &T,
    emit_package: bool,
    proto_path: &str,
    compile_well_known_types: bool,
    disable_comments: &HashSet<String>,
    use_arc_self: bool,
    generate_default_stubs: bool,
) -> TokenStream {
    let mut stream = TokenStream::new();

    for method in service.methods() {
        let name = quote::format_ident!("{}", method.name());

        let (req_message, res_message) =
            method.request_response_name(proto_path, compile_well_known_types);

        let method_doc =
            if disable_comments.contains(&format_method_name(service, method, emit_package)) {
                TokenStream::new()
            } else {
                generate_doc_comments(method.comment())
            };

        let self_param = if use_arc_self {
            quote!(self: std::sync::Arc<Self>)
        } else {
            quote!(&self)
        };

        let method = match (
            method.client_streaming(),
            method.server_streaming(),
            generate_default_stubs,
        ) {
            (false, false, true) => {
                quote! {
                    #method_doc
                    async fn #name<'arena>(#self_param, arena: &'arena defiant::Arena, request: tocin::Request<#req_message>)
                        -> std::result::Result<tocin::Response<#res_message>, tocin::Status> {
                        Err(tocin::Status::unimplemented("Not yet implemented"))
                    }
                }
            }
            (false, false, false) => {
                quote! {
                    #method_doc
                    async fn #name<'arena>(#self_param, arena: &'arena defiant::Arena, request: tocin::Request<#req_message>)
                        -> std::result::Result<tocin::Response<#res_message>, tocin::Status>;
                }
            }
            (true, false, true) => {
                quote! {
                    #method_doc
                    async fn #name<'arena>(#self_param, arena: &'arena defiant::Arena, request: tocin::Request<tocin::Streaming<#req_message>>)
                        -> std::result::Result<tocin::Response<#res_message>, tocin::Status> {
                        Err(tocin::Status::unimplemented("Not yet implemented"))
                    }
                }
            }
            (true, false, false) => {
                quote! {
                    #method_doc
                    async fn #name<'arena>(#self_param, arena: &'arena defiant::Arena, request: tocin::Request<tocin::Streaming<#req_message>>)
                        -> std::result::Result<tocin::Response<#res_message>, tocin::Status>;
                }
            }
            (false, true, true) => {
                quote! {
                    #method_doc
                    async fn #name<'arena>(#self_param, arena: &'arena defiant::Arena, request: tocin::Request<#req_message>)
                        -> std::result::Result<tocin::Response<BoxStream<#res_message>>, tocin::Status> {
                        Err(tocin::Status::unimplemented("Not yet implemented"))
                    }
                }
            }
            (false, true, false) => {
                let stream = quote::format_ident!("{}Stream", method.identifier());
                let stream_doc = generate_doc_comment(format!(
                    " Server streaming response type for the {} method.",
                    method.identifier()
                ));

                quote! {
                    #stream_doc
                    type #stream: tocin::codegen::Stream<Item = std::result::Result<#res_message, tocin::Status>> + 'static;

                    #method_doc
                    async fn #name<'arena>(#self_param, arena: &'arena defiant::Arena, request: tocin::Request<#req_message>)
                        -> std::result::Result<tocin::Response<Self::#stream>, tocin::Status>;
                }
            }
            (true, true, true) => {
                quote! {
                    #method_doc
                    async fn #name<'arena>(#self_param, arena: &'arena defiant::Arena, request: tocin::Request<tocin::Streaming<#req_message>>)
                        -> std::result::Result<tocin::Response<BoxStream<#res_message>>, tocin::Status> {
                        Err(tocin::Status::unimplemented("Not yet implemented"))
                    }
                }
            }
            (true, true, false) => {
                let stream = quote::format_ident!("{}Stream", method.identifier());
                let stream_doc = generate_doc_comment(format!(
                    " Server streaming response type for the {} method.",
                    method.identifier()
                ));

                quote! {
                    #stream_doc
                    type #stream: tocin::codegen::Stream<Item = std::result::Result<#res_message, tocin::Status>> + 'static;

                    #method_doc
                    async fn #name<'arena>(#self_param, arena: &'arena defiant::Arena, request: tocin::Request<tocin::Streaming<#req_message>>)
                        -> std::result::Result<tocin::Response<Self::#stream>, tocin::Status>;
                }
            }
        };

        stream.extend(method);
    }

    stream
}

fn generate_named(server_service: &syn::Ident, service_name: &str) -> TokenStream {
    let service_name = syn::LitStr::new(service_name, proc_macro2::Span::call_site());
    let name_doc = generate_doc_comment(" Generated gRPC service name");

    quote! {
        #name_doc
        pub const SERVICE_NAME: &str = #service_name;

        impl<T> tocin::server::NamedService for #server_service<T> {
            const NAME: &'static str = SERVICE_NAME;
        }
    }
}

fn generate_methods<T: Service>(
    service: &T,
    emit_package: bool,
    proto_path: &str,
    compile_well_known_types: bool,
    use_arc_self: bool,
    generate_default_stubs: bool,
) -> TokenStream {
    let mut stream = TokenStream::new();

    for method in service.methods() {
        let path = format_method_path(service, method, emit_package);
        let method_path = Lit::Str(LitStr::new(&path, Span::call_site()));
        let ident = quote::format_ident!("{}", method.name());
        let server_trait = quote::format_ident!("{}", service.name());

        let method_stream = match (method.client_streaming(), method.server_streaming()) {
            (false, false) => generate_unary(
                method,
                proto_path,
                compile_well_known_types,
                ident,
                server_trait,
                use_arc_self,
            ),

            (false, true) => generate_server_streaming(
                method,
                proto_path,
                compile_well_known_types,
                ident.clone(),
                server_trait,
                use_arc_self,
                generate_default_stubs,
            ),
            (true, false) => generate_client_streaming(
                method,
                proto_path,
                compile_well_known_types,
                ident.clone(),
                server_trait,
                use_arc_self,
            ),

            (true, true) => generate_streaming(
                method,
                proto_path,
                compile_well_known_types,
                ident.clone(),
                server_trait,
                use_arc_self,
                generate_default_stubs,
            ),
        };

        let method = quote! {
            #method_path => {
                #method_stream
            }
        };
        stream.extend(method);
    }

    stream
}

fn generate_unary<T: Method>(
    method: &T,
    proto_path: &str,
    compile_well_known_types: bool,
    method_ident: Ident,
    server_trait: Ident,
    use_arc_self: bool,
) -> TokenStream {
    let codec_name = syn::parse_str::<syn::Path>(method.codec_path()).unwrap();

    let service_ident = quote::format_ident!("{}Svc", method.identifier());

    let (request, response) = method.request_response_name(proto_path, compile_well_known_types);

    let inner_arg = if use_arc_self {
        quote!(inner)
    } else {
        quote!(&inner)
    };

    quote! {
        #[allow(non_camel_case_types)]
        struct #service_ident<T: #server_trait >(pub Arc<T>);

        impl<'arena, T: #server_trait> tocin::server::UnaryService<'arena, #request> for #service_ident<T> {
            type Response = #response;
            type Future = BoxFuture<'arena, tocin::Response<Self::Response>, tocin::Status>;

            fn call(&mut self, arena: &'arena defiant::Arena, request: tocin::Request<#request>) -> Self::Future {
                let inner = Arc::clone(&self.0);
                let fut = async move {
                    <T as #server_trait>::#method_ident(#inner_arg, arena, request).await
                };
                Box::pin(fut)
            }
        }

        let accept_compression_encodings = self.accept_compression_encodings;
        let send_compression_encodings = self.send_compression_encodings;
        let max_decoding_message_size = self.max_decoding_message_size;
        let max_encoding_message_size = self.max_encoding_message_size;
        let inner = self.inner.clone();

        let method = #service_ident(inner);
        let codec = #codec_name::default();

        let mut grpc = tocin::server::Grpc::new(codec, arena)
            .apply_compression_config(accept_compression_encodings, send_compression_encodings)
            .apply_max_message_size_config(max_decoding_message_size, max_encoding_message_size);

        grpc.unary(method, req, respond).await?;
        Ok(())
    }
}

fn generate_server_streaming<T: Method>(
    method: &T,
    proto_path: &str,
    compile_well_known_types: bool,
    method_ident: Ident,
    server_trait: Ident,
    use_arc_self: bool,
    generate_default_stubs: bool,
) -> TokenStream {
    let codec_name = syn::parse_str::<syn::Path>(method.codec_path()).unwrap();

    let service_ident = quote::format_ident!("{}Svc", method.identifier());

    let (request, response) = method.request_response_name(proto_path, compile_well_known_types);

    let response_stream = if !generate_default_stubs {
        let stream = quote::format_ident!("{}Stream", method.identifier());
        quote!(type ResponseStream = T::#stream)
    } else {
        quote!(type ResponseStream = BoxStream<#response>)
    };

    let inner_arg = if use_arc_self {
        quote!(inner)
    } else {
        quote!(&inner)
    };

    quote! {
        #[allow(non_camel_case_types)]
        struct #service_ident<T: #server_trait >(pub Arc<T>);

        impl<'arena, T: #server_trait> tocin::server::ServerStreamingService<'arena, #request> for #service_ident<T> {
            type Response = #response;
            #response_stream;
            type Future = BoxFuture<'arena, tocin::Response<Self::ResponseStream>, tocin::Status>;

            fn call(&mut self, arena: &'arena defiant::Arena, request: tocin::Request<#request>) -> Self::Future {
                let inner = Arc::clone(&self.0);
                let fut = async move {
                    <T as #server_trait>::#method_ident(#inner_arg, arena, request).await
                };
                Box::pin(fut)
            }
        }

        let accept_compression_encodings = self.accept_compression_encodings;
        let send_compression_encodings = self.send_compression_encodings;
        let max_decoding_message_size = self.max_decoding_message_size;
        let max_encoding_message_size = self.max_encoding_message_size;
        let inner = self.inner.clone();

        let method = #service_ident(inner);
        let codec = #codec_name::default();

        let mut grpc = tocin::server::Grpc::new(codec, arena)
            .apply_compression_config(accept_compression_encodings, send_compression_encodings)
            .apply_max_message_size_config(max_decoding_message_size, max_encoding_message_size);

        grpc.server_streaming(method, req, respond).await?;
        Ok(())
    }
}

fn generate_client_streaming<T: Method>(
    method: &T,
    proto_path: &str,
    compile_well_known_types: bool,
    method_ident: Ident,
    server_trait: Ident,
    use_arc_self: bool,
) -> TokenStream {
    let service_ident = quote::format_ident!("{}Svc", method.identifier());

    let (request, response) = method.request_response_name(proto_path, compile_well_known_types);
    let codec_name = syn::parse_str::<syn::Path>(method.codec_path()).unwrap();

    let inner_arg = if use_arc_self {
        quote!(inner)
    } else {
        quote!(&inner)
    };

    quote! {
        #[allow(non_camel_case_types)]
        struct #service_ident<T: #server_trait >(pub Arc<T>);

        impl<'arena, T: #server_trait> tocin::server::ClientStreamingService<'arena, #request> for #service_ident<T>
        {
            type Response = #response;
            type Future = BoxFuture<'arena, tocin::Response<Self::Response>, tocin::Status>;

            fn call(&mut self, arena: &'arena defiant::Arena, request: tocin::Request<tocin::Streaming<#request>>) -> Self::Future {
                let inner = Arc::clone(&self.0);
                let fut = async move {
                    <T as #server_trait>::#method_ident(#inner_arg, arena, request).await
                };
                Box::pin(fut)
            }
        }

        let accept_compression_encodings = self.accept_compression_encodings;
        let send_compression_encodings = self.send_compression_encodings;
        let max_decoding_message_size = self.max_decoding_message_size;
        let max_encoding_message_size = self.max_encoding_message_size;
        let inner = self.inner.clone();

        let method = #service_ident(inner);
        let codec = #codec_name::default();

        let mut grpc = tocin::server::Grpc::new(codec, arena)
            .apply_compression_config(accept_compression_encodings, send_compression_encodings)
            .apply_max_message_size_config(max_decoding_message_size, max_encoding_message_size);

        grpc.client_streaming(method, req, respond).await?;
        Ok(())
    }
}

fn generate_streaming<T: Method>(
    method: &T,
    proto_path: &str,
    compile_well_known_types: bool,
    method_ident: Ident,
    server_trait: Ident,
    use_arc_self: bool,
    generate_default_stubs: bool,
) -> TokenStream {
    let codec_name = syn::parse_str::<syn::Path>(method.codec_path()).unwrap();

    let service_ident = quote::format_ident!("{}Svc", method.identifier());

    let (request, response) = method.request_response_name(proto_path, compile_well_known_types);

    let response_stream = if !generate_default_stubs {
        let stream = quote::format_ident!("{}Stream", method.identifier());
        quote!(type ResponseStream = T::#stream)
    } else {
        quote!(type ResponseStream = BoxStream<#response>)
    };

    let inner_arg = if use_arc_self {
        quote!(inner)
    } else {
        quote!(&inner)
    };

    quote! {
        #[allow(non_camel_case_types)]
        struct #service_ident<T: #server_trait>(pub Arc<T>);

        impl<'arena, T: #server_trait> tocin::server::StreamingService<'arena, #request> for #service_ident<T>
        {
            type Response = #response;
            #response_stream;
            type Future = BoxFuture<'arena, tocin::Response<Self::ResponseStream>, tocin::Status>;

            fn call(&mut self, arena: &'arena defiant::Arena, request: tocin::Request<tocin::Streaming<#request>>) -> Self::Future {
                let inner = Arc::clone(&self.0);
                let fut = async move {
                    <T as #server_trait>::#method_ident(#inner_arg, arena, request).await
                };
                Box::pin(fut)
            }
        }

        let accept_compression_encodings = self.accept_compression_encodings;
        let send_compression_encodings = self.send_compression_encodings;
        let max_decoding_message_size = self.max_decoding_message_size;
        let max_encoding_message_size = self.max_encoding_message_size;
        let inner = self.inner.clone();

        let method = #service_ident(inner);
        let codec = #codec_name::default();

        let mut grpc = tocin::server::Grpc::new(codec, arena)
            .apply_compression_config(accept_compression_encodings, send_compression_encodings)
            .apply_max_message_size_config(max_decoding_message_size, max_encoding_message_size);

        grpc.streaming(method, req, respond).await?;
        Ok(())
    }
}
