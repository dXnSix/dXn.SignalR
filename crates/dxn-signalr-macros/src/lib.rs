//! Procedural macros for defining SignalR hubs and strongly-typed client proxies in
//! `dxn-signalr-server`.
//!
//! - [`hub`] marks a hub `impl` block, validates no-overloading/no-generics rules at compile time,
//!   and generates method discovery and full dispatch descriptor codegen.
//! - [`hub_method`] overrides the wire-exposed SignalR method name (ASP.NET Core's
//!   `[HubMethodName("...")]`).
//! - [`hub_client`] generates a strongly-typed client proxy struct from a Rust trait definition
//!   (ASP.NET Core's `Hub<T>` / `TypedClientBuilder<T>`), supporting both fire-and-forget `send`
//!   methods and client-result `invoke` methods.

#![warn(missing_docs)]

use std::collections::HashSet;

use proc_macro::TokenStream;
use proc_macro2::TokenStream as TokenStream2;
use quote::{format_ident, quote};
use syn::{
    parse_macro_input, spanned::Spanned, FnArg, GenericArgument, ImplItem, ItemImpl, ItemTrait,
    LitStr, Pat, PathArguments, ReturnType, TraitItem, Type,
};

fn last_segment_ident(ty: &Type) -> Option<&syn::Ident> {
    match ty {
        Type::Path(tp) => tp.path.segments.last().map(|s| &s.ident),
        Type::Group(g) => last_segment_ident(&g.elem),
        _ => None,
    }
}

fn strip_reference(ty: &Type) -> (&Type, bool) {
    match ty {
        Type::Reference(r) => (&r.elem, true),
        Type::Group(g) => strip_reference(&g.elem),
        other => (other, false),
    }
}

fn is_unit_type(ty: &Type) -> bool {
    matches!(ty, Type::Tuple(t) if t.elems.is_empty())
}

fn is_str_ref(ty: &Type) -> bool {
    if let Type::Reference(r) = ty {
        return last_segment_ident(&r.elem).is_some_and(|id| id == "str");
    }
    false
}

fn is_byte_slice_ref(ty: &Type) -> bool {
    if let Type::Reference(r) = ty {
        if let Type::Slice(s) = &*r.elem {
            return last_segment_ident(&s.elem).is_some_and(|id| id == "u8");
        }
    }
    false
}

fn extract_result_ok_type(ty: &Type) -> Option<&Type> {
    let Type::Path(tp) = ty else {
        return None;
    };
    let last = tp.path.segments.last()?;
    if last.ident == "BoxFuture" {
        if let PathArguments::AngleBracketed(ab) = &last.arguments {
            for arg in &ab.args {
                if let GenericArgument::Type(inner) = arg {
                    return extract_result_ok_type(inner);
                }
            }
        }
        return None;
    }
    if last.ident == "Result" {
        if let PathArguments::AngleBracketed(ab) = &last.arguments {
            for arg in &ab.args {
                if let GenericArgument::Type(ok_ty) = arg {
                    return Some(ok_ty);
                }
            }
        }
    }
    None
}

fn is_server_stream_type(ty: &Type) -> bool {
    last_segment_ident(ty).is_some_and(|id| id == "ServerStream")
}

fn is_cancellation_token(ty: &Type) -> (bool, bool) {
    let (inner, is_ref) = strip_reference(ty);
    let is_ct = last_segment_ident(inner).is_some_and(|id| id == "CancellationToken");
    (is_ct, is_ref)
}

fn is_hub_caller_context(ty: &Type) -> (bool, bool) {
    let (inner, is_ref) = strip_reference(ty);
    let is_ctx = last_segment_ident(inner).is_some_and(|id| id == "HubCallerContext");
    (is_ctx, is_ref)
}

fn is_hub_method_context(ty: &Type) -> (bool, bool) {
    let (inner, is_ref) = strip_reference(ty);
    let is_ctx = last_segment_ident(inner).is_some_and(|id| id == "HubMethodContext");
    (is_ctx, is_ref)
}

fn is_client_stream_receiver(ty: &Type) -> bool {
    last_segment_ident(ty).is_some_and(|id| id == "ClientStreamReceiver")
}

fn is_arc_dyn_trait(ty: &Type, trait_name: &str) -> bool {
    let Type::Path(tp) = ty else {
        return false;
    };
    let Some(last) = tp.path.segments.last() else {
        return false;
    };
    if last.ident != "Arc" {
        return false;
    }
    let PathArguments::AngleBracketed(ab) = &last.arguments else {
        return false;
    };
    for arg in &ab.args {
        if let GenericArgument::Type(Type::TraitObject(to)) = arg {
            for bound in &to.bounds {
                if let syn::TypeParamBound::Trait(tb) = bound {
                    if tb
                        .path
                        .segments
                        .last()
                        .is_some_and(|s| s.ident == trait_name)
                    {
                        return true;
                    }
                }
            }
        }
    }
    false
}

/// Marks a hub `impl` block and generates method discovery (`discovered_hub_methods()`) and full
/// runtime dispatch registration (`build_hub_descriptor(...)`), respecting `#[hub_method("...")]`,
/// `#[authorize]`, `#[authorize("PolicyName")]`, and `#[allow_anonymous]` attributes.
///
/// Validates at compile time that public hub methods do not use generics or case-insensitive
/// overloading.
#[proc_macro_attribute]
pub fn hub(_attr: TokenStream, item: TokenStream) -> TokenStream {
    let mut item_impl = parse_macro_input!(item as ItemImpl);
    let self_ty = item_impl.self_ty.clone();

    let mut method_names: Vec<String> = Vec::new();
    let mut seen_lower: HashSet<String> = HashSet::new();
    let mut registrations: Vec<TokenStream2> = Vec::new();

    for impl_item in &mut item_impl.items {
        let ImplItem::Fn(method) = impl_item else {
            continue;
        };
        if !matches!(method.vis, syn::Visibility::Public(_)) {
            continue;
        }
        let is_instance = method
            .sig
            .inputs
            .first()
            .is_some_and(|arg| matches!(arg, FnArg::Receiver(_)));
        if !is_instance {
            continue;
        }

        if !method.sig.generics.params.is_empty() {
            return syn::Error::new(
                method.sig.generics.span(),
                "Generic hub methods are not supported.",
            )
            .to_compile_error()
            .into();
        }

        let fn_ident = method.sig.ident.clone();
        let mut exposed_name = fn_ident.to_string();
        let mut auth_exprs: Vec<TokenStream2> = Vec::new();
        let mut attr_error: Option<syn::Error> = None;

        method.attrs.retain(|attr| {
            if attr.path().is_ident("hub_method") {
                match attr.parse_args::<LitStr>() {
                    Ok(lit) => exposed_name = lit.value(),
                    Err(e) => attr_error = Some(e),
                }
                false
            } else if attr.path().is_ident("authorize") {
                if matches!(attr.meta, syn::Meta::Path(_)) {
                    auth_exprs.push(quote! {
                        ::dxn_signalr_server::AuthorizationMetadata::DefaultAuthorize
                    });
                } else {
                    match attr.parse_args::<LitStr>() {
                        Ok(lit) => {
                            let policy_name = lit.value();
                            auth_exprs.push(quote! {
                                ::dxn_signalr_server::AuthorizationMetadata::NamedPolicy(
                                    ::std::string::String::from(#policy_name)
                                )
                            });
                        }
                        Err(e) => attr_error = Some(e),
                    }
                }
                false
            } else if attr.path().is_ident("allow_anonymous") {
                auth_exprs.push(quote! {
                    ::dxn_signalr_server::AuthorizationMetadata::AllowAnonymous
                });
                false
            } else {
                true
            }
        });

        if let Some(err) = attr_error {
            return err.to_compile_error().into();
        }

        let lower = exposed_name.to_ascii_lowercase();
        if !seen_lower.insert(lower) {
            return syn::Error::new(
                fn_ident.span(),
                format!("Duplicate definitions of '{exposed_name}'. Overloading is not supported."),
            )
            .to_compile_error()
            .into();
        }
        method_names.push(exposed_name.clone());

        // Generate typed argument extraction and dispatch registration.
        let mut arg_extractions: Vec<TokenStream2> = Vec::new();
        let mut call_args: Vec<TokenStream2> = Vec::new();
        let mut wire_arg_index: usize = 0;
        let mut stream_param_count: usize = 0;

        for (idx, input) in method.sig.inputs.iter().skip(1).enumerate() {
            let FnArg::Typed(pat_type) = input else {
                continue;
            };
            let ty = &*pat_type.ty;
            let var_ident = format_ident!("__arg_{idx}");

            let (is_ct, ct_ref) = is_cancellation_token(ty);
            let (is_caller_ctx, caller_ctx_ref) = is_hub_caller_context(ty);
            let (is_method_ctx, method_ctx_ref) = is_hub_method_context(ty);

            if is_ct {
                arg_extractions.push(quote! {
                    let #var_ident = __ctx.context.connection_aborted();
                });
                if ct_ref {
                    call_args.push(quote! { &#var_ident });
                } else {
                    call_args.push(quote! { #var_ident });
                }
            } else if is_caller_ctx {
                arg_extractions.push(quote! {
                    let #var_ident = __ctx.context.clone();
                });
                if caller_ctx_ref {
                    call_args.push(quote! { &#var_ident });
                } else {
                    call_args.push(quote! { #var_ident });
                }
            } else if is_method_ctx {
                if method_ctx_ref {
                    call_args.push(quote! { &__ctx });
                } else {
                    arg_extractions.push(quote! {
                        let #var_ident = __ctx.clone();
                    });
                    call_args.push(quote! { #var_ident });
                }
            } else if is_arc_dyn_trait(ty, "HubCallerClients") {
                arg_extractions.push(quote! {
                    let #var_ident = __ctx.clients.clone();
                });
                call_args.push(quote! { #var_ident });
            } else if is_arc_dyn_trait(ty, "GroupManager") {
                arg_extractions.push(quote! {
                    let #var_ident = __ctx.groups.clone();
                });
                call_args.push(quote! { #var_ident });
            } else if is_client_stream_receiver(ty) {
                let s_idx = stream_param_count;
                stream_param_count += 1;
                arg_extractions.push(quote! {
                    let #var_ident = __streams_iter.next().ok_or_else(|| {
                        ::dxn_signalr_server::ServerError::InvalidArguments(
                            ::std::format!(
                                "Missing upload stream parameter {} for hub method '{}'.",
                                #s_idx,
                                #exposed_name
                            ),
                        )
                    })?;
                });
                call_args.push(quote! { #var_ident });
            } else if is_str_ref(ty) {
                let a_idx = wire_arg_index;
                wire_arg_index += 1;
                arg_extractions.push(quote! {
                    let #var_ident: ::std::string::String = __args_iter
                        .next()
                        .ok_or_else(|| {
                            ::dxn_signalr_server::ServerError::InvalidArguments(
                                ::std::format!(
                                    "Missing argument {} for hub method '{}'.",
                                    #a_idx,
                                    #exposed_name
                                ),
                            )
                        })?
                        .decode::<::std::string::String>()?;
                });
                call_args.push(quote! { #var_ident.as_str() });
            } else if is_byte_slice_ref(ty) {
                let a_idx = wire_arg_index;
                wire_arg_index += 1;
                arg_extractions.push(quote! {
                    let #var_ident: ::std::vec::Vec<u8> = match __args_iter.next().ok_or_else(|| {
                        ::dxn_signalr_server::ServerError::InvalidArguments(
                            ::std::format!(
                                "Missing argument {} for hub method '{}'.",
                                #a_idx,
                                #exposed_name
                            ),
                        )
                    })? {
                        ::dxn_signalr_server::EncodedArg::Bytes(b) => b,
                        other => other.decode::<::std::vec::Vec<u8>>()?,
                    };
                });
                call_args.push(quote! { #var_ident.as_slice() });
            } else {
                let a_idx = wire_arg_index;
                wire_arg_index += 1;
                arg_extractions.push(quote! {
                    let #var_ident: #ty = __args_iter
                        .next()
                        .ok_or_else(|| {
                            ::dxn_signalr_server::ServerError::InvalidArguments(
                                ::std::format!(
                                    "Missing argument {} for hub method '{}'.",
                                    #a_idx,
                                    #exposed_name
                                ),
                            )
                        })?
                        .decode::<#ty>()?;
                });
                call_args.push(quote! { #var_ident });
            }
        }

        let is_async = method.sig.asyncness.is_some();
        let invocation_expr = if is_async {
            quote! { __hub.#fn_ident(#(#call_args),*).await }
        } else {
            quote! { __hub.#fn_ident(#(#call_args),*) }
        };

        let expected_wire_args = wire_arg_index;
        let check_extra_args = quote! {
            if __args.len() != #expected_wire_args {
                return ::core::result::Result::Err(
                    ::dxn_signalr_server::ServerError::InvalidArguments(
                        ::std::format!(
                            "Hub method '{}' expects {} argument(s), received {}.",
                            #exposed_name,
                            #expected_wire_args,
                            __args.len()
                        ),
                    ),
                );
            }
        };

        // Determine unary vs server-stream and return wrapping.
        let (is_stream_method, return_conversion) = match &method.sig.output {
            ReturnType::Default => (
                false,
                quote! {
                    let _ = #invocation_expr;
                    ::core::result::Result::Ok(::core::option::Option::None)
                },
            ),
            ReturnType::Type(_, ret_ty) => {
                if is_server_stream_type(ret_ty) {
                    (
                        true,
                        quote! {
                            let __stream = #invocation_expr;
                            ::core::result::Result::Ok(__stream)
                        },
                    )
                } else if let Some(ok_ty) = extract_result_ok_type(ret_ty) {
                    if is_server_stream_type(ok_ty) {
                        (true, quote! { #invocation_expr })
                    } else if is_unit_type(ok_ty) {
                        (
                            false,
                            quote! {
                                let () = #invocation_expr?;
                                ::core::result::Result::Ok(::core::option::Option::None)
                            },
                        )
                    } else {
                        (
                            false,
                            quote! {
                                let __val = #invocation_expr?;
                                let __encoded = ::dxn_signalr_server::EncodedArg::from_serialize(&__val)?;
                                ::core::result::Result::Ok(::core::option::Option::Some(__encoded))
                            },
                        )
                    }
                } else if is_unit_type(ret_ty) {
                    (
                        false,
                        quote! {
                            let _ = #invocation_expr;
                            ::core::result::Result::Ok(::core::option::Option::None)
                        },
                    )
                } else {
                    (
                        false,
                        quote! {
                            let __val = #invocation_expr;
                            let __encoded = ::dxn_signalr_server::EncodedArg::from_serialize(&__val)?;
                            ::core::result::Result::Ok(::core::option::Option::Some(__encoded))
                        },
                    )
                }
            }
        };

        let descriptor_ctor = if is_stream_method {
            quote! {
                let mut __desc = ::dxn_signalr_server::HubMethodDescriptor::server_stream(
                    #exposed_name,
                    ::std::vec![#(#auth_exprs),*],
                    ::std::sync::Arc::new(move |__ctx, __args, __streams| {
                        let __hub = ::std::sync::Arc::clone(&__hub_arc);
                        ::std::boxed::Box::pin(async move {
                            #check_extra_args
                            #[allow(unused_mut)]
                            let mut __args_iter = __args.into_iter();
                            #[allow(unused_mut)]
                            let mut __streams_iter = __streams.into_iter();
                            #(#arg_extractions)*
                            #return_conversion
                        })
                    }),
                );
                if #stream_param_count > 0 {
                    __desc = __desc.with_upload_streams(#stream_param_count);
                }
                __builder = __builder.descriptor(__desc)?;
            }
        } else {
            quote! {
                let mut __desc = ::dxn_signalr_server::HubMethodDescriptor::unary(
                    #exposed_name,
                    ::std::vec![#(#auth_exprs),*],
                    ::std::sync::Arc::new(move |__ctx, __args, __streams| {
                        let __hub = ::std::sync::Arc::clone(&__hub_arc);
                        ::std::boxed::Box::pin(async move {
                            #check_extra_args
                            #[allow(unused_mut)]
                            let mut __args_iter = __args.into_iter();
                            #[allow(unused_mut)]
                            let mut __streams_iter = __streams.into_iter();
                            #(#arg_extractions)*
                            #return_conversion
                        })
                    }),
                );
                if #stream_param_count > 0 {
                    __desc = __desc.with_upload_streams(#stream_param_count);
                }
                __builder = __builder.descriptor(__desc)?;
            }
        };

        registrations.push(quote! {
            {
                let __hub_arc = ::std::sync::Arc::clone(&hub);
                #descriptor_ctor
            }
        });
    }

    let expanded = quote! {
        #item_impl

        #[allow(dead_code)]
        impl #self_ty {
            /// Returns the wire method names discovered on this hub by `#[hub]`.
            pub fn discovered_hub_methods() -> &'static [&'static str] {
                &[#(#method_names),*]
            }

            /// Builds a complete [`::dxn_signalr_server::HubDescriptor`] dispatching every public
            /// instance method discovered by `#[hub]` onto `hub`.
            pub fn build_hub_descriptor(
                hub_name: impl ::core::convert::Into<::std::string::String>,
                hub: ::std::sync::Arc<Self>,
            ) -> ::core::result::Result<
                ::dxn_signalr_server::HubDescriptor,
                ::dxn_signalr_server::ServerError,
            >
            where
                Self: ::dxn_signalr_server::protocol::MaybeSendSync + 'static,
            {
                let mut __builder = ::dxn_signalr_server::HubBuilder::new(hub_name);
                let _ = &hub;
                #(#registrations)*
                ::core::result::Result::Ok(__builder.build())
            }
        }
    };
    TokenStream::from(expanded)
}

/// Overrides the wire method name of a hub method or typed client proxy method, matching
/// ASP.NET Core's `[HubMethodName("CustomName")]`.
#[proc_macro_attribute]
pub fn hub_method(attr: TokenStream, item: TokenStream) -> TokenStream {
    let _name = parse_macro_input!(attr as LitStr);
    item
}

/// Generates a strongly-typed SignalR client proxy for a trait, matching ASP.NET Core's
/// `TypedClientBuilder<T>` and `Hub<T>`.
///
/// For a trait `FooClient`, this generates `FooClientProxy` implementing both the trait and
/// `dxn_signalr_server::TypedClient`.
#[proc_macro_attribute]
pub fn hub_client(_attr: TokenStream, item: TokenStream) -> TokenStream {
    let mut item_trait = parse_macro_input!(item as ItemTrait);
    let vis = &item_trait.vis;
    let trait_ident = &item_trait.ident;
    let proxy_ident = format_ident!("{}Proxy", trait_ident);

    let mut method_impls = Vec::new();

    for trait_item in &mut item_trait.items {
        let TraitItem::Fn(method) = trait_item else {
            continue;
        };
        let mut wire_name = method.sig.ident.to_string();
        let mut attr_error: Option<syn::Error> = None;
        method.attrs.retain(|attr| {
            if attr.path().is_ident("hub_method") {
                match attr.parse_args::<LitStr>() {
                    Ok(lit) => wire_name = lit.value(),
                    Err(e) => attr_error = Some(e),
                }
                false
            } else {
                true
            }
        });
        if let Some(err) = attr_error {
            return err.to_compile_error().into();
        }

        let mut sig = method.sig.clone();
        let mut wire_arg_idents = Vec::new();
        let mut cancel_param: Option<(syn::Ident, bool)> = None;

        for (idx, input) in sig.inputs.iter_mut().enumerate() {
            let FnArg::Typed(pat_type) = input else {
                continue;
            };
            let ident = match &*pat_type.pat {
                Pat::Ident(pi) => pi.ident.clone(),
                _ => {
                    let synth = format_ident!("__param_{idx}");
                    *pat_type.pat = Pat::Ident(syn::PatIdent {
                        attrs: Vec::new(),
                        by_ref: None,
                        mutability: None,
                        ident: synth.clone(),
                        subpat: None,
                    });
                    synth
                }
            };
            let (is_ct, is_ref) = is_cancellation_token(&pat_type.ty);
            if is_ct {
                cancel_param = Some((ident, is_ref));
            } else {
                wire_arg_idents.push(ident);
            }
        }

        let ok_ty_opt = match &sig.output {
            ReturnType::Default => None,
            ReturnType::Type(_, ret_ty) => extract_result_ok_type(ret_ty).cloned(),
        };
        let is_unit_return = ok_ty_opt.as_ref().is_none_or(is_unit_type);

        let encode_args = quote! {
            let __args_res: ::core::result::Result<
                ::std::vec::Vec<::dxn_signalr_server::EncodedArg>,
                ::dxn_signalr_server::ServerError,
            > = (|| {
                #[allow(unused_mut)]
                let mut __args = ::std::vec::Vec::new();
                #(
                    __args.push(::dxn_signalr_server::EncodedArg::from_serialize(&#wire_arg_idents)?);
                )*
                ::core::result::Result::Ok(__args)
            })();
        };

        let cancel_prep = match &cancel_param {
            Some((cid, true)) => quote! {
                let __cancel: ::dxn_signalr_server::CancellationToken =
                    ::core::clone::Clone::clone(#cid);
            },
            Some((cid, false)) => quote! {
                let __cancel: ::dxn_signalr_server::CancellationToken = #cid;
            },
            None => quote! {},
        };

        let async_body = if is_unit_return {
            if cancel_param.is_some() {
                quote! {
                    ::std::boxed::Box::pin(async move {
                        let __args = __args_res?;
                        self.proxy
                            .send_core_with_cancellation(#wire_name, &__args, &__cancel)
                            .await
                    })
                }
            } else {
                quote! {
                    ::std::boxed::Box::pin(async move {
                        let __args = __args_res?;
                        self.proxy.send_core(#wire_name, &__args).await
                    })
                }
            }
        } else {
            let ok_ty = ok_ty_opt.expect("non-unit return has ok_ty");
            let invoke_call = if cancel_param.is_some() {
                quote! {
                    single
                        .invoke_core_with_cancellation(#wire_name, &__args, &__cancel)
                        .await?
                }
            } else {
                quote! {
                    single.invoke_core(#wire_name, &__args).await?
                }
            };
            quote! {
                ::std::boxed::Box::pin(async move {
                    let ::core::option::Option::Some(single) = &self.single_proxy else {
                        return ::core::result::Result::Err(
                            ::dxn_signalr_server::ServerError::InvalidOperation(
                                ::std::string::String::from(
                                    "Cannot invoke a client method expecting a return value on a multi-client proxy.",
                                ),
                            ),
                        );
                    };
                    let __args = __args_res?;
                    let __payload = #invoke_call;
                    __payload
                        .decode::<#ok_ty>()
                        .map_err(::dxn_signalr_server::ServerError::from)
                })
            }
        };

        method_impls.push(quote! {
            #sig {
                #encode_args
                #cancel_prep
                #async_body
            }
        });
    }

    let expanded = quote! {
        #item_trait

        /// Strongly-typed SignalR client proxy generated by `#[hub_client]`.
        #[derive(Clone)]
        #vis struct #proxy_ident {
            proxy: ::std::sync::Arc<dyn ::dxn_signalr_server::ClientProxy>,
            single_proxy: ::core::option::Option<::std::sync::Arc<dyn ::dxn_signalr_server::SingleClientProxy>>,
        }

        impl #proxy_ident {
            /// Wraps a multi-client or single-client proxy.
            pub fn new(proxy: ::std::sync::Arc<dyn ::dxn_signalr_server::ClientProxy>) -> Self {
                Self {
                    proxy,
                    single_proxy: ::core::option::Option::None,
                }
            }

            /// Wraps a single-client proxy capable of `invoke` (client return values).
            pub fn from_single(proxy: ::std::sync::Arc<dyn ::dxn_signalr_server::SingleClientProxy>) -> Self {
                let as_client: ::std::sync::Arc<dyn ::dxn_signalr_server::ClientProxy> =
                    proxy.as_client_proxy();
                Self {
                    proxy: as_client,
                    single_proxy: ::core::option::Option::Some(proxy),
                }
            }

            /// Accesses the underlying [`::dxn_signalr_server::ClientProxy`].
            pub fn inner_proxy(&self) -> &::std::sync::Arc<dyn ::dxn_signalr_server::ClientProxy> {
                &self.proxy
            }

            /// Accesses the underlying [`::dxn_signalr_server::SingleClientProxy`], if any.
            pub fn inner_single_proxy(
                &self,
            ) -> ::core::option::Option<&::std::sync::Arc<dyn ::dxn_signalr_server::SingleClientProxy>> {
                self.single_proxy.as_ref()
            }
        }

        impl ::dxn_signalr_server::TypedClient for #proxy_ident {
            fn from_client_proxy(proxy: ::std::sync::Arc<dyn ::dxn_signalr_server::ClientProxy>) -> Self {
                Self::new(proxy)
            }

            fn from_single_client_proxy(
                proxy: ::std::sync::Arc<dyn ::dxn_signalr_server::SingleClientProxy>,
            ) -> Self {
                Self::from_single(proxy)
            }
        }

        impl #trait_ident for #proxy_ident {
            #(#method_impls)*
        }
    };

    TokenStream::from(expanded)
}
