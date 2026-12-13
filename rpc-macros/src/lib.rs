use proc_macro::TokenStream;
use proc_macro2::TokenStream as TokenStream2;
use quote::{format_ident, quote};
use syn::{
    Attribute, FnArg, GenericArgument, ItemTrait, Meta, PathArguments, PathSegment, ReturnType,
    TraitItem, TraitItemFn, Type, parse_macro_input,
};

/// Derives an RPC client and server dispatcher from a trait definition.
///
/// The trait itself becomes the **handler trait** (implement it server-side).
/// The macro also generates:
/// - `XxxClient<T: Transport>` — call service methods over any transport
/// - `XxxDispatcher<H: Xxx>` — routes incoming requests to a handler impl
///
/// # Method signature requirements
/// Each method must take `&self` plus at most one request argument, and return
/// one of:
/// - `Result<T, E>`: the handler's `Err(E)` reaches the client as
///   `CallError::Service(E)`.
/// - `Result<T, !>` or `Result<T, Infallible>`: the handler cannot fail, so
///   the client returns `Result<T, CallError<!>>`.
/// - Any other type `T`, including `()` or no return type at all: treated like
///   `Result<T, !>`.
///
/// A method marked `#[fire_and_forget]` gets no reply: the client returns
/// `Result<(), TransportError>` once the request is sent, and the server runs
/// the handler and sends nothing back. It must return nothing (or `()`).
///
/// The request argument, `T` and `E` must implement
/// `serde::Serialize + serde::de::DeserializeOwned`.
///
/// Return types are recognised by how they are written: a `Result` must be
/// written with both type arguments, and only `!` and `Infallible` (by any
/// path) count as an error that cannot happen.
///
/// Methods may be `async fn` or plain `fn`. A plain `fn` is called
/// synchronously by the dispatcher; the client method is `async` either way.
///
/// # Example
/// ```rust,ignore
/// #[rpc]
/// pub trait PingService {
///     async fn ping(&self, req: PingMessage) -> Result<PingResponse, PingError>;
///     #[fire_and_forget]
///     async fn log(&self, line: String);
/// }
/// ```
#[proc_macro_attribute]
pub fn rpc(_attr: TokenStream, item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as ItemTrait);
    match expand_rpc(input) {
        Ok(ts) => ts.into(),
        Err(e) => e.to_compile_error().into(),
    }
}

struct MethodInfo<'a> {
    func: &'a TraitItemFn,
    name_str: String,
    req_type: Option<&'a Type>,
    returns: Returns<'a>,
}

/// What a method's declared return type means on the wire.
enum Returns<'a> {
    /// `Result<T, E>`: the handler can fail with `E`.
    Fallible { ok: &'a Type, err: &'a Type },
    /// `Result<T, !>` or `Result<T, Infallible>`: written as a `Result`, but
    /// the handler cannot fail. `ret` is the type as the user wrote it.
    InfallibleResult { ok: &'a Type, ret: &'a Type },
    /// Any other `T`, including `()` or no return type. The handler cannot
    /// fail.
    Plain { ok: TokenStream2 },
    /// `#[fire_and_forget]`: the handler gets no reply.
    FireAndForget,
}

impl Returns<'_> {
    /// The type the client decodes a successful reply as.
    fn ok_type(&self) -> TokenStream2 {
        match self {
            Self::Fallible { ok, .. } | Self::InfallibleResult { ok, .. } => quote! { #ok },
            Self::Plain { ok } => ok.clone(),
            Self::FireAndForget => quote! { () },
        }
    }

    /// The `E` in the client's `CallError<E>`.
    fn err_type(&self) -> TokenStream2 {
        match self {
            Self::Fallible { err, .. } => quote! { #err },
            Self::InfallibleResult { .. } | Self::Plain { .. } | Self::FireAndForget => {
                quote! { ! }
            }
        }
    }
}

fn collect_methods(input: &ItemTrait) -> syn::Result<Vec<MethodInfo<'_>>> {
    let mut methods = Vec::new();
    for item in &input.items {
        let TraitItem::Fn(func) = item else { continue };

        let req_type = func.sig.inputs.iter().find_map(|arg| match arg {
            FnArg::Typed(pt) => Some(pt.ty.as_ref()),
            FnArg::Receiver(_) => None,
        });

        let returns = match fire_and_forget_attr(func) {
            Some(attr) => check_fire_and_forget(attr, &func.sig.output)?,
            None => match &func.sig.output {
                ReturnType::Type(_, ty) => classify_return_type(ty)?,
                ReturnType::Default => Returns::Plain { ok: quote! { () } },
            },
        };

        methods.push(MethodInfo {
            func,
            name_str: func.sig.ident.to_string(),
            req_type,
            returns,
        });
    }
    Ok(methods)
}

fn fire_and_forget_attr(func: &TraitItemFn) -> Option<&Attribute> {
    func.attrs
        .iter()
        .find(|attr| attr.path().is_ident("fire_and_forget"))
}

/// A fire-and-forget method's value would be thrown away, so it may only
/// return `()`.
fn check_fire_and_forget<'a>(attr: &Attribute, output: &ReturnType) -> syn::Result<Returns<'a>> {
    if !matches!(attr.meta, Meta::Path(_)) {
        return Err(syn::Error::new_spanned(
            attr,
            "#[fire_and_forget] takes no arguments",
        ));
    }
    match output {
        ReturnType::Default => Ok(Returns::FireAndForget),
        ReturnType::Type(_, ty) if matches!(&**ty, Type::Tuple(t) if t.elems.is_empty()) => {
            Ok(Returns::FireAndForget)
        }
        ReturnType::Type(_, ty) => Err(syn::Error::new_spanned(
            ty,
            "a #[fire_and_forget] method gets no reply, so it must not return a value",
        )),
    }
}

// Rewrite `async fn foo(&self, ...) -> T` as
// `fn foo(&self, ...) -> impl Future<Output = T> + Send`
// so the generated BoxFuture dispatcher compiles on a multithreaded runtime.
// Plain (non-async) methods are kept as written; the dispatcher calls them
// without awaiting. `#[fire_and_forget]` is ours, so it is removed.
fn rewrite_handler_item(item: &TraitItem) -> TokenStream2 {
    let TraitItem::Fn(func) = item else {
        return quote! { #item };
    };
    let mut func = func.clone();
    func.attrs
        .retain(|attr| !attr.path().is_ident("fire_and_forget"));
    if func.sig.asyncness.is_none() {
        return quote! { #func };
    }

    let attrs = &func.attrs;
    let ident = &func.sig.ident;
    let generics = &func.sig.generics;
    let where_clause = &func.sig.generics.where_clause;
    let inputs = &func.sig.inputs;

    let orig_ret = match &func.sig.output {
        ReturnType::Type(_, ty) => quote! { #ty },
        ReturnType::Default => quote! { () },
    };

    let body_or_semi = match &func.default {
        Some(body) => quote! { #body },
        None => quote! { ; },
    };

    quote! {
        #(#attrs)*
        fn #ident #generics(#inputs)
            -> impl ::std::future::Future<Output = #orig_ret> + ::std::marker::Send
        #where_clause
        #body_or_semi
    }
}

fn expand_rpc(input: ItemTrait) -> syn::Result<TokenStream2> {
    let trait_ident = &input.ident;
    let client_ident = format_ident!("{}Client", trait_ident);
    let dispatcher_ident = format_ident!("{}Dispatcher", trait_ident);
    let service_name_lit = trait_ident.to_string();

    let vis = &input.vis;
    let attrs = &input.attrs;
    let generics = &input.generics;

    let handler_items: Vec<TokenStream2> = input.items.iter().map(rewrite_handler_item).collect();

    let methods = collect_methods(&input)?;
    let client_methods = methods
        .iter()
        .map(|m| gen_client_method(m, &service_name_lit));
    let dispatch_arms = methods.iter().map(|m| gen_dispatch_arm(m, trait_ident));

    Ok(quote! {
        // Handler trait — user implements this for the server side.
        // async fn methods are rewritten to fn -> impl Future + Send so the
        // BoxFuture dispatcher can be sent across threads.
        #(#attrs)*
        #vis trait #trait_ident #generics: ::std::marker::Send + ::std::marker::Sync + 'static {
            #(#handler_items)*
        }

        // Generated client — wraps any Transport and exposes typed methods.
        #vis struct #client_ident<T: ::rpc::Transport> {
            transport: T,
        }

        impl<T: ::rpc::Transport> Clone for #client_ident<T> {
            fn clone(&self) -> Self {
                Self { transport: self.transport.clone() }
            }
        }

        impl<T: ::rpc::Transport> #client_ident<T> {
            pub fn new(transport: T) -> Self {
                Self { transport }
            }

            #(#client_methods)*
        }

        // Generated dispatcher — routes raw frames to a handler impl.
        #vis struct #dispatcher_ident<H: #trait_ident> {
            handler: ::std::sync::Arc<H>,
        }

        impl<H: #trait_ident> #dispatcher_ident<H> {
            pub fn new(handler: H) -> Self {
                Self { handler: ::std::sync::Arc::new(handler) }
            }
        }

        impl<H: #trait_ident> ::rpc::ServiceDispatcher for #dispatcher_ident<H> {
            fn service_name(&self) -> &'static str {
                #service_name_lit
            }

            // Admission only decodes the request, so calls run concurrently.
            fn dispatch<'__a>(
                &'__a self,
                method: &'__a str,
                payload: &'__a [u8],
            ) -> ::rpc::BoxFuture<'__a, ::rpc::Reply> {
                let reply: ::rpc::Reply = match method {
                    #(#dispatch_arms,)*
                    unknown => ::rpc::codec::reply_now(::rpc::WireResponse::ProtocolError(
                        ::std::format!("unknown method: {}", unknown)
                    )),
                };
                ::std::boxed::Box::pin(::std::future::ready(reply))
            }
        }
    })
}

fn gen_client_method(m: &MethodInfo<'_>, service_name: &str) -> TokenStream2 {
    let method_ident = &m.func.sig.ident;
    let method_lit = &m.name_str;
    let resp_ty = m.returns.ok_type();
    let err_ty = m.returns.err_type();

    // A method without an argument sends `()`, which encodes to an empty
    // payload.
    let (param, req) = match m.req_type {
        Some(req_ty) => (quote! { req: #req_ty }, quote! { req }),
        None => (quote! {}, quote! { () }),
    };

    let call = match m.returns {
        Returns::Fallible { .. } => quote! { ::rpc::codec::call },
        Returns::InfallibleResult { .. } | Returns::Plain { .. } => {
            quote! { ::rpc::codec::call_infallible }
        }
        Returns::FireAndForget => {
            return quote! {
                pub async fn #method_ident(
                    &self,
                    #param
                ) -> ::std::result::Result<(), ::rpc::TransportError> {
                    ::rpc::codec::fire_and_forget(
                        &self.transport, #service_name, #method_lit, #req
                    ).await
                }
            };
        }
    };

    quote! {
        pub async fn #method_ident(
            &self,
            #param
        ) -> ::std::result::Result<#resp_ty, ::rpc::CallError<#err_ty>> {
            #call(&self.transport, #service_name, #method_lit, #req).await
        }
    }
}

fn gen_dispatch_arm(m: &MethodInfo<'_>, trait_ident: &syn::Ident) -> TokenStream2 {
    let method_ident = &m.func.sig.ident;
    let method_lit = &m.name_str;
    // Synchronous handler methods return their value directly; only async
    // ones produce a future to await.
    let await_ = m.func.sig.asyncness.map(|_| quote! { .await });
    // Call through the handler trait rather than with method syntax on the
    // `Arc<H>`: method syntax would pick any same-named method that `Arc`
    // itself has (`clone`, `as_ref`) or that a trait in scope at the
    // `#[rpc]` site implements for `Arc<H>`, ahead of the handler's own.
    let method_path = quote! { <H as #trait_ident>::#method_ident };

    let (args, call) = match m.req_type {
        Some(_) => (
            quote! { req },
            quote! { #method_path(&*handler, req) #await_ },
        ),
        None => (quote! { () }, quote! { #method_path(&*handler) #await_ }),
    };
    let req_ty = match m.req_type {
        Some(req_ty) => quote! { #req_ty },
        None => quote! { () },
    };

    let respond = match &m.returns {
        Returns::Fallible { ok: ok_ty, err } => quote! {
            let result: ::std::result::Result<#ok_ty, #err> = #call;
            ::std::option::Option::Some(::rpc::codec::respond(&result))
        },
        Returns::InfallibleResult { ret, .. } => quote! {
            let ::std::result::Result::Ok(resp): #ret = #call;
            ::std::option::Option::Some(::rpc::codec::respond_ok(&resp))
        },
        Returns::Plain { ok: ok_ty } => quote! {
            let resp: #ok_ty = #call;
            ::std::option::Option::Some(::rpc::codec::respond_ok(&resp))
        },
        Returns::FireAndForget => quote! {
            let () = #call;
            ::std::option::Option::None
        },
    };

    quote! {
        #method_lit => match ::rpc::codec::decode_request::<#req_ty>(payload) {
            ::std::result::Result::Ok(#args) => {
                let handler = ::std::sync::Arc::clone(&self.handler);
                ::std::boxed::Box::pin(async move { #respond })
            }
            ::std::result::Result::Err(response) => ::rpc::codec::reply_now(response),
        }
    }
}

fn classify_return_type(ty: &Type) -> syn::Result<Returns<'_>> {
    let Some(seg) = result_segment(ty) else {
        return Ok(Returns::Plain { ok: quote! { #ty } });
    };

    let PathArguments::AngleBracketed(ab) = &seg.arguments else {
        return Err(syn::Error::new_spanned(
            ty,
            "Result must have angle-bracketed arguments",
        ));
    };

    let type_args: Vec<&Type> = ab
        .args
        .iter()
        .filter_map(|a| match a {
            GenericArgument::Type(t) => Some(t),
            _ => None,
        })
        .collect();

    match type_args.as_slice() {
        [ok, err] if is_uninhabited(err) => Ok(Returns::InfallibleResult { ok, ret: ty }),
        [ok, err] => Ok(Returns::Fallible { ok, err }),
        _ => Err(syn::Error::new_spanned(
            ty,
            "#[rpc] needs both type arguments of Result written out, as \
             Result<T, E>, to tell what the method can return",
        )),
    }
}

/// The last path segment of `ty` if it is named `Result`.
fn result_segment(ty: &Type) -> Option<&PathSegment> {
    let Type::Path(tp) = ty else { return None };
    if tp.qself.is_some() {
        return None;
    }
    tp.path.segments.last().filter(|s| s.ident == "Result")
}

/// Whether `ty` is written as a type with no values: `!` or `Infallible`.
fn is_uninhabited(ty: &Type) -> bool {
    match ty {
        Type::Never(_) => true,
        Type::Paren(p) => is_uninhabited(&p.elem),
        Type::Group(g) => is_uninhabited(&g.elem),
        Type::Path(tp) => {
            tp.qself.is_none()
                && tp
                    .path
                    .segments
                    .last()
                    .is_some_and(|s| s.ident == "Infallible" && s.arguments.is_none())
        }
        _ => false,
    }
}
