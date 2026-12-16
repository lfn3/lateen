use proc_macro::TokenStream;
use proc_macro2::TokenStream as TokenStream2;
use quote::{format_ident, quote};
use syn::{
    FnArg, GenericArgument, Ident, ItemTrait, PathArguments, PathSegment, ReturnType, TraitItem,
    TraitItemFn, Type, ext::IdentExt, parse_macro_input,
};

/// Derives an RPC client and server dispatcher from a trait definition.
///
/// The trait itself becomes the **handler trait** (implement it server-side).
/// The macro also generates:
/// - `XxxRequest` — an enum with one variant per method, holding its argument
/// - `XxxResponse` — an enum with one variant per method, holding its reply
/// - `XxxClient<T: Transport>` — call service methods over any transport
/// - `XxxDispatcher<H: Xxx>` — routes incoming requests to a handler impl
///
/// Each variant is named after its method in UpperCamelCase, so two methods
/// that would share one, such as `get_all` and `getAll`, are rejected.
///
/// Methods are sent by their variant's position, so reordering them changes
/// the wire format; renaming one does not.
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
/// The request argument, `T` and `E` must implement
/// `serde::Serialize + serde::de::DeserializeOwned`.
///
/// Return types are recognised by how they are written: a `Result` must be
/// written with both type arguments, and only `!` and `Infallible` (by any
/// path) count as an error that cannot happen.
///
/// Methods may be `async fn` or plain `fn`. A plain `fn` is called
/// synchronously by the dispatcher.
///
/// Each client method returns an `rpc::Call`. Awaiting it calls the method;
/// `.fire_and_forget()` sends it with no reply wanted instead.
///
/// # Example
/// ```rust,ignore
/// #[rpc]
/// pub trait PingService {
///     async fn ping(&self, req: PingMessage) -> Result<PingResponse, PingError>;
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
    /// This method's variant in the request and response enums.
    variant: Ident,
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
}

impl Returns<'_> {
    /// The type the client decodes a successful reply as.
    fn ok_type(&self) -> TokenStream2 {
        match self {
            Self::Fallible { ok, .. } | Self::InfallibleResult { ok, .. } => quote! { #ok },
            Self::Plain { ok } => ok.clone(),
        }
    }

    /// The `E` in the client's `CallError<E>`.
    fn err_type(&self) -> TokenStream2 {
        match self {
            Self::Fallible { err, .. } => quote! { #err },
            Self::InfallibleResult { .. } | Self::Plain { .. } => quote! { ! },
        }
    }

    /// What the response variant holds: the whole `Result` for a method that
    /// can fail, otherwise the value.
    fn reply_type(&self) -> TokenStream2 {
        match self {
            Self::Fallible { ok, err } => quote! { ::std::result::Result<#ok, #err> },
            Self::InfallibleResult { .. } | Self::Plain { .. } => self.ok_type(),
        }
    }
}

/// `snake_case` (or `r#raw`) to `UpperCamelCase`, or an error if that is not
/// a usable identifier.
fn variant_name(method: &Ident) -> syn::Result<Ident> {
    let name: String = method
        .unraw()
        .to_string()
        .split('_')
        .flat_map(|word| {
            let mut chars = word.chars();
            chars
                .next()
                .map(|first| first.to_uppercase().chain(chars))
                .into_iter()
                .flatten()
        })
        .collect();
    // `self_` gives the keyword `Self`, and `_1` or `__` give no identifier.
    let mut variant: Ident = syn::parse_str(&name).map_err(|_| {
        syn::Error::new_spanned(
            method,
            format!("`{method}` gives no usable request variant name (got `{name}`); rename it"),
        )
    })?;
    variant.set_span(method.span());
    Ok(variant)
}

fn collect_methods(input: &ItemTrait) -> syn::Result<Vec<MethodInfo<'_>>> {
    let mut methods: Vec<MethodInfo<'_>> = Vec::new();
    for item in &input.items {
        let TraitItem::Fn(func) = item else { continue };

        let variant = variant_name(&func.sig.ident)?;
        if let Some(other) = methods.iter().find(|m| m.variant == variant) {
            return Err(syn::Error::new_spanned(
                &func.sig.ident,
                format!(
                    "`{}` and `{}` would both be the request variant `{variant}`; rename one",
                    other.func.sig.ident, func.sig.ident
                ),
            ));
        }

        let req_type = func.sig.inputs.iter().find_map(|arg| match arg {
            FnArg::Typed(pt) => Some(pt.ty.as_ref()),
            FnArg::Receiver(_) => None,
        });

        let returns = match &func.sig.output {
            ReturnType::Type(_, ty) => classify_return_type(ty)?,
            ReturnType::Default => Returns::Plain { ok: quote! { () } },
        };

        methods.push(MethodInfo {
            func,
            name_str: func.sig.ident.unraw().to_string(),
            variant,
            req_type,
            returns,
        });
    }
    Ok(methods)
}

// Rewrite `async fn foo(&self, ...) -> T` as
// `fn foo(&self, ...) -> impl Future<Output = T> + Send`
// so the generated BoxFuture dispatcher compiles on a multithreaded runtime.
// Plain (non-async) methods are kept as written; the dispatcher calls them
// without awaiting.
fn rewrite_handler_item(item: &TraitItem) -> TokenStream2 {
    let TraitItem::Fn(func) = item else {
        return quote! { #item };
    };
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

    let request_ident = format_ident!("{}Request", trait_ident);
    let response_ident = format_ident!("{}Response", trait_ident);
    let names = Names {
        trait_ident,
        request: &request_ident,
        response: &response_ident,
    };

    let methods = collect_methods(&input)?;
    let client_methods = methods.iter().map(|m| gen_client_method(m, &names));
    let dispatch_arms = methods.iter().map(|m| gen_dispatch_arm(m, &names));
    let request_variants = methods.iter().map(|m| {
        let variant = &m.variant;
        match m.req_type {
            Some(req_ty) => quote! { #variant(#req_ty) },
            None => quote! { #variant },
        }
    });
    let response_variants = methods.iter().map(|m| {
        let variant = &m.variant;
        let reply_ty = m.returns.reply_type();
        quote! { #variant(#reply_ty) }
    });
    let method_names = methods.iter().map(|m| {
        let variant = &m.variant;
        let name = &m.name_str;
        let pattern = match m.req_type {
            Some(_) => quote! { Self::#variant(_) },
            None => quote! { Self::#variant },
        };
        quote! { #pattern => #name }
    });
    let request_doc = format!("A call to one of [`{trait_ident}`]'s methods.");
    let response_doc = format!("The reply to a [`{request_ident}`].");

    Ok(quote! {
        // Postcard encodes the variant index, so the methods' order is part of
        // the wire format.
        #[doc = #request_doc]
        #[derive(::rpc::__private::serde::Serialize, ::rpc::__private::serde::Deserialize)]
        #[serde(crate = "::rpc::__private::serde")]
        #vis enum #request_ident {
            #(#request_variants,)*
        }

        #[doc = #response_doc]
        #[derive(::rpc::__private::serde::Serialize, ::rpc::__private::serde::Deserialize)]
        #[serde(crate = "::rpc::__private::serde")]
        #vis enum #response_ident {
            #(#response_variants,)*
        }

        impl ::rpc::ServiceRequest for #request_ident {
            const SERVICE: &'static str = #service_name_lit;
            type Response = #response_ident;

            fn method(&self) -> &'static str {
                match *self {
                    #(#method_names,)*
                }
            }
        }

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
            type Request = #request_ident;

            fn dispatch(
                &self,
                req: #request_ident,
            ) -> ::rpc::BoxFuture<'_, ::rpc::Reply<#request_ident>> {
                // Admitted at once, so requests run concurrently. The reply
                // outlives `self`, so it holds its own handle to the handler.
                let handler = ::std::sync::Arc::clone(&self.handler);
                let reply: ::rpc::Reply<#request_ident> = ::std::boxed::Box::pin(async move {
                    let handler: &H = &handler;
                    match req {
                        #(#dispatch_arms,)*
                    }
                });
                ::std::boxed::Box::pin(::std::future::ready(reply))
            }
        }
    })
}

/// The generated types each method's code refers to.
struct Names<'a> {
    trait_ident: &'a Ident,
    request: &'a Ident,
    response: &'a Ident,
}

fn gen_client_method(m: &MethodInfo<'_>, names: &Names<'_>) -> TokenStream2 {
    let method_ident = &m.func.sig.ident;
    let method_lit = &m.name_str;
    let variant = &m.variant;
    let Names {
        request, response, ..
    } = names;
    let resp_ty = m.returns.ok_type();
    let err_ty = m.returns.err_type();

    let (param, req) = match m.req_type {
        Some(req_ty) => (quote! { req: #req_ty }, quote! { #request::#variant(req) }),
        None => (quote! {}, quote! { #request::#variant }),
    };

    let reply = match m.returns {
        Returns::Fallible { .. } => quote! { reply.map_err(::rpc::CallError::Service) },
        Returns::InfallibleResult { .. } | Returns::Plain { .. } => {
            quote! { ::std::result::Result::Ok(reply) }
        }
    };
    let mismatch = format!("the server did not answer `{method_lit}` with its reply");

    quote! {
        pub fn #method_ident(
            &self,
            #param
        ) -> ::rpc::Call<'_, T, #request, #resp_ty, #err_ty> {
            ::rpc::Call::new(&self.transport, #req, |reply| match reply {
                #response::#variant(reply) => #reply,
                #[allow(unreachable_patterns)]
                _ => ::std::result::Result::Err(
                    ::rpc::CallError::Protocol(::std::string::String::from(#mismatch)),
                ),
            })
        }
    }
}

fn gen_dispatch_arm(m: &MethodInfo<'_>, names: &Names<'_>) -> TokenStream2 {
    let method_ident = &m.func.sig.ident;
    let variant = &m.variant;
    let Names {
        trait_ident,
        request,
        response,
    } = names;
    // Synchronous handler methods return their value directly; only async
    // ones produce a future to await.
    let await_ = m.func.sig.asyncness.map(|_| quote! { .await });
    // Call through the handler trait rather than with method syntax: method
    // syntax would pick any same-named method that a trait in scope at the
    // `#[rpc]` site implements for `H` or `&H`, ahead of the handler's own.
    let method_path = quote! { <H as #trait_ident>::#method_ident };

    let (pattern, call) = match m.req_type {
        Some(_) => (
            quote! { #request::#variant(req) },
            quote! { #method_path(handler, req) #await_ },
        ),
        None => (
            quote! { #request::#variant },
            quote! { #method_path(handler) #await_ },
        ),
    };

    let reply = match &m.returns {
        Returns::Fallible { .. } | Returns::Plain { .. } => quote! { #call },
        Returns::InfallibleResult { ret, .. } => quote! {{
            let ::std::result::Result::Ok(reply): #ret = #call;
            reply
        }},
    };

    quote! { #pattern => #response::#variant(#reply) }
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

#[cfg(test)]
mod tests {
    use super::*;

    fn variant(method: &str) -> String {
        variant_name(&syn::parse_str::<Ident>(method).unwrap())
            .unwrap()
            .to_string()
    }

    #[test]
    fn variant_names_are_upper_camel_case() {
        assert_eq!(variant("get"), "Get");
        assert_eq!(variant("add_later"), "AddLater");
        assert_eq!(variant("r#type"), "Type");
        assert_eq!(variant("_private"), "Private");
    }

    #[test]
    fn methods_without_a_usable_variant_name_are_rejected() {
        for method in ["self_", "_1", "__"] {
            let ident = syn::parse_str::<Ident>(method).unwrap();
            let err = variant_name(&ident).unwrap_err().to_string();
            assert!(
                err.contains(&format!("`{method}` gives no usable request variant name")),
                "{method}: got {err:?}"
            );
        }
    }

    #[test]
    fn methods_sharing_a_variant_are_rejected() {
        let input: ItemTrait = syn::parse_quote! {
            pub trait Clash {
                fn get_all(&self) -> u32;
                fn getAll(&self) -> u32;
            }
        };
        let err = expand_rpc(input).unwrap_err().to_string();
        assert!(err.contains("`get_all` and `getAll`"), "got {err:?}");
    }
}
