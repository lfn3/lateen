mod borrow;
mod flat;
#[cfg(test)]
mod property_tests;

use proc_macro::TokenStream;
use proc_macro2::TokenStream as TokenStream2;
use quote::{format_ident, quote};
use syn::{
    DeriveInput, FnArg, GenericArgument, Ident, ItemTrait, PathArguments, PathSegment, ReturnType,
    TraitItem, TraitItemFn, Type, ext::IdentExt, parse_macro_input,
};

/// Derives an RPC client and server dispatcher from a trait definition.
///
/// The trait itself becomes the **handler trait** (implement it server-side).
/// The macro also generates:
/// - `XxxRequest` — an enum with one variant per method, holding its argument
/// - `XxxResponse` — an enum with one variant per method, holding its reply
/// - `XxxClient<T>` — call service methods over any `T` that is
///   `lateen::Calls<XxxRequest>`: a transport, or a sender for this service alone
/// - `XxxDispatcher<H: Xxx>` — routes incoming requests to a handler impl;
///   `new(handler)` takes the handler, and `from_arc(Arc<H>)` shares one
/// - `xxx_methods` — a module with one type per method, named after its
///   variant, which names the method in the `lateen::Call` its client returns
///   and in the `lateen::Received` that `in_place` returns
///
/// Nothing is derived on the message types, and none of the generated code
/// names a wire format.
///
/// # Portable and local services
///
/// `#[rpc]` makes a **portable** service: it runs over any transport whose
/// format carries its types. Its client needs each method's argument, `T`
/// and `E` to implement `lateen::Carry` for the transport's format; with
/// `Postcard`, that is any type that implements serde's `Serialize` and
/// `DeserializeOwned`.
///
/// `#[rpc(local)]` makes a **local** service, which runs only in-process, over
/// a transport whose format is `lateen::Direct`. Its types can be anything
/// `Send + 'static`, such as channels or `Arc`s. Using it with a transport
/// that leaves the process is a compile error.
///
/// Each variant is named after its method in UpperCamelCase, so two methods
/// that would share one, such as `get_all` and `getAll`, are rejected.
///
/// Methods are sent by their position in the trait, so reordering them
/// changes the wire format; renaming one does not.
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
/// For a portable service, the request argument, `T` and `E` must carry the
/// transport's format (see above).
///
/// The argument may borrow from the frame it is read from: `Order<'_>`,
/// `&str`, or a type naming a lifetime declared on the method. Write a
/// borrowed type's lifetime, even as `'_`. The generated request enum then
/// has a lifetime, `XxxRequest<'a>`, and the handler can hold the argument
/// across `.await`. A local service's arguments can't borrow.
///
/// `T` may borrow the same way: on the server from `&self` or the argument,
/// and on the client from the reply. The response enum then has a lifetime,
/// `XxxResponse<'a>`, and the client reads `T` with `in_place`, since
/// awaiting would copy it out. `T` must be covariant in its lifetime, as
/// references and the types `Flat` and serde derive are. `E` is owned, and
/// so is a local service's `T`.
///
/// Return types are recognised by how they are written: a `Result` must be
/// written with both type arguments, and only `!` and `Infallible` (by any
/// path) count as an error that cannot happen.
///
/// Methods may be `async fn` or plain `fn`. A plain `fn` is called
/// synchronously by the dispatcher.
///
/// # The trait itself
///
/// The handler trait keeps the trait's supertraits and `where` clause, and
/// adds `Send + Sync + 'static`, which its dispatcher needs. A supertrait's
/// methods are not part of the service: only the trait's own methods are
/// sent. The trait can't have generic parameters, since the generated types
/// name the service without them.
///
/// Each client method returns an `lateen::Call`. Awaiting it calls the method
/// and returns its result, if `T` borrows nothing. `.in_place().await` calls
/// it and returns an `lateen::Received`, which holds the reply and lends `T`
/// from `get`. `.fire_and_forget()` sends it with no reply wanted instead.
///
/// # Example
/// ```rust,ignore
/// #[rpc]
/// pub trait PingService {
///     async fn ping(&self, req: PingMessage) -> Result<PingResponse, PingError>;
/// }
/// ```
#[proc_macro_attribute]
pub fn rpc(attr: TokenStream, item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as ItemTrait);
    match parse_kind(attr.into()).and_then(|kind| expand_rpc(input, kind)) {
        Ok(ts) => ts.into(),
        Err(e) => e.to_compile_error().into(),
    }
}

/// Implements `lateen::flat::Flat`, so the type can be sent with the `Flat`
/// format, in the [flat layout](https://docs.rs/lateen/latest/lateen/flat/index.html).
///
/// Every field must be `Flat` itself: a fixed-size type such as a number or
/// a `#[derive(lateen::Fixed)]` struct, a string or list (borrowed, owned or
/// `Cow`), an `Option`, a `Box`, a tuple, or another `Flat` type. A type
/// with a lifetime can have only one, which its borrowed fields share.
///
/// ```rust,ignore
/// #[derive(lateen::Flat)]
/// pub struct Order<'a> {
///     pub id: u64,
///     pub customer: &'a str,
///     pub lines: Vec<Line>,
/// }
/// ```
#[proc_macro_derive(Flat)]
pub fn derive_flat(item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as DeriveInput);
    flat::derive_flat(input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Implements `lateen::flat::Fixed`, and with it `lateen::flat::Flat`, for a type
/// with no variable-size data, so it can be sent with the `Fixed` or `Flat`
/// format and read in place as `&T`.
///
/// The type must also derive zerocopy's `TryFromBytes`, `IntoBytes`,
/// `Immutable` and `KnownLayout`, which need `#[repr(C)]` on a struct and a
/// primitive representation, such as `#[repr(u8)]`, on an enum, and refuse a
/// type with padding: add explicit padding fields where it would be. Every
/// field must be fixed-size: a number, `bool`, `char`, an array, or another
/// `Fixed` type.
///
/// ```rust,ignore
/// use zerocopy::{Immutable, IntoBytes, KnownLayout, TryFromBytes};
///
/// #[derive(TryFromBytes, IntoBytes, Immutable, KnownLayout, lateen::Fixed)]
/// #[repr(C)]
/// pub struct Tick {
///     pub instrument: u32,
///     pub qty: u32,
///     pub price: i64,
/// }
/// ```
#[proc_macro_derive(Fixed)]
pub fn derive_fixed(item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as DeriveInput);
    flat::derive_fixed(input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Where a service can run.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    /// `#[rpc]`: over any transport whose format carries its types.
    Portable,
    /// `#[rpc(local)]`: in-process only, over the `Direct` format.
    Local,
}

fn parse_kind(attr: TokenStream2) -> syn::Result<Kind> {
    if attr.is_empty() {
        return Ok(Kind::Portable);
    }
    let ident: Ident = syn::parse2(attr.clone())
        .map_err(|_| syn::Error::new_spanned(&attr, "expected `#[rpc]` or `#[rpc(local)]`"))?;
    if ident == "local" {
        Ok(Kind::Local)
    } else {
        Err(syn::Error::new_spanned(
            ident,
            "expected `#[rpc]` or `#[rpc(local)]`",
        ))
    }
}

struct MethodInfo<'a> {
    func: &'a TraitItemFn,
    name_str: String,
    /// This method's variant in the request and response enums.
    variant: Ident,
    req_type: Option<&'a Type>,
    /// The argument's type as the request enum holds it: borrowed lifetimes
    /// named `'__rpc`.
    req_enum_type: Option<Type>,
    /// The argument's type with borrowed lifetimes named `'__rpc_reply`, for
    /// bounds: an argument and a result of the same type then share one.
    arg_bound_type: Option<Type>,
    /// Whether the argument borrows from the frame it is read from.
    borrows: bool,
    returns: Returns<'a>,
    /// Whether the result borrows from the reply it is read from, or on the
    /// server from the handler or the request.
    reply_borrows: bool,
    /// The span of the result's type as written, for errors about it.
    ok_span: proc_macro2::Span,
}

/// What a method's declared return type means on the wire. Each `ok` is the
/// result's type as the response enum holds it: borrowed lifetimes named
/// `'__rpc_reply`.
enum Returns<'a> {
    /// `Result<T, E>`: the handler can fail with `E`.
    Fallible { ok: Type, err: &'a Type },
    /// `Result<T, !>` or `Result<T, Infallible>`: written as a `Result`, but
    /// the handler cannot fail. `ret` is the type as the user wrote it, with
    /// borrowed lifetimes left to inference.
    InfallibleResult { ok: Type, ret: Box<Type> },
    /// Any other `T`, including `()` or no return type. The handler cannot
    /// fail.
    Plain { ok: Type },
}

impl Returns<'_> {
    /// The type the client decodes a successful reply as.
    fn ok_type(&self) -> TokenStream2 {
        match self {
            Self::Fallible { ok, .. } | Self::InfallibleResult { ok, .. } | Self::Plain { ok } => {
                quote! { #ok }
            }
        }
    }

    /// The `E` in the client's `CallError<E>`.
    fn err_type(&self) -> TokenStream2 {
        match self {
            Self::Fallible { err, .. } => quote! { #err },
            Self::InfallibleResult { .. } | Self::Plain { .. } => quote! { ! },
        }
    }

    /// The error a method can fail with, if it can.
    fn err(&self) -> Option<&Type> {
        match self {
            Self::Fallible { err, .. } => Some(err),
            Self::InfallibleResult { .. } | Self::Plain { .. } => None,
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

        let declared: Vec<Ident> = func
            .sig
            .generics
            .lifetimes()
            .map(|param| param.lifetime.ident.clone())
            .collect();

        let (returns, reply_borrows, ok_span) = match &func.sig.output {
            ReturnType::Type(_, ty) => classify_return_type(ty, &declared)?,
            ReturnType::Default => (
                Returns::Plain {
                    ok: syn::parse_quote! { () },
                },
                false,
                func.sig.ident.span(),
            ),
        };
        if let Some(err) = returns.err()
            && borrow::rewrite(err, &declared).1
        {
            return Err(syn::Error::new_spanned(
                err,
                "a method's error is read owned, so it can't borrow; use an owned type",
            ));
        }
        let (req_enum_type, borrows) = match req_type {
            Some(ty) => {
                let (ty, borrows) = borrow::rewrite(ty, &declared);
                (Some(ty), borrows)
            }
            None => (None, false),
        };
        let arg_bound_type =
            req_type.map(|ty| borrow::rewrite_as(ty, &declared, borrow::REPLY_LIFETIME).0);

        methods.push(MethodInfo {
            func,
            name_str: func.sig.ident.unraw().to_string(),
            variant,
            req_type,
            req_enum_type,
            arg_bound_type,
            borrows,
            returns,
            reply_borrows,
            ok_span,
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

fn expand_rpc(input: ItemTrait, kind: Kind) -> syn::Result<TokenStream2> {
    let trait_ident = &input.ident;
    let client_ident = format_ident!("{}Client", trait_ident);
    let dispatcher_ident = format_ident!("{}Dispatcher", trait_ident);
    let service_name_lit = trait_ident.to_string();

    let vis = &input.vis;
    let attrs = &input.attrs;
    // The request and response enums, client and dispatcher name the trait
    // without parameters, so a generic service can't be expanded.
    if let Some(param) = input.generics.params.first() {
        return Err(syn::Error::new_spanned(
            param,
            "an `#[rpc]` trait can't have generic parameters; \
             name concrete types in its methods instead",
        ));
    }
    // Kept on the handler trait, alongside the bounds its dispatcher needs.
    let supertraits = input.supertraits.iter();
    let where_clause = &input.generics.where_clause;
    let unsafety = &input.unsafety;

    let handler_items: Vec<TokenStream2> = input.items.iter().map(rewrite_handler_item).collect();

    let request_ident = format_ident!("{}Request", trait_ident);
    let response_ident = format_ident!("{}Response", trait_ident);
    let names = Names {
        trait_ident,
        request: &request_ident,
        response: &response_ident,
    };

    let methods = collect_methods(&input)?;
    let borrows = methods.iter().any(|m| m.borrows);
    if let (Kind::Local, Some(m)) = (kind, methods.iter().find(|m| m.borrows)) {
        return Err(syn::Error::new_spanned(
            m.req_type,
            "a local service's arguments are moved to its handler, so they can't borrow; \
             use an owned type, or `#[rpc]`",
        ));
    }
    if let (Kind::Local, Some(m)) = (kind, methods.iter().find(|m| m.reply_borrows)) {
        return Err(syn::Error::new(
            m.ok_span,
            "a local service's replies are moved to the caller, so they can't borrow; \
             use an owned type, or `#[rpc]`",
        ));
    }
    let reply_borrows = methods.iter().any(|m| m.reply_borrows);
    let lt = borrow::lifetime();
    let rlt = borrow::reply_lifetime();
    // The request enum's lifetime, if any argument borrows.
    let req_params = borrows.then(|| quote! { <#lt> });
    // The response enum's lifetime, if any result borrows.
    let resp_params = reply_borrows.then(|| quote! { <#rlt> });
    // The request type, its arguments borrowing for `'__rpc` if any do: a
    // method's `Method::Request<'__rpc>`.
    let request_lt = match borrows {
        true => quote! { #request_ident<#lt> },
        false => quote! { #request_ident },
    };
    let methods_mod = format_ident!("{}_methods", snake_case(&trait_ident.to_string()));

    let client_methods = methods
        .iter()
        .map(|m| gen_client_method(m, &names, &methods_mod));
    let method_impls = methods
        .iter()
        .map(|m| gen_method_impl(m, &names, &request_lt, &methods_mod));
    let markers = methods.iter().map(|m| {
        let variant = &m.variant;
        let doc = format!(
            "`{trait_ident}::{}`, as its client reads its reply.",
            m.name_str
        );
        quote! {
            #[doc = #doc]
            pub struct #variant;
        }
    });
    let methods_doc = format!(
        "One type per method of `{trait_ident}`, naming it in the `lateen::Call` its \
         client's method returns and in the `lateen::Received` that `in_place` returns."
    );
    let dispatch_arms = methods.iter().map(|m| gen_dispatch_arm(m, &names));
    let request_variants = methods.iter().map(|m| {
        let variant = &m.variant;
        match &m.req_enum_type {
            Some(req_ty) => quote! { #variant(#req_ty) },
            None => quote! { #variant },
        }
    });
    let response_variants = methods.iter().map(|m| {
        let variant = &m.variant;
        let reply_ty = m.returns.reply_type();
        quote! { #variant(#reply_ty) }
    });
    let method_names = methods.iter().map(|m| &m.name_str);
    let method_indexes = methods.iter().zip(0u32..).map(|(m, index)| {
        let variant = &m.variant;
        let pattern = match m.req_type {
            Some(_) => quote! { Self::#variant(_) },
            None => quote! { Self::#variant },
        };
        quote! { #pattern => #index }
    });
    let request_doc = format!("A call to one of [`{trait_ident}`]'s methods.");
    let response_doc = format!("The reply to a [`{request_ident}`].");

    // What format `format` must carry for every frame of this service: each
    // argument (or `()`), each result and each error. Borrowed arguments and
    // results are read for every lifetime, all named `'__rpc_reply` so that
    // an argument and a result of one type give one bound, not two that make
    // reading either ambiguous.
    let carried = |format: &TokenStream2| -> Vec<TokenStream2> {
        methods
            .iter()
            .flat_map(|m| {
                let arg = match (&m.arg_bound_type, m.borrows) {
                    (Some(ty), true) => {
                        quote! { for<#rlt> #ty: ::lateen::CarryFrom<#rlt, #format> }
                    }
                    (Some(ty), false) => quote! { #ty: ::lateen::Carry<#format> },
                    (None, _) => quote! { (): ::lateen::Carry<#format> },
                };
                let ok = m.returns.ok_type();
                let ok = match m.reply_borrows {
                    true => quote! { for<#rlt> #ok: ::lateen::CarryFrom<#rlt, #format> },
                    false => quote! { #ok: ::lateen::Carry<#format> },
                };
                let err = m
                    .returns
                    .err()
                    .map(|err| quote! { #err: ::lateen::Carry<#format> });
                [arg, ok].into_iter().chain(err)
            })
            .collect()
    };

    let carry_impl = match kind {
        Kind::Portable => {
            let format = quote! { __RpcFormat };
            let (carry, read) = gen_carry_request(&methods, &names, &format);
            let bounds = carried(&format);
            let impl_lt = borrows.then(|| quote! { #lt, });
            quote! {
                impl<#impl_lt __RpcFormat: ::lateen::Format> ::lateen::CarryRequest<__RpcFormat>
                    for #request_ident #req_params
                where
                    #(#bounds,)*
                {
                    #carry
                }

                impl<#lt, __RpcFormat: ::lateen::Format> ::lateen::ReadRequest<#lt, __RpcFormat>
                    for #request_ident #req_params
                where
                    #(#bounds,)*
                {
                    #read
                }
            }
        }
        Kind::Local => {
            let format = quote! { ::lateen::Direct };
            let (carry, read) = gen_carry_request(&methods, &names, &format);
            quote! {
                impl ::lateen::CarryRequest<::lateen::Direct> for #request_ident {
                    #carry
                }

                impl<#lt> ::lateen::ReadRequest<#lt, ::lateen::Direct> for #request_ident {
                    #read
                }
            }
        }
    };
    // Which formats carry the service, and what holds its replies, are the
    // sender's business, so one bound serves portable and local services
    // alike. A borrowing method's request may borrow for any lifetime.
    let calls = match borrows {
        true => quote! { for<#lt> ::lateen::Calls<#request_ident<#lt>> },
        false => quote! { ::lateen::Calls<#request_ident> },
    };
    let client_impl_header = quote! {
        impl<T> #client_ident<T>
        where
            T: #calls,
    };
    // A service whose results borrow nothing can hand its response over as a
    // value, as a sender that moves values does.
    let owned_response = (!reply_borrows).then(|| {
        quote! {
            impl #req_params ::lateen::OwnedResponse for #request_ident #req_params {
                type Owned = #response_ident;

                fn own(response: #response_ident) -> #response_ident {
                    response
                }

                fn lend<#rlt>(owned: #response_ident) -> #response_ident
                where
                    Self: #rlt,
                {
                    owned
                }
            }
        }
    });

    Ok(quote! {
        // Methods are sent by their index, so their order is part of the
        // wire format. The enums themselves are never encoded.
        #[doc = #request_doc]
        #vis enum #request_ident #req_params {
            #(#request_variants,)*
        }

        #[doc = #response_doc]
        #vis enum #response_ident #resp_params {
            #(#response_variants,)*
        }

        impl #req_params ::lateen::ServiceRequest for #request_ident #req_params {
            const SERVICE: &'static str = #service_name_lit;
            const METHODS: &'static [&'static str] = &[#(#method_names),*];
            type Response<#rlt> = #response_ident #resp_params;

            fn method_index(&self) -> u32 {
                match *self {
                    #(#method_indexes,)*
                }
            }
        }

        #carry_impl

        #owned_response

        #[doc = #methods_doc]
        #vis mod #methods_mod {
            #(#markers)*
        }

        #(#method_impls)*

        // Handler trait — user implements this for the server side.
        // async fn methods are rewritten to fn -> impl Future + Send so the
        // BoxFuture dispatcher can be sent across threads.
        #(#attrs)*
        #vis #unsafety trait #trait_ident:
            #(#supertraits +)* ::std::marker::Send + ::std::marker::Sync + 'static
        #where_clause
        {
            #(#handler_items)*
        }

        // Generated client — wraps any transport for this service and exposes
        // typed methods.
        #vis struct #client_ident<T> {
            transport: T,
        }

        impl<T: ::std::clone::Clone> ::std::clone::Clone for #client_ident<T> {
            fn clone(&self) -> Self {
                Self { transport: self.transport.clone() }
            }
        }

        #client_impl_header {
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
            /// A dispatcher that calls `handler`.
            pub fn new(handler: H) -> Self {
                Self::from_arc(::std::sync::Arc::new(handler))
            }

            /// A dispatcher that calls a shared `handler`, such as one that
            /// also implements other services, each with its own dispatcher.
            pub fn from_arc(handler: ::std::sync::Arc<H>) -> Self {
                Self { handler }
            }
        }

        impl<H: #trait_ident> ::lateen::ServiceDispatcher for #dispatcher_ident<H> {
            type Request<#lt> = #request_ident #req_params;

            fn dispatch<#lt>(
                &#lt self,
                req: Self::Request<#lt>,
            ) -> ::lateen::BoxFuture<#lt, ::lateen::Reply<#lt, Self::Request<#lt>>> {
                // Admitted at once, so requests run concurrently.
                let handler: &#lt H = &self.handler;
                let reply: ::lateen::Reply<#lt, Self::Request<#lt>> =
                    ::std::boxed::Box::pin(async move {
                        match req {
                            #(#dispatch_arms,)*
                        }
                    });
                ::std::boxed::Box::pin(::std::future::ready(reply))
            }
        }
    })
}

/// The bodies of the `CarryRequest` and `ReadRequest` impls for format
/// `format`, which write and read one value per frame: an argument, a result
/// or an error.
fn gen_carry_request(
    methods: &[MethodInfo<'_>],
    names: &Names<'_>,
    format: &TokenStream2,
) -> (TokenStream2, TokenStream2) {
    let Names { response, .. } = names;
    let f = quote! { <#format as ::lateen::Format> };
    let lt = borrow::lifetime();
    let rlt = borrow::reply_lifetime();
    let response_of = |l: TokenStream2| quote! { <Self as ::lateen::ServiceRequest>::Response<#l> };
    let reply_any = response_of(quote! { '_ });
    let reply_read = response_of(quote! { #rlt });
    let ok = quote! { ::std::result::Result::Ok };
    let err = quote! { ::std::result::Result::Err };

    let mut write_request = Vec::new();
    let mut read_request = Vec::new();
    let mut write_reply = Vec::new();
    let mut read_reply = Vec::new();
    for (m, index) in methods.iter().zip(0u32..) {
        let variant = &m.variant;
        match m.req_type {
            Some(_) => {
                write_request.push(quote! { Self::#variant(arg) => #f::encode(arg) });
                read_request.push(quote! {
                    #index => <_ as ::lateen::CarryFrom<#lt, #format>>::read(msg).map(Self::#variant)
                });
            }
            None => {
                write_request.push(quote! { Self::#variant => #f::encode(()) });
                read_request.push(quote! {
                    #index => <() as ::lateen::CarryFrom<#lt, #format>>::read(msg)
                        .map(|()| Self::#variant)
                });
            }
        }
        match m.returns {
            Returns::Fallible { .. } => {
                write_reply.push(quote! {
                    (#index, #response::#variant(#ok(value))) => #f::encode(value).map(#ok)
                });
                write_reply.push(quote! {
                    (#index, #response::#variant(#err(error))) => #f::encode(error).map(#err)
                });
                read_reply.push(quote! {
                    (#index, #ok(msg)) => <_ as ::lateen::CarryFrom<#rlt, #format>>::read(msg)
                        .map(|value| #response::#variant(#ok(value)))
                });
                read_reply.push(quote! {
                    (#index, #err(msg)) => <_ as ::lateen::CarryFrom<#rlt, #format>>::read(msg)
                        .map(|error| #response::#variant(#err(error)))
                });
            }
            Returns::InfallibleResult { .. } | Returns::Plain { .. } => {
                write_reply.push(quote! {
                    (#index, #response::#variant(value)) => #f::encode(value).map(#ok)
                });
                read_reply.push(quote! {
                    (#index, #ok(msg)) => <_ as ::lateen::CarryFrom<#rlt, #format>>::read(msg)
                        .map(#response::#variant)
                });
                read_reply.push(quote! {
                    (#index, #err(_)) => return #err(::lateen::CarryError::WrongReply)
                });
            }
        }
    }

    let body = quote! { #f::Body };
    let error = quote! { #f::Error };
    let carry = quote! {
        fn write_request(self) -> ::std::result::Result<#body, #error> {
            match self {
                #(#write_request,)*
            }
        }

        fn write_reply(
            method: u32,
            reply: #reply_any,
        ) -> ::std::result::Result<
            ::std::result::Result<#body, #body>,
            ::lateen::CarryError<#error>,
        > {
            let written: ::std::result::Result<::std::result::Result<#body, #body>, #error> =
                match (method, reply) {
                    #(#write_reply,)*
                    #[allow(unreachable_patterns)]
                    _ => return #err(::lateen::CarryError::WrongReply),
                };
            written.map_err(::lateen::CarryError::Format)
        }

        fn read_reply<#rlt>(
            method: u32,
            reply: ::std::result::Result<#f::Incoming<#rlt>, #f::Incoming<#rlt>>,
        ) -> ::std::result::Result<#reply_read, ::lateen::CarryError<#error>>
        where
            Self: #rlt,
        {
            let read: ::std::result::Result<#reply_read, #error> = match (method, reply) {
                #(#read_reply,)*
                _ => return #err(::lateen::CarryError::UnknownMethod),
            };
            read.map_err(::lateen::CarryError::Format)
        }
    };
    let read = quote! {
        fn read_request(
            method: u32,
            msg: #f::Incoming<#lt>,
        ) -> ::std::result::Result<Self, ::lateen::ReadRequestError<#error>> {
            let read: ::std::result::Result<Self, #error> = match method {
                #(#read_request,)*
                _ => return #err(::lateen::ReadRequestError::UnknownMethod),
            };
            read.map_err(::lateen::ReadRequestError::Format)
        }
    };
    (carry, read)
}

/// The generated types each method's code refers to.
struct Names<'a> {
    trait_ident: &'a Ident,
    request: &'a Ident,
    response: &'a Ident,
}

/// A client method.
fn gen_client_method(m: &MethodInfo<'_>, names: &Names<'_>, methods_mod: &Ident) -> TokenStream2 {
    let method_ident = &m.func.sig.ident;
    let variant = &m.variant;
    let request = names.request;
    let lt = borrow::lifetime();

    // A borrowed argument is held for as long as the call, which borrows the
    // client for as long. Another method's request holds owned data.
    let (generics, receiver, call_lt) = match m.borrows {
        true => (quote! { <#lt> }, quote! { &#lt self }, quote! { #lt }),
        false => (quote! {}, quote! { &self }, quote! { '_ }),
    };
    let (param, req) = match &m.req_enum_type {
        Some(req_ty) => (quote! { req: #req_ty }, quote! { #request::#variant(req) }),
        None => (quote! {}, quote! { #request::#variant }),
    };

    quote! {
        pub fn #method_ident #generics(
            #receiver,
            #param
        ) -> ::lateen::Call<#call_lt, T, #methods_mod::#variant> {
            ::lateen::Call::new(&self.transport, #req)
        }
    }
}

/// How a client reads method `m`'s reply: the `lateen::Method` impl of its
/// marker type, and `lateen::OwnedReply` if its result borrows nothing.
fn gen_method_impl(
    m: &MethodInfo<'_>,
    names: &Names<'_>,
    request_lt: &TokenStream2,
    methods_mod: &Ident,
) -> TokenStream2 {
    let variant = &m.variant;
    let response = names.response;
    let lt = borrow::lifetime();
    let rlt = borrow::reply_lifetime();
    let ok_ty = m.returns.ok_type();
    let err_ty = m.returns.err_type();
    let mismatch = format!("the server did not answer `{}` with its reply", m.name_str);
    let reply = match m.returns {
        Returns::Fallible { .. } => quote! { reply.map_err(::lateen::CallError::Service) },
        Returns::InfallibleResult { .. } | Returns::Plain { .. } => {
            quote! { ::std::result::Result::Ok(reply) }
        }
    };
    // Compiles only if the result's type is covariant in its lifetime, which
    // `lateen::Received` relies on; the error points at the type. The parameter
    // and its use share one ident, located at the type but resolved at the
    // call site, so they agree even when the type's tokens come from a
    // `macro_rules!` caller, whose hygiene differs.
    let shortened = Ident::new("ok", proc_macro2::Span::call_site().located_at(m.ok_span));
    let owned = (!m.reply_borrows).then(|| {
        quote! {
            impl ::lateen::OwnedReply for #methods_mod::#variant {
                type Owned = #ok_ty;

                fn owned(ok: #ok_ty) -> #ok_ty {
                    ok
                }
            }
        }
    });

    quote! {
        impl ::lateen::Method for #methods_mod::#variant {
            type Request<#lt> = #request_lt;
            type Ok<#rlt> = #ok_ty;
            type Err = #err_ty;

            fn reply<#rlt, #lt>(
                response: ::lateen::Response<#rlt, Self::Request<#lt>>,
            ) -> ::std::result::Result<Self::Ok<#rlt>, ::lateen::CallError<Self::Err>>
            where
                Self: #rlt,
            {
                match response {
                    #response::#variant(reply) => #reply,
                    #[allow(unreachable_patterns)]
                    _ => ::std::result::Result::Err(
                        ::lateen::CallError::Protocol(::std::string::String::from(#mismatch)),
                    ),
                }
            }

            fn shorten<'__rpc_long: '__rpc_short, '__rpc_short>(
                #shortened: &'__rpc_short Self::Ok<'__rpc_long>,
            ) -> &'__rpc_short Self::Ok<'__rpc_short> {
                #shortened
            }
        }

        #owned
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

/// What `ty`, a method's return type, means on the wire, whether its result
/// borrows, and the span of the result's type. `declared` are the method's
/// lifetimes.
fn classify_return_type<'a>(
    ty: &'a Type,
    declared: &[Ident],
) -> syn::Result<(Returns<'a>, bool, proc_macro2::Span)> {
    let reply = |ok: &Type| borrow::rewrite_as(ok, declared, borrow::REPLY_LIFETIME);
    let Some(seg) = result_segment(ty) else {
        let (ok, borrows) = reply(ty);
        return Ok((Returns::Plain { ok }, borrows, span_of(ty)));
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
        [ok, err] if is_uninhabited(err) => {
            let (ok_ty, borrows) = reply(ok);
            let ret = Box::new(borrow::rewrite_as(ty, declared, "'_").0);
            Ok((
                Returns::InfallibleResult { ok: ok_ty, ret },
                borrows,
                span_of(ok),
            ))
        }
        [ok, err] => {
            let (ok_ty, borrows) = reply(ok);
            Ok((Returns::Fallible { ok: ok_ty, err }, borrows, span_of(ok)))
        }
        _ => Err(syn::Error::new_spanned(
            ty,
            "#[rpc] needs both type arguments of Result written out, as \
             Result<T, E>, to tell what the method can return",
        )),
    }
}

/// Where `ty` was written.
fn span_of(ty: &Type) -> proc_macro2::Span {
    syn::spanned::Spanned::span(ty)
}

/// `UpperCamelCase` to `snake_case`.
fn snake_case(name: &str) -> String {
    let mut snake = String::new();
    for (i, c) in name.chars().enumerate() {
        if c.is_uppercase() {
            if i > 0 {
                snake.push('_');
            }
            snake.extend(c.to_lowercase());
        } else {
            snake.push(c);
        }
    }
    snake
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
        let err = expand_rpc(input, Kind::Portable).unwrap_err().to_string();
        assert!(err.contains("`get_all` and `getAll`"), "got {err:?}");
    }

    #[test]
    fn generic_traits_are_rejected() {
        let traits: [ItemTrait; 3] = [
            syn::parse_quote! { pub trait Store<T> { fn get(&self) -> T; } },
            syn::parse_quote! { pub trait Store<'a> { fn get(&self) -> u32; } },
            syn::parse_quote! { pub trait Store<const N: usize> { fn get(&self) -> u32; } },
        ];
        for input in traits {
            for kind in [Kind::Portable, Kind::Local] {
                let err = expand_rpc(input.clone(), kind).unwrap_err().to_string();
                assert!(err.contains("can't have generic parameters"), "got {err:?}");
            }
        }
    }

    #[test]
    fn handler_trait_keeps_supertraits_where_clause_and_unsafety() {
        let input: ItemTrait = syn::parse_quote! {
            pub unsafe trait Store: Clone + Default where Self: Sized {
                fn get(&self) -> u32;
            }
        };
        let file: syn::File = syn::parse2(expand_rpc(input, Kind::Portable).unwrap()).unwrap();
        let handler = file
            .items
            .iter()
            .find_map(|item| match item {
                syn::Item::Trait(t) if t.ident == "Store" => Some(t),
                _ => None,
            })
            .expect("a handler trait");
        assert!(handler.unsafety.is_some());
        let supers: Vec<String> = handler
            .supertraits
            .iter()
            .map(|b| quote!(#b).to_string().replace(' ', ""))
            .collect();
        assert_eq!(
            supers,
            [
                "Clone",
                "Default",
                "::std::marker::Send",
                "::std::marker::Sync",
                "'static"
            ]
        );
        let where_clause = handler
            .generics
            .where_clause
            .as_ref()
            .expect("a where clause");
        assert_eq!(
            quote!(#where_clause).to_string().replace(' ', ""),
            "whereSelf:Sized"
        );
    }

    #[test]
    fn kinds_are_parsed() {
        assert_eq!(parse_kind(TokenStream2::new()).unwrap(), Kind::Portable);
        assert_eq!(parse_kind(quote! { local }).unwrap(), Kind::Local);
        for attr in [quote! { remote }, quote! { local, extra }] {
            let err = parse_kind(attr).unwrap_err().to_string();
            assert!(err.contains("`#[rpc(local)]`"), "got {err:?}");
        }
    }
}
