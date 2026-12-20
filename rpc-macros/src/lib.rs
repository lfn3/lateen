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
/// - `mod xxx` — the trait's name in `snake_case`, holding a type per method
///   that implements `rpc::Method`, named like its variant: `xxx::GetAll`
///   for `get_all`
/// - `XxxRequest` — an enum with one variant per method, holding its argument
///   and the `rpc::ReplyTo` that answers it
/// - `XxxResponse` — an enum with one variant per method, holding its reply
/// - `XxxClient<T: Transport>` — call service methods over any transport
/// - `XxxDispatcher<H: Xxx>` — routes incoming requests to a handler impl;
///   `new(handler)` takes the handler, and `from_arc(Arc<H>)` shares one
///
/// Nothing is derived on the message types, and none of the generated code
/// names a wire format.
///
/// # Portable and local services
///
/// `#[rpc]` makes a **portable** service: it runs over any transport whose
/// format carries its types. Its client needs each method's argument, `T`
/// and `E` to implement `rpc::Carry` for the transport's format; with
/// `Postcard`, that is any type that implements serde's `Serialize` and
/// `DeserializeOwned`.
///
/// `#[rpc(local)]` makes a **local** service, which runs only in-process, over
/// a transport whose format is `rpc::Direct`. Its types can be anything
/// `Send + 'static`, such as channels or `Arc`s. Using it with a transport
/// that leaves the process is a compile error.
///
/// Each variant, and method type, is named after its method in
/// UpperCamelCase, so two methods that would share one, such as `get_all`
/// and `getAll`, are rejected.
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
pub fn rpc(attr: TokenStream, item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as ItemTrait);
    match parse_kind(attr.into()).and_then(|kind| expand_rpc(input, kind)) {
        Ok(ts) => ts.into(),
        Err(e) => e.to_compile_error().into(),
    }
}

/// Implements `rpc::flat::Flat`, so the type can be sent with the `Flat`
/// format, in the [flat layout](https://docs.rs/rpc/latest/rpc/flat/index.html).
///
/// Every field must be `Flat` itself: a fixed-size type such as a number or
/// a `#[derive(rpc::Fixed)]` struct, a string or list (borrowed, owned or
/// `Cow`), an `Option`, a `Box`, a tuple, or another `Flat` type. A type
/// with a lifetime can have only one, which its borrowed fields share.
///
/// ```rust,ignore
/// #[derive(rpc::Flat)]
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

/// Implements `rpc::flat::Fixed`, and with it `rpc::flat::Flat`, for a type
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
/// #[derive(TryFromBytes, IntoBytes, Immutable, KnownLayout, rpc::Fixed)]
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
    /// Whether the argument borrows from the frame it is read from.
    borrows: bool,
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
    /// The handler's value on success, which the client returns.
    fn ok_type(&self) -> TokenStream2 {
        match self {
            Self::Fallible { ok, .. } | Self::InfallibleResult { ok, .. } => quote! { #ok },
            Self::Plain { ok } => ok.clone(),
        }
    }

    /// The types a reply carries: `T`, and `E` for a method that can fail.
    fn carried(&self) -> Vec<TokenStream2> {
        match self {
            Self::Fallible { ok, err } => vec![quote! { #ok }, quote! { #err }],
            Self::InfallibleResult { .. } | Self::Plain { .. } => vec![self.ok_type()],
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

        let declared: Vec<Ident> = func
            .sig
            .generics
            .lifetimes()
            .map(|param| param.lifetime.ident.clone())
            .collect();
        let (req_enum_type, borrows) = match req_type {
            Some(ty) => {
                let (ty, borrows) = borrow::rewrite(ty, &declared);
                (Some(ty), borrows)
            }
            None => (None, false),
        };

        methods.push(MethodInfo {
            func,
            name_str: func.sig.ident.unraw().to_string(),
            variant,
            req_type,
            req_enum_type,
            borrows,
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

fn expand_rpc(input: ItemTrait, kind: Kind) -> syn::Result<TokenStream2> {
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
    let module_ident = module_name(trait_ident)?;
    let names = Names {
        trait_ident,
        request: &request_ident,
        response: &response_ident,
        module: &module_ident,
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
    let lt = borrow::lifetime();
    // The request enum's lifetime, if any argument borrows.
    let req_params = borrows.then(|| quote! { <#lt> });

    let client_methods = methods.iter().map(|m| gen_client_method(m, &names));
    let dispatch_arms = methods.iter().map(|m| gen_dispatch_arm(m, &names));
    let markers = methods.iter().map(|m| {
        let variant = &m.variant;
        let doc = format!(
            "The `{}` method of [`{trait_ident}`](super::{trait_ident}).",
            m.name_str
        );
        quote! {
            #[doc = #doc]
            pub enum #variant {}
        }
    });
    let method_impls = methods
        .iter()
        .zip(0u32..)
        .map(|(m, index)| gen_method_impl(m, index, &names, &service_name_lit));
    let request_variants = methods.iter().map(|m| {
        let variant = &m.variant;
        let reply_to = quote! { ::rpc::ReplyTo<#module_ident::#variant> };
        match &m.req_enum_type {
            Some(req_ty) => quote! { #variant(#req_ty, #reply_to) },
            None => quote! { #variant(#reply_to) },
        }
    });
    let response_variants = methods.iter().map(|m| {
        let variant = &m.variant;
        quote! { #variant(::rpc::Outcome<#module_ident::#variant>) }
    });
    let method_names = methods.iter().map(|m| &m.name_str);
    let module_doc = format!(
        "The methods of [`{trait_ident}`](super::{trait_ident}), a type each, \
         to call with `rpc::Transport::call`."
    );
    let request_doc = format!(
        "A request to one of [`{trait_ident}`]'s methods, as its server reads it: the \
         argument, and the `rpc::ReplyTo` that answers it."
    );
    let response_doc = format!("The reply to a [`{request_ident}`].");

    // What format `format` must carry for every frame of this service: each
    // argument (or `()`), each result and each error. A borrowed argument is
    // read from a frame borrowed for `'__rpc`, or, with `any_lifetime`, for
    // every lifetime.
    let carried = |format: &TokenStream2, any_lifetime: bool| -> Vec<TokenStream2> {
        methods
            .iter()
            .flat_map(|m| {
                let arg = match (&m.req_enum_type, m.borrows) {
                    (Some(ty), true) if any_lifetime => {
                        quote! { for<#lt> #ty: ::rpc::CarryFrom<#lt, #format> }
                    }
                    (Some(ty), true) => quote! { #ty: ::rpc::CarryFrom<#lt, #format> },
                    (Some(ty), false) => quote! { #ty: ::rpc::Carry<#format> },
                    (None, _) => quote! { (): ::rpc::Carry<#format> },
                };
                let replies = m
                    .returns
                    .carried()
                    .into_iter()
                    .map(|ty| quote! { #ty: ::rpc::Carry<#format> });
                std::iter::once(arg).chain(replies)
            })
            .collect()
    };

    let carry_impl = match kind {
        Kind::Portable => {
            let format = quote! { __RpcFormat };
            let (write, read) = gen_carry_request(&methods, &names, &format);
            let bounds = carried(&format, false);
            let impl_lt = borrows.then(|| quote! { #lt, });
            quote! {
                impl<#impl_lt __RpcFormat: ::rpc::Format> ::rpc::WriteReply<__RpcFormat>
                    for #request_ident #req_params
                where
                    #(#bounds,)*
                {
                    #write
                }

                impl<#lt, __RpcFormat: ::rpc::Format> ::rpc::ReadRequest<#lt, __RpcFormat>
                    for #request_ident #req_params
                where
                    #(#bounds,)*
                {
                    #read
                }
            }
        }
        Kind::Local => {
            let format = quote! { ::rpc::Direct };
            let (write, read) = gen_carry_request(&methods, &names, &format);
            quote! {
                impl ::rpc::WriteReply<::rpc::Direct> for #request_ident {
                    #write
                }

                impl<#lt> ::rpc::ReadRequest<#lt, ::rpc::Direct> for #request_ident {
                    #read
                }
            }
        }
    };
    let client_impl_header = match kind {
        Kind::Portable => {
            let bounds = carried(&quote! { <T as ::rpc::Transport>::Format }, true);
            quote! {
                impl<T: ::rpc::Transport> #client_ident<T>
                where
                    #(#bounds,)*
            }
        }
        Kind::Local => quote! {
            impl<T: ::rpc::Transport<Format = ::rpc::Direct>> #client_ident<T>
        },
    };

    Ok(quote! {
        // One type per method, so that a call, and a reply, is to one
        // method. They are never made.
        #[doc = #module_doc]
        #vis mod #module_ident {
            #(#markers)*
        }

        // Methods are sent by their index, so their order is part of the
        // wire format.
        #(#method_impls)*

        // The enums themselves are never encoded.
        #[doc = #request_doc]
        #vis enum #request_ident #req_params {
            #(#request_variants,)*
        }

        #[doc = #response_doc]
        #vis enum #response_ident {
            #(#response_variants,)*
        }

        impl #req_params ::rpc::ServiceRequest for #request_ident #req_params {
            const SERVICE: &'static str = #service_name_lit;
            const METHODS: &'static [&'static str] = &[#(#method_names),*];
            type Response = #response_ident;
        }

        #carry_impl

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

        impl<H: #trait_ident> ::rpc::ServiceDispatcher for #dispatcher_ident<H> {
            type Request<#lt> = #request_ident #req_params;

            fn dispatch<#lt>(
                &#lt self,
                req: Self::Request<#lt>,
            ) -> ::rpc::BoxFuture<#lt, ::rpc::Reply<#lt, Self::Request<#lt>>> {
                // Admitted at once, so requests run concurrently.
                let handler: &#lt H = &self.handler;
                let reply: ::rpc::Reply<#lt, Self::Request<#lt>> =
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

/// The module holding a service's method types: the trait's name in
/// `snake_case`.
fn module_name(trait_ident: &Ident) -> syn::Result<Ident> {
    let name = trait_ident.unraw().to_string();
    let chars: Vec<char> = name.chars().collect();
    let mut snake = String::new();
    for (i, &c) in chars.iter().enumerate() {
        if c.is_uppercase() {
            let prev = i.checked_sub(1).map(|j| chars[j]);
            let next = chars.get(i + 1);
            // A word starts after a lowercase letter or digit (`PingService`),
            // and at the last capital of a run before a lowercase letter
            // (`HTTPServer`).
            let starts_word = prev.is_some_and(|p| p.is_lowercase() || p.is_numeric())
                || (prev.is_some_and(char::is_uppercase) && next.is_some_and(|n| n.is_lowercase()));
            if starts_word && !snake.ends_with('_') {
                snake.push('_');
            }
            snake.extend(c.to_lowercase());
        } else {
            snake.push(c);
        }
    }
    let unusable = || {
        syn::Error::new_spanned(
            trait_ident,
            format!(
                "`#[rpc]` puts `{trait_ident}`'s method types in a module named `{snake}`, \
                 which can't be its name too; rename the trait"
            ),
        )
    };
    if snake == name {
        return Err(unusable());
    }
    let mut module: Ident = syn::parse_str(&snake)
        .or_else(|_| syn::parse_str(&format!("r#{snake}")))
        .map_err(|_| unusable())?;
    module.set_span(trait_ident.span());
    Ok(module)
}

/// The `rpc::Method` impl of method `m`, sent as `index`.
fn gen_method_impl(
    m: &MethodInfo<'_>,
    index: u32,
    names: &Names<'_>,
    service: &str,
) -> TokenStream2 {
    let Names {
        response, module, ..
    } = names;
    let variant = &m.variant;
    let name = &m.name_str;
    let lt = borrow::lifetime();
    let arg = match &m.req_enum_type {
        Some(ty) => quote! { #ty },
        None => quote! { () },
    };
    let ok = m.returns.ok_type();
    let returns = match &m.returns {
        Returns::Fallible { err, .. } => quote! { ::rpc::CanFail<#ok, #err> },
        Returns::InfallibleResult { .. } | Returns::Plain { .. } => {
            quote! { ::rpc::CannotFail<#ok> }
        }
    };
    quote! {
        impl ::rpc::Method for #module::#variant {
            const SERVICE: &'static str = #service;
            const NAME: &'static str = #name;
            const INDEX: u32 = #index;
            type Arg<#lt> = #arg;
            type Returns = #returns;
            type Response = #response;

            fn wrap(reply: ::rpc::Outcome<Self>) -> #response {
                #response::#variant(reply)
            }
        }
    }
}

/// The bodies of the `WriteReply` and `ReadRequest` impls for format
/// `format`, which write and read one value per frame: an argument, a result
/// or an error.
fn gen_carry_request(
    methods: &[MethodInfo<'_>],
    names: &Names<'_>,
    format: &TokenStream2,
) -> (TokenStream2, TokenStream2) {
    let Names {
        response, module, ..
    } = names;
    let f = quote! { <#format as ::rpc::Format> };
    let lt = borrow::lifetime();
    let err = quote! { ::std::result::Result::Err };

    let mut read_request = Vec::new();
    let mut write_reply = Vec::new();
    for (m, index) in methods.iter().zip(0u32..) {
        let variant = &m.variant;
        let method = quote! { #module::#variant };
        let read = quote! { ::rpc::codec::read_call::<#format, #method>(msg) };
        read_request.push(match m.req_type {
            Some(_) => quote! { #index => #read.map(|(arg, reply)| Self::#variant(arg, reply)) },
            None => quote! { #index => #read.map(|((), reply)| Self::#variant(reply)) },
        });
        write_reply.push(quote! {
            #response::#variant(reply) =>
                <#method as ::rpc::CarryReply<#format>>::write_reply(reply)
        });
    }

    let body = quote! { #f::Body };
    let error = quote! { #f::Error };
    let write = quote! {
        fn write_reply(
            reply: #response,
        ) -> ::std::result::Result<::std::result::Result<#body, #body>, #error> {
            match reply {
                #(#write_reply,)*
            }
        }
    };
    let read = quote! {
        fn read_request(
            method: u32,
            msg: #f::Incoming<#lt>,
        ) -> ::std::result::Result<Self, ::rpc::CarryError<#error>> {
            let read: ::std::result::Result<Self, #error> = match method {
                #(#read_request,)*
                _ => return #err(::rpc::CarryError::UnknownMethod),
            };
            read.map_err(::rpc::CarryError::Format)
        }
    };
    (write, read)
}

/// The generated types each method's code refers to.
struct Names<'a> {
    trait_ident: &'a Ident,
    request: &'a Ident,
    response: &'a Ident,
    /// The module holding the method types.
    module: &'a Ident,
}

/// A client method: a `Call` to the method's type.
fn gen_client_method(m: &MethodInfo<'_>, names: &Names<'_>) -> TokenStream2 {
    let method_ident = &m.func.sig.ident;
    let variant = &m.variant;
    let module = names.module;
    let lt = borrow::lifetime();

    // A borrowed argument is held for as long as the call, which borrows the
    // client for as long.
    let (generics, receiver, call_lt) = if m.borrows {
        (quote! { <#lt> }, quote! { &#lt self }, quote! { #lt })
    } else {
        (quote! {}, quote! { &self }, quote! { '_ })
    };
    let (param, arg) = match &m.req_enum_type {
        Some(req_ty) => (quote! { req: #req_ty }, quote! { req }),
        None => (quote! {}, quote! { () }),
    };

    quote! {
        pub fn #method_ident #generics(
            #receiver,
            #param
        ) -> ::rpc::Call<#call_lt, T, #module::#variant> {
            ::rpc::Call::new(&self.transport, #arg)
        }
    }
}

fn gen_dispatch_arm(m: &MethodInfo<'_>, names: &Names<'_>) -> TokenStream2 {
    let method_ident = &m.func.sig.ident;
    let variant = &m.variant;
    let Names {
        trait_ident,
        request,
        ..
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
            quote! { #request::#variant(req, reply) },
            quote! { #method_path(handler, req) #await_ },
        ),
        None => (
            quote! { #request::#variant(reply) },
            quote! { #method_path(handler) #await_ },
        ),
    };

    let outcome = match &m.returns {
        Returns::Fallible { .. } => quote! { #call },
        Returns::Plain { .. } => quote! { ::std::result::Result::Ok(#call) },
        Returns::InfallibleResult { ret, .. } => quote! {{
            let ::std::result::Result::Ok(value): #ret = #call;
            ::std::result::Result::Ok(value)
        }},
    };

    quote! { #pattern => reply.send(#outcome) }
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
        let err = expand_rpc(input, Kind::Portable).unwrap_err().to_string();
        assert!(err.contains("`get_all` and `getAll`"), "got {err:?}");
    }

    #[test]
    fn method_modules_are_snake_case() {
        let module = |name: &str| {
            module_name(&syn::parse_str::<Ident>(name).unwrap())
                .unwrap()
                .to_string()
        };
        assert_eq!(module("Greeter"), "greeter");
        assert_eq!(module("PingService"), "ping_service");
        assert_eq!(module("HTTPServer"), "http_server");
        assert_eq!(module("Shop2Go"), "shop2_go");
        assert_eq!(module("Type"), "r#type");
    }

    #[test]
    fn a_trait_named_like_its_module_is_rejected() {
        let ident = syn::parse_str::<Ident>("greeter").unwrap();
        let err = module_name(&ident).unwrap_err().to_string();
        assert!(err.contains("module named `greeter`"), "got {err:?}");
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
