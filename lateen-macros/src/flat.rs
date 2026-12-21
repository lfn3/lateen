//! `#[derive(Flat)]` and `#[derive(Fixed)]`.

use proc_macro2::{Span, TokenStream as TokenStream2};
use quote::{format_ident, quote, quote_spanned};
use syn::{
    Data, DeriveInput, Fields, GenericParam, Lifetime, LifetimeParam, Member, Type,
    spanned::Spanned,
};

pub fn derive_flat(input: DeriveInput) -> syn::Result<TokenStream2> {
    let ident = &input.ident;
    let (lt, impl_generics) = flat_generics(&input)?;
    let (impl_generics, _, where_clause) = impl_generics.split_for_impl();
    let (_, ty_generics, _) = input.generics.split_for_impl();
    let flat = quote! { ::lateen::flat::Flat<#lt> };

    let (write, read) = match &input.data {
        Data::Struct(data) => {
            let members: Vec<Member> = data.fields.members().collect();
            let fields: Vec<(&Type, TokenStream2)> = data
                .fields
                .iter()
                .zip(&members)
                .map(|(f, member)| (&f.ty, quote! { &value.#member }))
                .collect();
            let write = write_fields(&flat, &fields);
            let (read, vars) = read_fields(&flat, data.fields.iter().map(|f| &f.ty));
            let build = construct(quote! { Self }, &data.fields, &vars);
            (
                quote! { #write ::std::result::Result::Ok(()) },
                quote! { #read ::std::result::Result::Ok(#build) },
            )
        }
        Data::Enum(data) => {
            let mut write_arms = Vec::new();
            let mut read_arms = Vec::new();
            for (variant, index) in data.variants.iter().zip(0usize..) {
                let name = &variant.ident;
                let index = proc_macro2::Literal::usize_unsuffixed(index);
                let path = quote! { Self::#name };
                let bound: Vec<_> = (0..variant.fields.len())
                    .map(|i| format_ident!("__field{i}"))
                    .collect();
                let fields: Vec<(&Type, TokenStream2)> = variant
                    .fields
                    .iter()
                    .zip(&bound)
                    .map(|(f, var)| (&f.ty, quote! { #var }))
                    .collect();
                let pattern = construct(path.clone(), &variant.fields, &bound);
                let write = write_fields(&flat, &fields);
                write_arms.push(quote! {
                    #pattern => {
                        w.put_len(#index)?;
                        #write
                    }
                });
                let (read, vars) = read_fields(&flat, variant.fields.iter().map(|f| &f.ty));
                let build = construct(path, &variant.fields, &vars);
                read_arms.push(quote! { #index => { #read ::std::result::Result::Ok(#build) } });
            }
            let name = ident.to_string();
            // A reference is never uninhabited, so an enum with no variants
            // matches on the value itself.
            let write = if data.variants.is_empty() {
                quote! { match *value {} }
            } else {
                quote! {
                    match value {
                        #(#write_arms)*
                    }
                    ::std::result::Result::Ok(())
                }
            };
            (
                write,
                quote! {
                    match r.take_len()? {
                        #(#read_arms)*
                        _ => ::std::result::Result::Err(::lateen::flat::FlatError::Invalid(#name)),
                    }
                },
            )
        }
        Data::Union(_) => {
            return Err(syn::Error::new_spanned(
                ident,
                "`#[derive(lateen::Flat)]` does not support unions",
            ));
        }
    };

    Ok(quote! {
        #[automatically_derived]
        impl #impl_generics #flat for #ident #ty_generics #where_clause {
            fn write(
                value: &Self,
                w: &mut ::lateen::flat::Writer<'_>,
            ) -> ::std::result::Result<(), ::lateen::flat::FlatError> {
                #write
            }

            fn read(
                r: &mut ::lateen::flat::Reader<#lt>,
            ) -> ::std::result::Result<Self, ::lateen::flat::FlatError> {
                #read
            }
        }
    })
}

/// The lifetime a type borrows its fields for, and its generics with that
/// lifetime and a `Flat` bound on each type parameter.
fn flat_generics(input: &DeriveInput) -> syn::Result<(Lifetime, syn::Generics)> {
    let mut generics = input.generics.clone();
    let mut lifetimes = input.generics.lifetimes();
    let lt = match (lifetimes.next(), lifetimes.next()) {
        (None, _) => {
            let lt = Lifetime::new("'__rpc", Span::call_site());
            generics
                .params
                .insert(0, GenericParam::Lifetime(LifetimeParam::new(lt.clone())));
            lt
        }
        (Some(param), None) => param.lifetime.clone(),
        (Some(_), Some(second)) => {
            return Err(syn::Error::new_spanned(
                second,
                "a `Flat` type can have at most one lifetime, which its borrowed fields share",
            ));
        }
    };
    for param in generics.type_params_mut() {
        param
            .bounds
            .push(syn::parse_quote! { ::lateen::flat::Flat<#lt> });
    }
    Ok((lt, generics))
}

/// Writes the fixed fields, then the variable ones. Each field is a type and
/// an expression for a reference to its value.
fn write_fields(flat: &TokenStream2, fields: &[(&Type, TokenStream2)]) -> TokenStream2 {
    let write = |(ty, value): &(&Type, TokenStream2), fixed: bool| {
        let fixed = (!fixed).then(|| quote! { ! });
        // Spanned at the field, so a field that isn't `Flat` is named.
        quote_spanned! {ty.span()=>
            if #fixed <#ty as #flat>::FIXED {
                <#ty as #flat>::write(#value, w)?;
            }
        }
    };
    let fixed = fields.iter().map(|f| write(f, true));
    let variable = fields.iter().map(|f| write(f, false));
    quote! { #(#fixed)* #(#variable)* }
}

/// Reads fields written by `write_fields` into new variables, returning the
/// statements and the variables, in field order.
fn read_fields<'a>(
    flat: &TokenStream2,
    types: impl Iterator<Item = &'a Type>,
) -> (TokenStream2, Vec<syn::Ident>) {
    let types: Vec<&Type> = types.collect();
    let vars: Vec<syn::Ident> = (0..types.len())
        .map(|i| format_ident!("__read{i}"))
        .collect();
    let fixed = types.iter().zip(&vars).map(|(ty, var)| {
        quote_spanned! {ty.span()=>
            let #var = if <#ty as #flat>::FIXED {
                ::std::option::Option::Some(<#ty as #flat>::read(r)?)
            } else {
                ::std::option::Option::None
            };
        }
    });
    let variable = types.iter().zip(&vars).map(|(ty, var)| {
        quote_spanned! {ty.span()=>
            let #var = match #var {
                ::std::option::Option::Some(value) => value,
                ::std::option::Option::None => <#ty as #flat>::read(r)?,
            };
        }
    });
    (quote! { #(#fixed)* #(#variable)* }, vars)
}

/// `path { a: v0, b: v1 }`, `path(v0, v1)` or `path`, as `fields` are
/// written: a constructor, or a pattern binding the variables.
fn construct(path: TokenStream2, fields: &Fields, vars: &[syn::Ident]) -> TokenStream2 {
    match fields {
        Fields::Named(named) => {
            let names = named.named.iter().map(|f| &f.ident);
            quote! { #path { #(#names: #vars),* } }
        }
        Fields::Unnamed(_) => quote! { #path(#(#vars),*) },
        Fields::Unit => path,
    }
}

pub fn derive_fixed(input: DeriveInput) -> syn::Result<TokenStream2> {
    let ident = &input.ident;
    if let Some(lt) = input.generics.lifetimes().next() {
        return Err(syn::Error::new_spanned(
            lt,
            "a `Fixed` type can't borrow, so it can't have a lifetime",
        ));
    }
    check_repr(&input)?;
    let field_types: Vec<&Type> = match &input.data {
        Data::Struct(data) => data.fields.iter().map(|f| &f.ty).collect(),
        Data::Enum(data) => data
            .variants
            .iter()
            .flat_map(|v| v.fields.iter().map(|f| &f.ty))
            .collect(),
        Data::Union(_) => {
            return Err(syn::Error::new_spanned(
                ident,
                "`#[derive(lateen::Fixed)]` does not support unions",
            ));
        }
    };

    let mut generics = input.generics.clone();
    for param in generics.type_params_mut() {
        param
            .bounds
            .push(syn::parse_quote! { ::lateen::flat::Fixed });
    }
    let (impl_generics, ty_generics, where_clause) = generics.split_for_impl();
    let mut flat_generics = generics.clone();
    flat_generics.params.insert(
        0,
        GenericParam::Lifetime(LifetimeParam::new(Lifetime::new(
            "'__rpc",
            Span::call_site(),
        ))),
    );
    let (flat_impl_generics, _, _) = flat_generics.split_for_impl();

    // Spanned at each field, so the error for one that isn't fixed-size names
    // it. zerocopy checks fields too, but its errors point at its derives.
    let checks = field_types.iter().map(|ty| {
        quote_spanned! {ty.span()=> __rpc_fixed::<#ty>(); }
    });

    let flat = quote! { ::lateen::flat::Flat<'__rpc> };
    let fixed = quote! { ::lateen::flat::fixed };
    let result = quote! { ::std::result::Result };
    let error = quote! { ::lateen::flat::FlatError };
    Ok(quote! {
        const _: () = {
            fn __rpc_fixed<T: ::lateen::flat::Fixed>() {}
            fn __rpc_fields #impl_generics () #where_clause {
                #(#checks)*
            }
        };

        #[automatically_derived]
        impl #impl_generics ::lateen::flat::Fixed for #ident #ty_generics #where_clause {}

        #[automatically_derived]
        impl #flat_impl_generics #flat for #ident #ty_generics #where_clause {
            const FIXED: bool = true;

            fn write(value: &Self, w: &mut ::lateen::flat::Writer<'_>) -> #result<(), #error> {
                #fixed::write(value, w)
            }

            fn read(r: &mut ::lateen::flat::Reader<'__rpc>) -> #result<Self, #error> {
                #fixed::read(r)
            }

            fn write_items(
                items: &[Self],
                w: &mut ::lateen::flat::Writer<'_>,
            ) -> #result<(), #error> {
                #fixed::write_slice(items, w)
            }

            fn read_items(
                r: &mut ::lateen::flat::Reader<'__rpc>,
                n: usize,
            ) -> #result<&'__rpc [Self], #error>
            where
                Self: '__rpc,
            {
                #fixed::read_slice(r, n)
            }
        }
    })
}

/// Refuses a type whose layout Rust may choose. zerocopy accepts some, as
/// they are sound in one program, but two builds may lay them out apart.
fn check_repr(input: &DeriveInput) -> syn::Result<()> {
    let mut reprs = Vec::new();
    for attr in input.attrs.iter().filter(|a| a.path().is_ident("repr")) {
        attr.parse_nested_meta(|meta| {
            if let Some(ident) = meta.path.get_ident() {
                reprs.push(ident.to_string());
            }
            // `align(8)` and `packed(2)` carry an argument.
            if meta.input.peek(syn::token::Paren) {
                let _arg;
                syn::parenthesized!(_arg in meta.input);
            }
            Ok(())
        })?;
    }
    let (allowed, wanted): (&[&str], _) = match input.data {
        Data::Enum(_) => (
            &["C", "u8", "u16", "u32", "u64", "i8", "i16", "i32", "i64"],
            "a primitive representation, such as `#[repr(u8)]`",
        ),
        _ => (&["C", "transparent"], "`#[repr(C)]`"),
    };
    if reprs.iter().any(|r| allowed.contains(&r.as_str())) {
        Ok(())
    } else {
        Err(syn::Error::new_spanned(
            &input.ident,
            format!(
                "`#[derive(lateen::Fixed)]` needs {wanted}, so every build lays the type out the same"
            ),
        ))
    }
}
