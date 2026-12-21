//! Arguments and replies that borrow from the frame they are read from.

use proc_macro2::Span;
use syn::{
    Ident, Lifetime, ParenthesizedGenericArguments, Type, TypeFnPtr, TypeReference,
    visit_mut::{self, VisitMut},
};

/// The lifetime generated code gives a borrowed argument: the borrow of the
/// frame it was read from.
pub(crate) const LIFETIME: &str = "'__rpc";

/// The lifetime generated code gives a borrowed reply: the borrow of the
/// frame it was read from, which differs from the request's.
pub(crate) const REPLY_LIFETIME: &str = "'__rpc_reply";

pub(crate) fn lifetime() -> Lifetime {
    Lifetime::new(LIFETIME, Span::call_site())
}

pub(crate) fn reply_lifetime() -> Lifetime {
    Lifetime::new(REPLY_LIFETIME, Span::call_site())
}

/// `ty` with each lifetime it borrows for replaced by [`LIFETIME`], and
/// whether it had any. Those are `'_`, the lifetimes in `declared` (the
/// method's own), and those left out of references (`&str`).
pub(crate) fn rewrite(ty: &Type, declared: &[Ident]) -> (Type, bool) {
    rewrite_as(ty, declared, LIFETIME)
}

/// `ty` rewritten as [`rewrite`] does, with its borrowed lifetimes named
/// `name`.
pub(crate) fn rewrite_as(ty: &Type, declared: &[Ident], name: &str) -> (Type, bool) {
    let mut ty = ty.clone();
    let mut visitor = Borrows {
        declared,
        name,
        found: false,
    };
    visitor.visit_type_mut(&mut ty);
    (ty, visitor.found)
}

struct Borrows<'a> {
    declared: &'a [Ident],
    name: &'a str,
    found: bool,
}

impl VisitMut for Borrows<'_> {
    fn visit_lifetime_mut(&mut self, lifetime: &mut Lifetime) {
        if lifetime.ident == "_" || self.declared.contains(&lifetime.ident) {
            *lifetime = Lifetime::new(self.name, lifetime.span());
            self.found = true;
        }
    }

    fn visit_type_reference_mut(&mut self, reference: &mut TypeReference) {
        if reference.lifetime.is_none() {
            reference.lifetime = Some(Lifetime::new(self.name, reference.and_token.span));
            self.found = true;
        }
        visit_mut::visit_type_reference_mut(self, reference);
    }

    // Lifetimes left out within these are their own, not the argument's.
    fn visit_type_fn_ptr_mut(&mut self, _: &mut TypeFnPtr) {}

    fn visit_parenthesized_generic_arguments_mut(&mut self, _: &mut ParenthesizedGenericArguments) {
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use quote::ToTokens;

    fn rewritten(ty: &str, declared: &[&str]) -> (String, bool) {
        let declared: Vec<Ident> = declared
            .iter()
            .map(|d| Ident::new(d, Span::call_site()))
            .collect();
        let (ty, borrows) = rewrite(&syn::parse_str(ty).unwrap(), &declared);
        (ty.to_token_stream().to_string(), borrows)
    }

    #[test]
    fn borrowed_lifetimes_are_named() {
        assert_eq!(
            rewritten("Order<'_>", &[]),
            ("Order < '__rpc >".into(), true)
        );
        assert_eq!(
            rewritten("Order<'a>", &["a"]),
            ("Order < '__rpc >".into(), true)
        );
        assert_eq!(rewritten("&str", &[]), ("& '__rpc str".into(), true));
        assert_eq!(
            rewritten("(&[u8], Option<Line<'_>>)", &[]),
            ("(& '__rpc [u8] , Option < Line < '__rpc > >)".into(), true)
        );
    }

    #[test]
    fn replies_are_named_apart() {
        let declared = [Ident::new("t", Span::call_site())];
        let (ty, borrows) = rewrite_as(&syn::parse_str("&'t str").unwrap(), &declared, "'_");
        assert_eq!(
            (ty.to_token_stream().to_string(), borrows),
            ("& '_ str".into(), true)
        );
        let (ty, _) = rewrite_as(&syn::parse_str("Order<'_>").unwrap(), &[], REPLY_LIFETIME);
        assert_eq!(ty.to_token_stream().to_string(), "Order < '__rpc_reply >");
    }

    #[test]
    fn owned_types_are_left_alone() {
        assert_eq!(rewritten("String", &[]), ("String".into(), false));
        assert_eq!(
            rewritten("&'static str", &[]),
            ("& 'static str".into(), false)
        );
        assert_eq!(
            rewritten("Box<dyn Fn(&str) + Send>", &[]),
            ("Box < dyn Fn (& str) + Send >".into(), false)
        );
        assert_eq!(rewritten("fn(&str)", &[]), ("fn (& str)".into(), false));
    }
}
