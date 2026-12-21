//! Properties of `#[rpc]`'s naming and of its expansion. The expansion is
//! checked by its structure, read back with syn: generated services are never
//! compiled here.

use super::*;
use hegel::TestCase;
use hegel::generators as gs;
use proc_macro2::TokenTree;
use syn::{Arm, Expr, ImplItem, ImplItemFn, Item, ItemEnum, ItemImpl, Pat, Stmt};

// Characters whose case mappings are unusual: several characters (`ß`, `ŉ`,
// `ﬁ`), titlecase (`ǅ`), dotless and final forms, letter numbers, uncased
// letters, and marks that may only continue an identifier.
const UNUSUAL_START: &[char] = &[
    'a', 'Z', '_', 'é', 'ß', 'ŉ', 'ǅ', 'ǆ', 'ς', 'Σ', 'ﬁ', 'ı', 'ⅸ', '日',
];
const UNUSUAL_CONTINUE: &[char] = &[
    'a', 'Z', '_', '1', 'é', 'ß', 'ŉ', 'ǅ', 'ǆ', 'ς', 'ﬁ', 'ı', 'ⅸ', '日', '\u{300}', '\u{345}',
];

/// An identifier, ASCII (maybe raw) or with unusual characters. Rejects the
/// test case if the drawn text is not an identifier, such as a keyword.
fn draw_ident(tc: &TestCase) -> Ident {
    let text = if tc.draw(gs::booleans()) {
        tc.draw(gs::from_regex(r"(r#)?[A-Za-z_][A-Za-z0-9_]{0,12}"))
    } else {
        let first = tc.draw(gs::sampled_from(UNUSUAL_START));
        let rest = tc.draw(gs::vecs(gs::sampled_from(UNUSUAL_CONTINUE)).max_size(8));
        std::iter::once(first).chain(rest).collect()
    };
    match syn::parse_str(&text) {
        Ok(ident) => ident,
        Err(_) => tc.reject(),
    }
}

#[hegel::test(test_cases = 1000)]
fn variant_names_are_identifiers_or_rejected(tc: TestCase) {
    let method = draw_ident(&tc);
    match variant_name(&method) {
        Ok(variant) => {
            let text = variant.to_string();
            let reparsed: Ident = syn::parse_str(&text).unwrap_or_else(|e| {
                panic!("`{method}` gave `{text}`, which is no identifier: {e}")
            });
            assert_eq!(reparsed, variant);
            assert!(!text.contains('_'), "`{method}` gave `{text}`");
            assert!(!text.starts_with("r#"), "`{method}` gave `{text}`");
        }
        Err(e) => {
            let e = e.to_string();
            assert!(
                e.contains("gives no usable request variant name"),
                "got {e:?}"
            );
        }
    }
}

/// A method name built from a few words, so that names often share a
/// variant: `get_all` and `getAll`, `a__b` and `a_b`, `s_s` and `ß`, `σ`
/// and `ς`.
fn draw_colliding_name(tc: &TestCase) -> Ident {
    const WORDS: &[&str] = &["get", "all", "a", "b", "x1", "s", "ß", "σ", "ς"];
    let mut name = "_".repeat(tc.draw(gs::integers::<usize>().max_value(2)));
    let words = tc.draw(gs::vecs(gs::sampled_from(WORDS)).min_size(1).max_size(3));
    for (i, word) in words.into_iter().enumerate() {
        let camel = i > 0 && tc.draw(gs::booleans());
        if camel {
            let mut chars = word.chars();
            name.extend(chars.next().into_iter().flat_map(char::to_uppercase));
            name.extend(chars);
        } else {
            if i > 0 {
                name.push_str(
                    &"_".repeat(tc.draw(gs::integers::<usize>().min_value(1).max_value(2))),
                );
            }
            name.push_str(word);
        }
    }
    name.push_str(&"_".repeat(tc.draw(gs::integers::<usize>().max_value(1))));
    match syn::parse_str(&name) {
        Ok(ident) => ident,
        Err(_) => tc.reject(),
    }
}

#[hegel::test(test_cases = 500)]
fn methods_sharing_a_variant_are_always_rejected(tc: TestCase) {
    let count = tc.draw(gs::integers::<usize>().min_value(1).max_value(6));
    let names: Vec<Ident> = (0..count)
        .map(|_| {
            if tc.draw(gs::integers::<u8>().max_value(3)) == 0 {
                draw_ident(&tc)
            } else {
                draw_colliding_name(&tc)
            }
        })
        .collect();
    let input: ItemTrait = syn::parse_quote! {
        trait Service { #(fn #names(&self);)* }
    };

    // The first method whose variant is unusable or already taken fails.
    let mut variants: Vec<(Ident, &Ident)> = Vec::new();
    let mut failure = None;
    for name in &names {
        let Ok(variant) = variant_name(name) else {
            failure = Some(format!("`{name}` gives no usable request variant name"));
            break;
        };
        if let Some((_, first)) = variants.iter().find(|(v, _)| *v == variant) {
            failure = Some(format!(
                "`{first}` and `{name}` would both be the request variant `{variant}`"
            ));
            break;
        }
        variants.push((variant, name));
    }

    match (collect_methods(&input), failure) {
        (Ok(methods), None) => {
            let got: Vec<&Ident> = methods.iter().map(|m| &m.variant).collect();
            let want: Vec<&Ident> = variants.iter().map(|(v, _)| v).collect();
            assert_eq!(got, want);
        }
        (Err(e), Some(failure)) => {
            let e = e.to_string();
            assert!(e.contains(&failure), "want {failure:?}, got {e:?}");
        }
        (Ok(_), Some(failure)) => panic!("accepted {names:?}; want {failure:?}"),
        (Err(e), None) => panic!("rejected {names:?}: {e}"),
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Arg {
    None,
    Owned,
    /// `&'_ str`.
    BorrowedRef,
    /// `Order<'_>`.
    BorrowedStruct,
}

impl Arg {
    fn tokens(self) -> TokenStream2 {
        match self {
            Self::None => quote! {},
            Self::Owned => quote! { , req: Order },
            Self::BorrowedRef => quote! { , req: &'_ str },
            Self::BorrowedStruct => quote! { , req: Order<'_> },
        }
    }

    fn borrows(self) -> bool {
        matches!(self, Self::BorrowedRef | Self::BorrowedStruct)
    }
}

/// Each way of writing a return type, by the shape it should be classified as.
#[derive(Clone, Copy, Debug)]
enum Ret {
    Default,
    Unit,
    Plain,
    Fallible,
    QualifiedFallible,
    Never,
    ParenNever,
    Infallible,
    PathInfallible,
    /// `&str`, borrowed from the reply.
    BorrowedRef,
    /// `Result<Order<'_>, Fail>`, borrowed from the reply.
    BorrowedFallible,
}

impl Ret {
    const ALL: &[Ret] = &[
        Self::Default,
        Self::Unit,
        Self::Plain,
        Self::Fallible,
        Self::QualifiedFallible,
        Self::Never,
        Self::ParenNever,
        Self::Infallible,
        Self::PathInfallible,
        Self::BorrowedRef,
        Self::BorrowedFallible,
    ];

    fn tokens(self) -> TokenStream2 {
        match self {
            Self::Default => quote! {},
            Self::Unit => quote! { -> () },
            Self::Plain => quote! { -> u32 },
            Self::Fallible => quote! { -> Result<u32, Fail> },
            Self::QualifiedFallible => quote! { -> ::std::result::Result<String, Fail> },
            Self::Never => quote! { -> Result<u32, !> },
            Self::ParenNever => quote! { -> Result<u32, (!)> },
            Self::Infallible => quote! { -> Result<u32, Infallible> },
            Self::PathInfallible => quote! { -> Result<(), core::convert::Infallible> },
            Self::BorrowedRef => quote! { -> &str },
            Self::BorrowedFallible => quote! { -> Result<Order<'_>, Fail> },
        }
    }

    fn fallible(self) -> bool {
        matches!(
            self,
            Self::Fallible | Self::QualifiedFallible | Self::BorrowedFallible
        )
    }

    fn borrows(self) -> bool {
        matches!(self, Self::BorrowedRef | Self::BorrowedFallible)
    }

    /// What the response variant should hold.
    fn reply(self) -> TokenStream2 {
        match self {
            Self::Default | Self::Unit | Self::PathInfallible => quote! { () },
            Self::Plain | Self::Never | Self::ParenNever | Self::Infallible => quote! { u32 },
            Self::Fallible => quote! { ::std::result::Result<u32, Fail> },
            Self::QualifiedFallible => quote! { ::std::result::Result<String, Fail> },
            Self::BorrowedRef => quote! { &'__rpc_reply str },
            Self::BorrowedFallible => {
                quote! { ::std::result::Result<Order<'__rpc_reply>, Fail> }
            }
        }
    }

    /// The `E` of the client's `CallError<E>`.
    fn error(self) -> &'static str {
        if self.fallible() { "Fail" } else { "!" }
    }
}

#[derive(Debug)]
struct Spec {
    name: Ident,
    variant: String,
    arg: Arg,
    ret: Ret,
    is_async: bool,
}

/// Up to six methods with distinct, usable variants. `new` is left out: it
/// would clash with the client's constructor.
fn draw_specs(tc: &TestCase, kind: Kind) -> Vec<Spec> {
    let args: &[Arg] = match kind {
        Kind::Portable => &[Arg::None, Arg::Owned, Arg::BorrowedRef, Arg::BorrowedStruct],
        Kind::Local => &[Arg::None, Arg::Owned],
    };
    // A local service's results can't borrow.
    let rets: Vec<Ret> = Ret::ALL
        .iter()
        .copied()
        .filter(|ret| matches!(kind, Kind::Portable) || !ret.borrows())
        .collect();
    let count = tc.draw(gs::integers::<usize>().max_value(6));
    let mut specs: Vec<Spec> = Vec::new();
    for _ in 0..count {
        let text = tc.draw(gs::from_regex(r"(r#)?[a-z][a-z0-9_]{0,8}"));
        let Ok(name) = syn::parse_str::<Ident>(&text) else {
            continue;
        };
        let Ok(variant) = variant_name(&name) else {
            continue;
        };
        let variant = variant.to_string();
        if name.unraw() == "new" || specs.iter().any(|s| s.variant == variant) {
            continue;
        }
        specs.push(Spec {
            name,
            variant,
            arg: tc.draw(gs::sampled_from(args)),
            ret: tc.draw(gs::sampled_from(rets.clone())),
            is_async: tc.draw(gs::booleans()),
        });
    }
    specs
}

#[hegel::test(test_cases = 300)]
fn expansions_agree_on_every_method_index(tc: TestCase) {
    let kind = if tc.draw(gs::booleans()) {
        Kind::Portable
    } else {
        Kind::Local
    };
    let specs = draw_specs(&tc, kind);
    let fns = specs.iter().map(|s| {
        let name = &s.name;
        let asyncness = s.is_async.then(|| quote! { async });
        let arg = s.arg.tokens();
        let ret = s.ret.tokens();
        quote! { #asyncness fn #name(&self #arg) #ret; }
    });
    let input: ItemTrait = syn::parse_quote! { pub trait Shop { #(#fns)* } };
    let expanded = expand_rpc(input, kind).unwrap();
    let file: syn::File = syn::parse2(expanded).unwrap();
    let e = Expansion {
        file: &file,
        specs: &specs,
    };

    e.check_methods_list();
    e.check_enums();
    e.check_method_index();
    e.check_write_request();
    e.check_read_request();
    e.check_write_reply();
    e.check_read_reply();
    e.check_dispatch();
    e.check_client();
    e.check_handler_trait();
}

/// The parsed expansion of a `Shop` trait with methods `specs`.
struct Expansion<'a> {
    file: &'a syn::File,
    specs: &'a [Spec],
}

impl Expansion<'_> {
    /// The index of the method whose variant is `variant`.
    fn index_of(&self, variant: &str) -> u32 {
        let i = self
            .specs
            .iter()
            .position(|s| s.variant == variant)
            .unwrap_or_else(|| panic!("no method has variant `{variant}`"));
        u32::try_from(i).unwrap()
    }

    fn spec(&self, index: u32) -> &Spec {
        &self.specs[usize::try_from(index).unwrap()]
    }

    fn trait_impl(&self, trait_name: &str) -> &ItemImpl {
        self.file
            .items
            .iter()
            .find_map(|item| match item {
                Item::Impl(i)
                    if i.trait_
                        .as_ref()
                        .is_some_and(|(path, _)| last_ident(path) == trait_name) =>
                {
                    Some(i)
                }
                _ => None,
            })
            .unwrap_or_else(|| panic!("no impl of `{trait_name}`"))
    }

    fn enum_named(&self, name: &str) -> &ItemEnum {
        self.file
            .items
            .iter()
            .find_map(|item| match item {
                Item::Enum(e) if e.ident == name => Some(e),
                _ => None,
            })
            .unwrap_or_else(|| panic!("no enum `{name}`"))
    }

    fn check_methods_list(&self) {
        let ImplItem::Const(methods) = item_named(self.trait_impl("ServiceRequest"), "METHODS")
        else {
            panic!("`METHODS` is not a const");
        };
        let listed: Vec<String> = flatten(quote! { #methods })
            .iter()
            .filter_map(|t| match t {
                TokenTree::Literal(lit) => Some(
                    syn::parse_str::<syn::LitStr>(&lit.to_string())
                        .unwrap()
                        .value(),
                ),
                _ => None,
            })
            .collect();
        let declared: Vec<String> = self
            .specs
            .iter()
            .map(|s| s.name.unraw().to_string())
            .collect();
        assert_eq!(listed, declared, "`METHODS` is not in declaration order");
    }

    fn check_enums(&self) {
        let request = self.enum_named("ShopRequest");
        let response = self.enum_named("ShopResponse");
        assert_eq!(
            request.generics.params.is_empty(),
            !self.specs.iter().any(|s| s.arg.borrows()),
            "the request enum has a lifetime only when an argument borrows"
        );
        assert_eq!(
            response.generics.params.is_empty(),
            !self.specs.iter().any(|s| s.ret.borrows()),
            "the response enum has a lifetime only when a result borrows"
        );
        assert_eq!(request.variants.len(), self.specs.len());
        assert_eq!(response.variants.len(), self.specs.len());
        for ((spec, req), resp) in self
            .specs
            .iter()
            .zip(&request.variants)
            .zip(&response.variants)
        {
            assert_eq!(req.ident, spec.variant);
            assert_eq!(
                req.fields.len(),
                usize::from(spec.arg != Arg::None),
                "{spec:?}"
            );
            assert_eq!(resp.ident, spec.variant);
            let held = resp.fields.iter().map(|f| &f.ty);
            assert_eq!(
                squash(quote! { #(#held),* }),
                squash(spec.ret.reply()),
                "{spec:?} replies with the wrong type"
            );
        }
    }

    fn check_method_index(&self) {
        let arms = match_arms(impl_fn(self.trait_impl("ServiceRequest"), "method_index"));
        assert_eq!(arms.len(), self.specs.len());
        let mut seen = Vec::new();
        for arm in arms {
            let variant = single(paths_after(&pat_tokens(arm), "Self"));
            let index =
                index_literal(&body_tokens(arm)).expect("`method_index` arm gives no index");
            assert_eq!(
                index,
                self.index_of(&variant),
                "`method_index` of `{variant}`"
            );
            assert_eq!(has_fields(&arm.pat), self.spec(index).arg != Arg::None);
            seen.push(index);
        }
        assert_eq!(seen, (0..).take(self.specs.len()).collect::<Vec<u32>>());
    }

    fn check_write_request(&self) {
        let arms = match_arms(impl_fn(self.trait_impl("CarryRequest"), "write_request"));
        assert_eq!(arms.len(), self.specs.len());
        for (arm, spec) in arms.iter().zip(self.specs) {
            assert_eq!(single(paths_after(&pat_tokens(arm), "Self")), spec.variant);
            assert_eq!(has_fields(&arm.pat), spec.arg != Arg::None);
        }
    }

    fn check_read_request(&self) {
        let arms = numbered(match_arms(impl_fn(
            self.trait_impl("ReadRequest"),
            "read_request",
        )));
        assert_eq!(arms.len(), self.specs.len());
        for (arm, i) in arms.iter().zip(0u32..) {
            assert_eq!(index_literal(&pat_tokens(arm)), Some(i));
            assert_eq!(
                single(paths_after(&body_tokens(arm), "Self")),
                self.spec(i).variant
            );
        }
    }

    fn check_write_reply(&self) {
        let arms = numbered(match_arms(impl_fn(
            self.trait_impl("CarryRequest"),
            "write_reply",
        )));
        let mut found = vec![(0, 0); self.specs.len()];
        for arm in arms {
            let pat = pat_tokens(arm);
            let index = index_literal(&pat).expect("`write_reply` arm has no index");
            let spec = self.spec(index);
            assert_eq!(single(paths_after(&pat, "ShopResponse")), spec.variant);
            let slot = &mut found[usize::try_from(index).unwrap()];
            match (spec.ret.fallible(), result_ctor(&pat).as_deref()) {
                (true, Some("Ok")) | (false, None) => slot.0 += 1,
                (true, Some("Err")) => slot.1 += 1,
                _ => panic!("`write_reply` arm `{pat:?}` does not fit {spec:?}"),
            }
        }
        for (spec, found) in self.specs.iter().zip(found) {
            let want = if spec.ret.fallible() { (1, 1) } else { (1, 0) };
            assert_eq!(found, want, "`write_reply` arms for {spec:?}");
        }
    }

    fn check_read_reply(&self) {
        let arms = match_arms(impl_fn(self.trait_impl("CarryRequest"), "read_reply"));
        let fallback = body_tokens(arms.last().unwrap());
        assert_eq!(paths_after(&fallback, "CarryError"), ["UnknownMethod"]);
        let mut found = vec![(0, 0); self.specs.len()];
        for arm in numbered(arms) {
            let (pat, body) = (pat_tokens(arm), body_tokens(arm));
            let index = index_literal(&pat).expect("`read_reply` arm has no index");
            let spec = self.spec(index);
            let slot = &mut found[usize::try_from(index).unwrap()];
            let variants = paths_after(&body, "ShopResponse");
            if result_ctor(&pat).as_deref() == Some("Ok") {
                assert_eq!(single(variants), spec.variant);
                slot.0 += 1;
            } else {
                assert_eq!(result_ctor(&pat).as_deref(), Some("Err"));
                if spec.ret.fallible() {
                    assert_eq!(single(variants), spec.variant);
                    assert_eq!(result_ctor(&body).as_deref(), Some("Err"));
                } else {
                    assert!(variants.is_empty(), "{spec:?} reads an error reply");
                    let wrong = paths_after(&body, "CarryError");
                    assert_eq!(wrong, ["WrongReply"], "{spec:?} has no `WrongReply` arm");
                }
                slot.1 += 1;
            }
        }
        for (spec, found) in self.specs.iter().zip(found) {
            assert_eq!(found, (1, 1), "`read_reply` arms for {spec:?}");
        }
    }

    fn check_dispatch(&self) {
        let arms = match_arms(impl_fn(self.trait_impl("ServiceDispatcher"), "dispatch"));
        assert_eq!(arms.len(), self.specs.len());
        for (arm, spec) in arms.iter().zip(self.specs) {
            let body = body_tokens(arm);
            assert_eq!(
                single(paths_after(&pat_tokens(arm), "ShopRequest")),
                spec.variant
            );
            assert_eq!(single(paths_after(&body, "ShopResponse")), spec.variant);
            assert_eq!(
                handler_calls(&body),
                [spec.name.to_string()],
                "{spec:?} calls the wrong method"
            );
            assert_eq!(has_ident(&body, "await"), spec.is_async, "{spec:?}");
        }
    }

    fn check_client(&self) {
        let client = self
            .file
            .items
            .iter()
            .find_map(|item| match item {
                Item::Impl(i)
                    if i.trait_.is_none() && squash(&i.self_ty).starts_with("ShopClient") =>
                {
                    Some(i)
                }
                _ => None,
            })
            .expect("no client impl");
        let names: Vec<String> = client
            .items
            .iter()
            .filter_map(|item| match item {
                ImplItem::Fn(f) => Some(f.sig.ident.to_string()),
                _ => None,
            })
            .collect();
        let want: Vec<String> = std::iter::once("new".to_owned())
            .chain(self.specs.iter().map(|s| s.name.to_string()))
            .collect();
        assert_eq!(names, want);

        for spec in self.specs {
            let f = impl_fn(client, &spec.name.to_string());
            let block = &f.block;
            let body = flatten(quote! { #block });
            assert_eq!(
                dedup(paths_after(&body, "ShopRequest")),
                [spec.variant.as_str()]
            );
            let ReturnType::Type(_, call) = &f.sig.output else {
                panic!("client method returns nothing")
            };
            let Type::Path(call) = call.as_ref() else {
                panic!("client method returns `{}`", squash(call))
            };
            let PathArguments::AngleBracketed(args) = &call.path.segments.last().unwrap().arguments
            else {
                panic!("`Call` has no arguments");
            };
            let marker = format!("shop_methods::{}", spec.variant);
            assert_eq!(squash(args.args.last().unwrap()), marker, "{spec:?}");

            // The marker reads the method's own reply, and fails as it does.
            let method = self.method_impl(&marker);
            let reply = impl_fn(method, "reply");
            let block = &reply.block;
            let body = flatten(quote! { #block });
            assert_eq!(
                dedup(paths_after(&body, "ShopResponse")),
                [spec.variant.as_str()]
            );
            let ImplItem::Type(error) = item_named(method, "Err") else {
                panic!("`Err` is not a type")
            };
            assert_eq!(squash(&error.ty), spec.ret.error(), "{spec:?}");

            // Only a result that borrows nothing can be awaited.
            let owned = self.file.items.iter().any(|item| {
                matches!(item, Item::Impl(i)
                    if i.trait_
                        .as_ref()
                        .is_some_and(|(path, _)| last_ident(path) == "OwnedReply")
                        && squash(&i.self_ty) == marker)
            });
            assert_eq!(owned, !spec.ret.borrows(), "{spec:?}");
        }
    }

    /// The `lateen::Method` impl for `marker`, as `shop_methods::Variant`.
    fn method_impl(&self, marker: &str) -> &ItemImpl {
        self.file
            .items
            .iter()
            .find_map(|item| match item {
                Item::Impl(i)
                    if i.trait_
                        .as_ref()
                        .is_some_and(|(path, _)| last_ident(path) == "Method")
                        && squash(&i.self_ty) == marker =>
                {
                    Some(i)
                }
                _ => None,
            })
            .unwrap_or_else(|| panic!("no `Method` impl for `{marker}`"))
    }

    fn check_handler_trait(&self) {
        let handler = self
            .file
            .items
            .iter()
            .find_map(|item| match item {
                Item::Trait(t) => Some(t),
                _ => None,
            })
            .expect("no handler trait");
        let fns: Vec<&TraitItemFn> = handler
            .items
            .iter()
            .filter_map(|item| match item {
                TraitItem::Fn(f) => Some(f),
                _ => None,
            })
            .collect();
        assert_eq!(fns.len(), self.specs.len());
        for (f, spec) in fns.into_iter().zip(self.specs) {
            assert_eq!(f.sig.ident, spec.name);
            assert!(f.sig.asyncness.is_none(), "async fns are rewritten");
            let returns_future = squash(&f.sig.output).contains("Future<Output");
            assert_eq!(returns_future, spec.is_async, "{spec:?}");
        }
    }
}

fn last_ident(path: &syn::Path) -> String {
    path.segments
        .last()
        .map(|s| s.ident.to_string())
        .unwrap_or_default()
}

fn item_named<'a>(imp: &'a ItemImpl, name: &str) -> &'a ImplItem {
    imp.items
        .iter()
        .find(|item| match item {
            ImplItem::Const(c) => c.ident == name,
            ImplItem::Fn(f) => f.sig.ident == name,
            ImplItem::Type(t) => t.ident == name,
            _ => false,
        })
        .unwrap_or_else(|| panic!("no `{name}` in the impl"))
}

fn impl_fn<'a>(imp: &'a ItemImpl, name: &str) -> &'a ImplItemFn {
    match item_named(imp, name) {
        ImplItem::Fn(f) => f,
        _ => panic!("`{name}` is not a fn"),
    }
}

/// The arms of the first `match` in `f`, looking inside lets, calls and
/// async blocks.
fn match_arms(f: &ImplItemFn) -> &[Arm] {
    fn in_stmts(stmts: &[Stmt]) -> Option<&[Arm]> {
        stmts.iter().find_map(|stmt| match stmt {
            Stmt::Local(local) => local.init.as_ref().and_then(|init| in_expr(&init.expr)),
            Stmt::Expr(expr, _) => in_expr(expr),
            _ => None,
        })
    }
    fn in_expr(expr: &Expr) -> Option<&[Arm]> {
        match expr {
            Expr::Match(m) => Some(&m.arms),
            Expr::Call(call) => call.args.iter().find_map(in_expr),
            Expr::Async(block) => in_stmts(&block.block.stmts),
            Expr::Block(block) => in_stmts(&block.block.stmts),
            Expr::Paren(paren) => in_expr(&paren.expr),
            _ => None,
        }
    }
    in_stmts(&f.block.stmts).unwrap_or_else(|| panic!("no match in `{}`", f.sig.ident))
}

/// `arms` without the catch-all `_` arm.
fn numbered(arms: &[Arm]) -> Vec<&Arm> {
    arms.iter()
        .filter(|arm| !matches!(arm.pat, Pat::Wild(_)))
        .collect()
}

fn has_fields(pat: &Pat) -> bool {
    match pat {
        Pat::TupleStruct(_) => true,
        Pat::Path(_) => false,
        _ => panic!("unexpected pattern `{}`", squash(pat)),
    }
}

fn pat_tokens(arm: &Arm) -> Vec<TokenTree> {
    let pat = &arm.pat;
    flatten(quote! { #pat })
}

fn body_tokens(arm: &Arm) -> Vec<TokenTree> {
    let body = &arm.body;
    flatten(quote! { #body })
}

/// The tokens of `ts`, with each group's contents in place of the group.
fn flatten(ts: impl IntoIterator<Item = TokenTree>) -> Vec<TokenTree> {
    let mut out = Vec::new();
    for tt in ts {
        match tt {
            TokenTree::Group(g) => out.extend(flatten(g.stream())),
            other => out.push(other),
        }
    }
    out
}

fn is_punct(tt: &TokenTree, c: char) -> bool {
    matches!(tt, TokenTree::Punct(p) if p.as_char() == c)
}

fn has_ident(tokens: &[TokenTree], name: &str) -> bool {
    tokens
        .iter()
        .any(|t| matches!(t, TokenTree::Ident(i) if i == name))
}

/// Each identifier that follows `prefix::`.
fn paths_after(tokens: &[TokenTree], prefix: &str) -> Vec<String> {
    tokens
        .windows(4)
        .filter_map(|w| match w {
            [TokenTree::Ident(p), a, b, TokenTree::Ident(name)]
                if p == prefix && is_punct(a, ':') && is_punct(b, ':') =>
            {
                Some(name.to_string())
            }
            _ => None,
        })
        .collect()
}

/// `Ok` or `Err`, if `tokens` name `Result::Ok` or `Result::Err`.
fn result_ctor(tokens: &[TokenTree]) -> Option<String> {
    let found = paths_after(tokens, "Result");
    assert!(found.len() <= 1, "several results: {found:?}");
    found.into_iter().next()
}

/// The handler methods called as `<H as Shop>::method`.
fn handler_calls(tokens: &[TokenTree]) -> Vec<String> {
    tokens
        .windows(5)
        .filter_map(|w| match w {
            [TokenTree::Ident(t), gt, a, b, TokenTree::Ident(name)]
                if t == "Shop" && is_punct(gt, '>') && is_punct(a, ':') && is_punct(b, ':') =>
            {
                Some(name.to_string())
            }
            _ => None,
        })
        .collect()
}

/// The first `u32` literal: generated method indexes are written `3u32`.
fn index_literal(tokens: &[TokenTree]) -> Option<u32> {
    tokens.iter().find_map(|t| match t {
        TokenTree::Literal(lit) => {
            let Ok(lit) = syn::parse_str::<syn::LitInt>(&lit.to_string()) else {
                return None;
            };
            (lit.suffix() == "u32").then(|| lit.base10_parse().unwrap())
        }
        _ => None,
    })
}

fn single(mut found: Vec<String>) -> String {
    assert_eq!(found.len(), 1, "want one variant, found {found:?}");
    found.remove(0)
}

fn dedup(mut found: Vec<String>) -> Vec<String> {
    found.dedup();
    found
}

/// `tokens` printed without whitespace, to compare types however they were
/// spaced.
fn squash(tokens: impl quote::ToTokens) -> String {
    tokens
        .to_token_stream()
        .to_string()
        .split_whitespace()
        .collect()
}
