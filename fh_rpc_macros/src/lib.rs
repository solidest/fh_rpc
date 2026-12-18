#![forbid(unsafe_code)]
use proc_macro::TokenStream;
use proc_macro2::Span;
use quote::{format_ident, quote};
use syn::visit::{self, Visit};
use syn::visit_mut::VisitMut;
use syn::{
    parse_macro_input, Attribute, FnArg, GenericArgument, Ident, ItemTrait, LitStr, PatType,
    PathArguments, ReturnType, TraitItem, TraitItemFn, Type,
};

struct ElidedLifetimeDetector {
    found: bool,
}

impl<'ast> Visit<'ast> for ElidedLifetimeDetector {
    fn visit_lifetime(&mut self, l: &'ast syn::Lifetime) {
        if l.ident == "_" {
            self.found = true;
        }
        visit::visit_lifetime(self, l);
    }
}

struct InputLifetimeCollector {
    seen: Vec<Ident>,
}

impl InputLifetimeCollector {
    fn new() -> Self {
        InputLifetimeCollector { seen: Vec::new() }
    }

    fn push(&mut self, ident: Ident) {
        if ident != "_" && !self.seen.contains(&ident) {
            self.seen.push(ident);
        }
    }
}

impl<'ast> Visit<'ast> for InputLifetimeCollector {
    fn visit_lifetime(&mut self, l: &'ast syn::Lifetime) {
        self.push(l.ident.clone());
        visit::visit_lifetime(self, l);
    }
}

struct ImplTraitDetector {
    found: bool,
}

impl<'ast> Visit<'ast> for ImplTraitDetector {
    fn visit_type_impl_trait(&mut self, node: &'ast syn::TypeImplTrait) {
        self.found = true;
        visit::visit_type_impl_trait(self, node);
    }
}

struct ReplaceLifetime {
    fresh: Ident,
}

impl VisitMut for ReplaceLifetime {
    fn visit_lifetime_mut(&mut self, l: &mut syn::Lifetime) {
        if l.ident == "_" {
            l.ident = self.fresh.clone();
        }
    }
}

struct ElideLifetimes;

impl VisitMut for ElideLifetimes {
    fn visit_lifetime_mut(&mut self, l: &mut syn::Lifetime) {
        if l.ident != "static" && l.ident != "_" {
            l.ident = Ident::new("_", l.span());
        }
    }
}

struct FreshLifetimes {
    used: Vec<Ident>,
    created: Vec<syn::Lifetime>,
    next: u32,
}

impl FreshLifetimes {
    fn with_used(used: Vec<Ident>) -> Self {
        FreshLifetimes {
            used,
            created: Vec::new(),
            next: 0,
        }
    }

    fn fresh(&mut self) -> syn::Lifetime {
        loop {
            let name = if self.next == 0 {
                "__fh_rpc_a".to_string()
            } else {
                format!("__fh_rpc_a{}", self.next)
            };
            self.next = self.next.saturating_add(1);
            let ident = Ident::new(&name, Span::call_site());
            if self.used.contains(&ident) {
                continue;
            }
            self.used.push(ident.clone());
            let lt = syn::Lifetime::new(&format!("'{}", ident), Span::call_site());
            self.created.push(lt.clone());
            return lt;
        }
    }
}

impl VisitMut for FreshLifetimes {
    fn visit_lifetime_mut(&mut self, l: &mut syn::Lifetime) {
        if l.ident == "_" {
            *l = self.fresh();
        }
    }
}

fn elide_lifetimes_in_type(ty: &mut Type) {
    let mut e = ElideLifetimes;
    e.visit_type_mut(ty);
}

fn replace_lifetimes_in_type(ty: &mut Type, fresh: &Ident) {
    let mut r = ReplaceLifetime {
        fresh: fresh.clone(),
    };
    r.visit_type_mut(ty);
}

fn generic_type_arg(ty: &Type) -> Option<Type> {
    match ty {
        Type::Path(tp) => {
            let seg = tp.path.segments.last()?;
            if let PathArguments::AngleBracketed(args) = &seg.arguments {
                for a in &args.args {
                    if let GenericArgument::Type(t) = a {
                        return Some(t.clone());
                    }
                }
            }
            None
        }
        _ => None,
    }
}

fn is_named(ty: &Type, name: &str) -> bool {
    let Type::Path(tp) = ty else {
        return false;
    };
    let Some(last) = tp.path.segments.last() else {
        return false;
    };
    if last.ident != name {
        return false;
    }
    if tp.path.segments.len() == 1 {
        return true;
    }
    let first = tp.path.segments.first().map(|s| s.ident.to_string());
    matches!(
        first.as_deref(),
        Some("fh_rpc") | Some("fh_data") | Some("std") | Some("core")
    )
}

fn ident_base(ident: &Ident) -> String {
    let text = ident.to_string();
    text.strip_prefix("r#").unwrap_or(&text).to_string()
}

fn extract_result_ok(ty: &Type) -> Option<Type> {
    if !is_named(ty, "Result") {
        return None;
    }
    let Type::Path(tp) = ty else { return None };
    let seg = tp.path.segments.last()?;
    let PathArguments::AngleBracketed(args) = &seg.arguments else {
        return None;
    };
    for a in &args.args {
        if let GenericArgument::Type(t) = a {
            return Some(t.clone());
        }
    }
    None
}

#[derive(Debug, Default, Clone)]
struct MethodAttrs {
    idempotent: bool,
    default_deadline_ms: Option<u64>,
    compression: Option<String>,
}

#[derive(Debug)]
struct ParsedMethod {
    original: TraitItemFn,
    mode: Mode,
    req_ty: Type,
    resp_ty: Type,
    normalized: TraitItemFn,
    docs: Vec<Attribute>,
    method_attrs: MethodAttrs,
}

fn parse_method_attrs(
    attrs: &[Attribute],
    mode: Mode,
) -> Result<(MethodAttrs, Vec<Attribute>), syn::Error> {
    let mut parsed = MethodAttrs::default();
    let mut docs = Vec::new();
    for attr in attrs {
        if attr.path().is_ident("fh_rpc") {
            attr.parse_nested_meta(|meta| {
                if meta.path.is_ident("idempotent") {
                    if mode != Mode::Unary {
                        return Err(meta.error(
                            "fh_rpc(idempotent) is only valid on unary methods",
                        ));
                    }
                    parsed.idempotent = true;
                    Ok(())
                } else if meta.path.is_ident("default_deadline_ms") {
                    let value: syn::LitInt = meta.value()?.parse()?;
                    let ms: u64 = value.base10_parse()?;
                    if ms == 0 {
                        return Err(meta.error("default_deadline_ms must be >= 1"));
                    }
                    parsed.default_deadline_ms = Some(ms);
                    Ok(())
                } else if meta.path.is_ident("compression") {
                    let value: LitStr = meta.value()?.parse()?;
                    let alg = value.value();
                    match alg.as_str() {
                        "gzip" | "zstd" | "none" => {}
                        other => {
                            return Err(meta.error(format!(
                                "unsupported compression policy '{other}'; expected gzip, zstd or none"
                            )))
                        }
                    }
                    parsed.compression = Some(alg);
                    Ok(())
                } else {
                    Err(meta.error(
                        "unsupported fh_rpc method attribute; expected idempotent, default_deadline_ms or compression",
                    ))
                }
            })?;
        } else {
            docs.push(attr.clone());
        }
    }
    Ok((parsed, docs))
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Mode {
    Unary,
    ServerStream,
    ClientStream,
    Bidi,
}

impl Mode {
    fn call_mode_tokens(self) -> proc_macro2::TokenStream {
        match self {
            Mode::Unary => quote!(fh_rpc::CallMode::Unary),
            Mode::ServerStream => quote!(fh_rpc::CallMode::ServerStream),
            Mode::ClientStream => quote!(fh_rpc::CallMode::ClientStream),
            Mode::Bidi => quote!(fh_rpc::CallMode::Bidi),
        }
    }
}

fn parse_method(
    method: &TraitItemFn,
    service_name: &str,
    trait_lifetimes: &[Ident],
) -> Result<ParsedMethod, syn::Error> {
    // Method-level type/const generics cannot be dispatched without concrete
    // wire types; reject them explicitly rather than emitting invalid code.
    for param in &method.sig.generics.params {
        match param {
            syn::GenericParam::Type(_) | syn::GenericParam::Const(_) => {
                return Err(syn::Error::new_spanned(
                    param,
                    "generic service methods are not supported; use concrete request/response types",
                ));
            }
            syn::GenericParam::Lifetime(_) => {}
        }
    }
    let sig = &method.sig;
    for arg in &sig.inputs {
        if let FnArg::Typed(PatType { ty, .. }) = arg {
            let mut detector = ImplTraitDetector { found: false };
            detector.visit_type(ty);
            if detector.found {
                return Err(syn::Error::new_spanned(
                    ty,
                    "impl Trait in service method signatures is not supported; use concrete request/response types",
                ));
            }
        }
    }
    if let ReturnType::Type(_, ty) = &sig.output {
        let mut detector = ImplTraitDetector { found: false };
        detector.visit_type(ty);
        if detector.found {
            return Err(syn::Error::new_spanned(
                ty,
                "impl Trait in service method signatures is not supported; use concrete request/response types",
            ));
        }
    }
    let receiver_ok = matches!(
        sig.inputs.first(),
        Some(FnArg::Receiver(recv))
            if recv.reference.is_some()
                && recv.mutability.is_none()
                && recv.colon_token.is_none()
    );
    if !receiver_ok {
        return Err(syn::Error::new_spanned(
            sig,
            "service methods must take &self (shared immutable receiver)",
        ));
    }
    let mut req_stream_ty: Option<Type> = None;
    let mut sink_ty: Option<Type> = None;
    let mut regular_args: Vec<Type> = Vec::new();
    for arg in &sig.inputs {
        let FnArg::Typed(PatType { ty, .. }) = arg else {
            continue;
        };
        if is_named(ty, "RequestStream") {
            let inner = generic_type_arg(ty).ok_or_else(|| {
                syn::Error::new_spanned(
                    ty,
                    "RequestStream must carry a message type parameter: RequestStream<Req>",
                )
            })?;
            req_stream_ty = Some(inner);
        } else if is_named(ty, "ResponseSink") {
            let inner = generic_type_arg(ty).ok_or_else(|| {
                syn::Error::new_spanned(
                    ty,
                    "ResponseSink must carry a message type parameter: ResponseSink<Resp>",
                )
            })?;
            sink_ty = Some(inner);
        } else {
            regular_args.push((**ty).clone());
        }
    }
    let has_stream = req_stream_ty.is_some();
    let has_sink = sink_ty.is_some();
    let mode = match (has_stream, has_sink) {
        (true, true) => Mode::Bidi,
        (true, false) => Mode::ClientStream,
        (false, true) => Mode::ServerStream,
        (false, false) => Mode::Unary,
    };
    let ret_ty = match &sig.output {
        ReturnType::Type(_, ty) => (**ty).clone(),
        ReturnType::Default => {
            return Err(syn::Error::new_spanned(
                sig,
                "service methods must return Result<_, RpcError>",
            ))
        }
    };
    let ok_ty = extract_result_ok(&ret_ty).ok_or_else(|| {
        syn::Error::new_spanned(&ret_ty, "service methods must return Result<_, RpcError>")
    })?;
    let req_ty = match mode {
        Mode::Unary | Mode::ServerStream => {
            if regular_args.len() != 1 {
                return Err(syn::Error::new_spanned(
                    sig,
                    "unary/server-stream methods take exactly one request parameter",
                ));
            }
            regular_args[0].clone()
        }
        Mode::ClientStream | Mode::Bidi => {
            if !regular_args.is_empty() {
                return Err(syn::Error::new_spanned(
                    sig,
                    "client-stream/bidi methods take the request as RequestStream<Req>",
                ));
            }
            req_stream_ty.clone().unwrap_or_else(parse_quote_unit)
        }
    };
    let resp_ty = match mode {
        Mode::Unary | Mode::ClientStream => ok_ty.clone(),
        Mode::ServerStream | Mode::Bidi => {
            if !is_named(&ok_ty, "()") && !matches!(&ok_ty, Type::Tuple(t) if t.elems.is_empty()) {
                return Err(syn::Error::new_spanned(
                    &ok_ty,
                    "streaming methods with ResponseSink must return Result<(), RpcError>",
                ));
            }
            sink_ty.clone().unwrap_or_else(parse_quote_unit)
        }
    };
    let _ = service_name;
    let (method_attrs, docs) = parse_method_attrs(&method.attrs, mode)?;

    // Build normalized trait method. Choose a fresh lifetime name that cannot
    // collide with any lifetime already in scope on the method or trait.
    let method_lifetimes: Vec<syn::Lifetime> = method
        .sig
        .generics
        .lifetimes()
        .map(|lp| lp.lifetime.clone())
        .collect();
    let mut norm = method.clone();
    norm.default = None;
    norm.attrs = docs.clone();
    norm.semi_token = Some(Default::default());
    norm.sig.asyncness = None;
    let orig_ret = match norm.sig.output.clone() {
        ReturnType::Type(_, ty) => *ty,
        ReturnType::Default => syn::parse_quote!(()),
    };
    // Desugar elided (`'_`) lifetimes independently per input type. Each
    // input placeholder gets its own lifetime parameter, while return-position
    // placeholders follow Rust elision: with exactly one input lifetime they
    // reuse it, otherwise each gets a fresh lifetime. Explicit lifetimes are
    // never rewritten.
    let mut used: Vec<Ident> = trait_lifetimes.to_vec();
    used.extend(method_lifetimes.iter().map(|l| l.ident.clone()));
    let mut elider = FreshLifetimes::with_used(used);
    for arg in &mut norm.sig.inputs {
        if let FnArg::Typed(pat) = arg {
            elider.visit_type_mut(&mut pat.ty);
        }
    }
    // Collect only lifetimes that actually occur in the input parameter types;
    // declared-but-unused lifetimes (e.g. `<'a, 'b>` with only `Doc<'_>`)
    // must not affect output elision.
    let mut input_lifetimes = InputLifetimeCollector::new();
    for arg in &norm.sig.inputs {
        if let FnArg::Typed(pat) = arg {
            input_lifetimes.visit_type(&pat.ty);
        }
    }
    let mut ret_detector = ElidedLifetimeDetector { found: false };
    ret_detector.visit_type(&orig_ret);
    let mut orig_ret_for_bound = orig_ret;
    if ret_detector.found {
        if input_lifetimes.seen.len() == 1 {
            let ident = input_lifetimes.seen[0].clone();
            replace_lifetimes_in_type(&mut orig_ret_for_bound, &ident);
        } else {
            elider.visit_type_mut(&mut orig_ret_for_bound);
        }
    }
    // Rust requires lifetime generic parameters before type/const parameters;
    // insert synthetic lifetimes after existing lifetime params (if any).
    if !elider.created.is_empty() {
        let mut params: Vec<syn::GenericParam> =
            norm.sig.generics.params.clone().into_iter().collect();
        let insert_at = params
            .iter()
            .take_while(|p| matches!(p, syn::GenericParam::Lifetime(_)))
            .count();
        for (idx, lt) in elider.created.iter().enumerate() {
            params.insert(
                insert_at + idx,
                syn::GenericParam::Lifetime(syn::LifetimeParam::new(lt.clone())),
            );
        }
        norm.sig.generics.params = params.into_iter().collect();
    }
    // Ensure the future is Send. RPITIT captures the method's lifetime
    // parameters; adding an artificial `+ 'a` bound here would incorrectly
    // tie the future to the first explicit lifetime and break delegation.
    norm.sig.output = syn::parse_quote!(
        -> impl ::core::future::Future<Output = #orig_ret_for_bound> + ::core::marker::Send
    );

    Ok(ParsedMethod {
        original: method.clone(),
        mode,
        req_ty,
        resp_ty,
        normalized: norm,
        docs,
        method_attrs,
    })
}

fn parse_quote_unit() -> Type {
    syn::parse_quote!(())
}

fn to_snake_case(name: &str) -> String {
    let name = name.strip_prefix("r#").unwrap_or(name);
    let mut out = String::new();
    let chars: Vec<char> = name.chars().collect();
    for (i, c) in chars.iter().enumerate() {
        if c.is_uppercase() {
            if i > 0 {
                let prev = chars[i - 1];
                let next_lower = chars.get(i + 1).map(|n| n.is_lowercase()).unwrap_or(false);
                if prev.is_lowercase()
                    || prev.is_ascii_digit()
                    || (prev.is_uppercase() && next_lower)
                {
                    out.push('_');
                }
            }
            out.extend(c.to_lowercase());
        } else {
            out.push(*c);
        }
    }
    out
}

fn owned_type(ty: &Type) -> proc_macro2::TokenStream {
    if is_named(ty, "Doc") {
        quote!(::fh_rpc::DocBuf)
    } else {
        let mut elided = ty.clone();
        elide_lifetimes_in_type(&mut elided);
        quote!(<#elided as ::fh_rpc::ServerMessage>::Owned)
    }
}

type ServiceAttrs = (Option<String>, Option<String>, Vec<Attribute>);

fn parse_service_attrs(attrs: &[Attribute]) -> Result<ServiceAttrs, syn::Error> {
    let mut name = None;
    let mut register_fn = None;
    let mut kept = Vec::new();
    for attr in attrs {
        if attr.path().is_ident("fh_rpc") {
            attr.parse_nested_meta(|meta| {
                if meta.path.is_ident("name") {
                    let v: LitStr = meta.value()?.parse()?;
                    name = Some(v.value());
                    Ok(())
                } else if meta.path.is_ident("register_fn") {
                    let v: LitStr = meta.value()?.parse()?;
                    register_fn = Some(v.value());
                    Ok(())
                } else {
                    Err(meta.error("unsupported fh_rpc attribute; expected name or register_fn"))
                }
            })?;
        } else {
            kept.push(attr.clone());
        }
    }
    Ok((name, register_fn, kept))
}

fn parse_macro_args(attr: TokenStream) -> Result<(Option<String>, Option<String>), syn::Error> {
    let mut name = None;
    let mut register_fn = None;
    if attr.is_empty() {
        return Ok((name, register_fn));
    }
    let ts: proc_macro2::TokenStream = attr.into();
    let parser = syn::meta::parser(|meta| {
        if meta.path.is_ident("name") {
            let v: LitStr = meta.value()?.parse()?;
            name = Some(v.value());
        } else if meta.path.is_ident("register_fn") {
            let v: LitStr = meta.value()?.parse()?;
            register_fn = Some(v.value());
        } else {
            return Err(meta.error("unsupported service attribute"));
        }
        Ok(())
    });
    syn::parse::Parser::parse2(parser, ts)?;
    Ok((name, register_fn))
}

fn compile_error(msg: &str) -> TokenStream {
    syn::Error::new(Span::call_site(), msg)
        .to_compile_error()
        .into()
}

#[proc_macro_attribute]
pub fn service(attr: TokenStream, item: TokenStream) -> TokenStream {
    let (attr_name, mut register_override) = match parse_macro_args(attr) {
        Ok(v) => v,
        Err(e) => return e.to_compile_error().into(),
    };
    let trait_item = parse_macro_input!(item as ItemTrait);
    let (inner_name, inner_register, trait_attrs) = match parse_service_attrs(&trait_item.attrs) {
        Ok(v) => v,
        Err(e) => return e.to_compile_error().into(),
    };
    let trait_ident_str = trait_item.ident.to_string();
    let trait_base = trait_ident_str
        .strip_prefix("r#")
        .unwrap_or(&trait_ident_str);
    let service_name = attr_name
        .or(inner_name)
        .unwrap_or_else(|| trait_base.to_string());
    if service_name.is_empty() || service_name.contains('/') {
        return compile_error("service name must be non-empty and must not contain '/'");
    }
    if service_name == "__fh_rpc" || service_name.starts_with("__fh_rpc/") {
        return compile_error("service name must not use the reserved __fh_rpc/ route prefix");
    }
    if register_override.is_none() {
        register_override = inner_register;
    }
    if let Some(param) = trait_item.generics.params.first() {
        return match param {
            syn::GenericParam::Lifetime(_) => compile_error(
                "service traits with lifetime generic parameters are not supported; use concrete types",
            ),
            syn::GenericParam::Type(_) | syn::GenericParam::Const(_) => compile_error(
                "service traits with type or const generic parameters are not supported; use concrete types",
            ),
        };
    }
    let trait_ident = trait_item.ident.clone();
    let vis = trait_item.vis.clone();
    let snake = to_snake_case(&trait_ident.to_string());
    let module_ident = format_ident!("__fh_rpc_{}", snake, span = trait_ident.span());
    let client_ident = format_ident!("{}Client", trait_base, span = trait_ident.span());
    let service_struct_ident = format_ident!("{}Service", trait_base, span = trait_ident.span());
    let register_ident = match register_override {
        Some(name) => match syn::parse_str::<Ident>(&name) {
            Ok(id) => id,
            Err(_) => return compile_error("register_fn must be a valid Rust identifier"),
        },
        None => format_ident!("register_{}", snake),
    };
    let trait_lifetimes: Vec<Ident> = trait_item
        .generics
        .lifetimes()
        .map(|lp| lp.lifetime.ident.clone())
        .collect();

    let mut parsed_methods = Vec::new();
    let mut normalized_items: Vec<TraitItem> = Vec::new();
    // Preserve any non-function items and other functions' attrs.
    for item in &trait_item.items {
        match item {
            TraitItem::Fn(m) => match parse_method(m, &service_name, &trait_lifetimes) {
                Ok(p) => {
                    let mut norm = p.normalized.clone();
                    // Keep all original function items in order.
                    normalized_items.push(TraitItem::Fn(norm.clone()));
                    let _ = &mut norm;
                    parsed_methods.push(p);
                }
                Err(e) => return e.to_compile_error().into(),
            },
            other => normalized_items.push(other.clone()),
        }
    }

    // Trait supertraits: ensure Send + Sync + 'static.
    let mut supertraits = trait_item.supertraits.clone();
    let has_bound =
        |name: &str, st: &syn::punctuated::Punctuated<syn::TypeParamBound, syn::Token![+]>| {
            st.iter().any(|b| match b {
                syn::TypeParamBound::Trait(tb) => tb
                    .path
                    .segments
                    .last()
                    .map(|s| s.ident == name)
                    .unwrap_or(false),
                _ => false,
            })
        };
    if !has_bound("Send", &supertraits) {
        supertraits.push(syn::parse_quote!(::core::marker::Send));
    }
    if !has_bound("Sync", &supertraits) {
        supertraits.push(syn::parse_quote!(::core::marker::Sync));
    }
    let has_static = supertraits
        .iter()
        .any(|b| matches!(b, syn::TypeParamBound::Lifetime(l) if l.ident == "static"));
    if !has_static {
        supertraits.push(syn::parse_quote!('static));
    }

    let trait_generics = &trait_item.generics;
    let trait_where = &trait_item.generics.where_clause;
    let trait_unsafety = &trait_item.unsafety;
    let trait_colon = if supertraits.is_empty() {
        quote!()
    } else {
        quote!(: #supertraits)
    };
    let trait_vis = vis.clone();
    let trait_attrs_tokens = quote!(#(#trait_attrs)*);
    let trait_name_lit = LitStr::new(&service_name, Span::call_site());

    let normalized_trait = quote! {
        #trait_attrs_tokens
        #trait_vis #trait_unsafety trait #trait_ident #trait_generics #trait_colon #trait_where {
            #(#normalized_items)*
        }
    };

    // Generate client methods.
    let mut client_methods = Vec::new();
    for m in &parsed_methods {
        let method_ident = m.original.sig.ident.clone();
        let method_base = ident_base(&method_ident);
        let with_ident = format_ident!("{}_with", method_base, span = method_ident.span());
        let route = format!("{service_name}/{method_base}");
        let route_lit = LitStr::new(&route, Span::call_site());
        let resp_owned = owned_type(&m.resp_ty);
        let req_owned = owned_type(&m.req_ty);
        let mode = m.mode;
        let method_docs = &m.docs;
        let mut attr_stmts = Vec::new();
        if let Some(ms) = m.method_attrs.default_deadline_ms {
            attr_stmts.push(quote! {
                if __opts.deadline.is_none() {
                    __opts = __opts.with_deadline(::core::time::Duration::from_millis(#ms));
                }
            });
        }
        if m.method_attrs.idempotent {
            attr_stmts.push(quote! {
                __opts = __opts.with_idempotent(true);
            });
        }
        if let Some(alg) = &m.method_attrs.compression {
            if alg != "none" {
                let alg_ident = if alg == "gzip" {
                    quote!(::fh_rpc::CompressionAlgorithm::Gzip)
                } else {
                    quote!(::fh_rpc::CompressionAlgorithm::Zstd)
                };
                attr_stmts.push(quote! {
                    __opts = __opts.with_compression_preference(#alg_ident);
                });
            }
        }
        match mode {
            Mode::Unary => {
                client_methods.push(quote! {
                    #(#method_docs)*
                    pub async fn #method_ident(
                        &self,
                        req: impl ::fh_rpc::Encode + ::core::marker::Send,
                    ) -> ::core::result::Result<#resp_owned, ::fh_rpc::RpcError> {
                        self.#with_ident(::fh_rpc::CallOptions::default(), req).await
                    }
                    #(#method_docs)*
                    pub async fn #with_ident(
                        &self,
                        opts: ::fh_rpc::CallOptions,
                        req: impl ::fh_rpc::Encode + ::core::marker::Send,
                    ) -> ::core::result::Result<#resp_owned, ::fh_rpc::RpcError> {
                        let mut __opts = opts;
                        #(#attr_stmts)*
                        let __bytes = self.inner.encode_request(&req)?;
                        drop(req);
                        self.inner
                            .call_unary_decoded::<#resp_owned>(#route_lit, __bytes, __opts)
                            .await
                    }
                });
            }
            Mode::ServerStream => {
                client_methods.push(quote! {
                    #(#method_docs)*
                    pub async fn #method_ident(
                        &self,
                        req: impl ::fh_rpc::Encode + ::core::marker::Send,
                    ) -> ::core::result::Result<
                        ::fh_rpc::ResponseStream<#resp_owned>,
                        ::fh_rpc::RpcError,
                    > {
                        self.#with_ident(::fh_rpc::CallOptions::default(), req).await
                    }
                    #(#method_docs)*
                    pub async fn #with_ident(
                        &self,
                        opts: ::fh_rpc::CallOptions,
                        req: impl ::fh_rpc::Encode + ::core::marker::Send,
                    ) -> ::core::result::Result<
                        ::fh_rpc::ResponseStream<#resp_owned>,
                        ::fh_rpc::RpcError,
                    > {
                        let mut __opts = opts;
                        #(#attr_stmts)*
                        let __bytes = self.inner.encode_request(&req)?;
                        drop(req);
                        self.inner
                            .start_server_stream::<#resp_owned>(#route_lit, __bytes, __opts)
                            .await
                    }
                });
            }
            Mode::ClientStream => {
                client_methods.push(quote! {
                    #(#method_docs)*
                    pub async fn #method_ident(
                        &self,
                    ) -> ::core::result::Result<
                        ::fh_rpc::ClientStreamCall<#resp_owned>,
                        ::fh_rpc::RpcError,
                    > {
                        self.#with_ident(::fh_rpc::CallOptions::default()).await
                    }
                    #(#method_docs)*
                    pub async fn #with_ident(
                        &self,
                        opts: ::fh_rpc::CallOptions,
                    ) -> ::core::result::Result<
                        ::fh_rpc::ClientStreamCall<#resp_owned>,
                        ::fh_rpc::RpcError,
                    > {
                        let mut __opts = opts;
                        #(#attr_stmts)*
                        self.inner
                            .start_client_stream::<#resp_owned>(#route_lit, __opts)
                            .await
                    }
                });
            }
            Mode::Bidi => {
                client_methods.push(quote! {
                    #(#method_docs)*
                    pub async fn #method_ident(
                        &self,
                    ) -> ::core::result::Result<
                        ::fh_rpc::BidiCall<#req_owned, #resp_owned>,
                        ::fh_rpc::RpcError,
                    > {
                        self.#with_ident(::fh_rpc::CallOptions::default()).await
                    }
                    #(#method_docs)*
                    pub async fn #with_ident(
                        &self,
                        opts: ::fh_rpc::CallOptions,
                    ) -> ::core::result::Result<
                        ::fh_rpc::BidiCall<#req_owned, #resp_owned>,
                        ::fh_rpc::RpcError,
                    > {
                        let mut __opts = opts;
                        #(#attr_stmts)*
                        self.inner
                            .start_bidi::<#req_owned, #resp_owned>(#route_lit, __opts)
                            .await
                    }
                });
            }
        }
    }

    // Generate dispatch functions.
    let mut dispatch_fns = Vec::new();
    let mut method_descriptors = Vec::new();
    for m in &parsed_methods {
        let method_ident = m.original.sig.ident.clone();
        let method_base = ident_base(&method_ident);
        let dispatch_ident =
            format_ident!("__dispatch_{}", method_base, span = method_ident.span());
        let method_name_lit = LitStr::new(&method_base, Span::call_site());
        let mode = m.mode;
        let mut req_ty_owned = m.req_ty.clone();
        elide_lifetimes_in_type(&mut req_ty_owned);
        let mut resp_ty_owned = m.resp_ty.clone();
        elide_lifetimes_in_type(&mut resp_ty_owned);
        let req_ty = &req_ty_owned;
        let resp_ty = &resp_ty_owned;
        let body = match mode {
            Mode::Unary => quote! {
                let __msg = __call.recv_unary_message().await?;
                let __req = <#req_ty as ::fh_rpc::Decode>::decode(__msg.as_slice())
                    .map_err(|e| {
                        ::fh_rpc::RpcError::local_message(
                            ::fh_rpc::StatusCode::InvalidArgument,
                            ::std::format!("request decoding failed: {e}"),
                        )
                    })?;
                let __resp = __service.#method_ident(__req).await?;
                __call.send_message(&__resp).await?;
                Ok(())
            },
            Mode::ServerStream => quote! {
                let __msg = __call
                    .recv_message()
                    .await?
                    .ok_or_else(|| {
                        ::fh_rpc::RpcError::local_message(
                            ::fh_rpc::StatusCode::InvalidArgument,
                            "missing request message",
                        )
                    })?;
                let __req = <#req_ty as ::fh_rpc::Decode>::decode(__msg.as_slice())
                    .map_err(|e| {
                        ::fh_rpc::RpcError::local_message(
                            ::fh_rpc::StatusCode::InvalidArgument,
                            ::std::format!("request decoding failed: {e}"),
                        )
                    })?;
                let __tx = ::fh_rpc::ResponseSink::<#resp_ty>::new(__call.clone());
                __service.#method_ident(__req, __tx).await?;
                Ok(())
            },
            Mode::ClientStream => quote! {
                let __stream = ::fh_rpc::RequestStream::<#req_ty>::new(__call.clone());
                let __resp = __service.#method_ident(__stream).await?;
                __call.send_message(&__resp).await?;
                Ok(())
            },
            Mode::Bidi => quote! {
                let __stream = ::fh_rpc::RequestStream::<#req_ty>::new(__call.clone());
                let __tx = ::fh_rpc::ResponseSink::<#resp_ty>::new(__call.clone());
                __service.#method_ident(__stream, __tx).await?;
                Ok(())
            },
        };
        dispatch_fns.push(quote! {
            fn #dispatch_ident<S: #trait_ident + 'static>(
                __svc_any: ::std::sync::Arc<dyn ::std::any::Any + ::core::marker::Send + ::core::marker::Sync>,
                __call: ::fh_rpc::ServerCall,
            ) -> ::std::pin::Pin<
                ::std::boxed::Box<
                    dyn ::core::future::Future<Output = ()> + ::core::marker::Send + 'static,
                >,
            > {
                ::std::boxed::Box::pin(async move {
                    let __service: ::std::sync::Arc<S> =
                        match __svc_any.downcast::<S>() {
                            Ok(__arc) => __arc,
                            Err(_) => {
                                let __err = ::fh_rpc::RpcError::internal()
                                    .with_message("service type mismatch");
                                let _ = __call.finish_error(&__err).await;
                                return;
                            }
                        };
                    let __result: ::core::result::Result<(), ::fh_rpc::RpcError> = async {
                        #body
                    }
                    .await;
                    match __result {
                        Ok(()) => {
                            let _ = __call.finish_ok().await;
                        }
                        Err(__err) => {
                            let _ = __call.finish_error(&__err).await;
                        }
                    }
                })
            }
        });
        let mode_tokens = mode.call_mode_tokens();
        method_descriptors.push(quote! {
            .method(#method_name_lit, #mode_tokens, #dispatch_ident::<S>)
        });
    }

    let generated_module = quote! {
        #[allow(non_snake_case, dead_code, unused_imports, unused_variables)]
        mod #module_ident {
            use super::*;

            #[derive(Clone)]
            pub struct #client_ident {
                pub inner: ::fh_rpc::ClientHandle,
            }

            impl #client_ident {
                pub fn new(inner: ::fh_rpc::ClientHandle) -> Self {
                    Self { inner }
                }
                #(#client_methods)*
            }

            impl ::core::convert::From<::fh_rpc::ClientHandle> for #client_ident {
                fn from(inner: ::fh_rpc::ClientHandle) -> Self {
                    Self::new(inner)
                }
            }

            pub struct #service_struct_ident<S>(pub S);

            impl<S: #trait_ident + 'static> ::fh_rpc::server::ServiceSet
                for #service_struct_ident<S>
            {
                fn register_into(
                    self,
                    server: &mut ::fh_rpc::Server,
                ) -> ::core::result::Result<(), ::fh_rpc::RegisterError> {
                    #register_ident(server, self.0)
                }
            }

            #(#dispatch_fns)*

            pub fn #register_ident<S: #trait_ident + 'static>(
                server: &mut ::fh_rpc::Server,
                __service: S,
            ) -> ::core::result::Result<(), ::fh_rpc::RegisterError> {
                let __any: ::std::sync::Arc<
                    dyn ::std::any::Any + ::core::marker::Send + ::core::marker::Sync,
                > = ::std::sync::Arc::new(__service);
                let __descriptor = ::fh_rpc::ServiceDescriptor::new(
                    #trait_name_lit,
                    __any,
                )
                #(#method_descriptors)*;
                server.register_descriptor(__descriptor)
            }
        }

        #vis use #module_ident::{ #client_ident, #register_ident, #service_struct_ident };
    };

    let expanded = quote! {
        #normalized_trait
        #generated_module
    };
    expanded.into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use quote::ToTokens;
    use syn::parse_quote;

    #[test]
    fn unused_explicit_lifetimes_do_not_change_output_elision() {
        let method: TraitItemFn = parse_quote! {
            async fn m<'a, 'b>(&self, req: Doc<'_>) -> Result<Doc<'_>, RpcError>;
        };
        let parsed = parse_method(&method, "Svc", &[]).unwrap();
        let text = parsed.normalized.to_token_stream().to_string();
        assert!(
            text.contains("req : Doc < '__fh_rpc_a >"),
            "unexpected normalized signature: {text}"
        );
        assert!(
            text.contains("Result < Doc < '__fh_rpc_a > , RpcError >"),
            "output must reuse the sole input lifetime: {text}"
        );
        // Only one synthetic lifetime is needed; unused 'a/'b are preserved.
        assert!(!text.contains("__fh_rpc_a1"), "{text}");
    }

    #[test]
    fn generic_methods_are_rejected_explicitly() {
        let type_method: TraitItemFn = parse_quote! {
            async fn m<T>(&self, req: Doc<'_>) -> Result<Doc<'_>, RpcError>;
        };
        let err = parse_method(&type_method, "Svc", &[]).unwrap_err();
        assert!(
            err.to_string()
                .contains("generic service methods are not supported"),
            "unexpected type-generic diagnostic: {err}"
        );
        let const_method: TraitItemFn = parse_quote! {
            async fn m<const N: usize>(&self, req: Doc<'_>) -> Result<Doc<'_>, RpcError>;
        };
        let err = parse_method(&const_method, "Svc", &[]).unwrap_err();
        assert!(
            err.to_string()
                .contains("generic service methods are not supported"),
            "unexpected const-generic diagnostic: {err}"
        );
    }
}
