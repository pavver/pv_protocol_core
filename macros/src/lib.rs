extern crate proc_macro;

use proc_macro::TokenStream;
use quote::{format_ident, quote};
use syn::{Data, DeriveInput, Field, Fields, parse_macro_input};

/// Derive macro for the Diffable trait.
/// Generates an incremental patch structure and implements Diffable.
#[proc_macro_derive(Diffable, attributes(diff))]
pub fn derive_diffable(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    let name = &input.ident;
    let patch_name = format_ident!("{}Patch", name);

    let fields = match &input.data {
        Data::Struct(data) => match &data.fields {
            Fields::Named(fields) => &fields.named,
            Fields::Unnamed(_) | Fields::Unit => {
                return syn::Error::new_spanned(
                    &input.ident,
                    "Diffable derive only supports structs with named fields",
                )
                .to_compile_error()
                .into();
            }
        },
        _ => {
            return syn::Error::new_spanned(&input.ident, "Diffable derive only supports structs")
                .to_compile_error()
                .into();
        }
    };

    let mut key_field: Option<&Field> = None;
    let mut parsed_attrs = Vec::with_capacity(fields.len());

    for f in fields.iter() {
        let attrs = match parse_field_attrs(f) {
            Ok(attrs) => attrs,
            Err(e) => return e.to_compile_error().into(),
        };

        if attrs.is_key {
            if let Some(prev) = key_field {
                let prev_ident_str = match &prev.ident {
                    Some(id) => id.to_string(),
                    None => String::new(),
                };
                return syn::Error::new_spanned(
                    f,
                    format!(
                        "duplicate #[diff(key)] attribute; `{prev_ident_str}` is already marked as key"
                    ),
                )
                .to_compile_error()
                .into();
            }
            key_field = Some(f);
        }

        parsed_attrs.push((f, attrs));
    }

    let key_f = match key_field {
        Some(f) => f,
        None => {
            return syn::Error::new_spanned(
                &input.ident,
                "Diffable requires exactly one #[diff(key)] field",
            )
            .to_compile_error()
            .into();
        }
    };

    let key_ident = match &key_f.ident {
        Some(i) => i,
        None => {
            return syn::Error::new_spanned(key_f, "Diffable requires named fields")
                .to_compile_error()
                .into();
        }
    };
    let key_type = &key_f.ty;
    let get_key_expr = quote! { self.#key_ident.clone() };

    // 1. Generate patch struct fields definition
    let patch_fields_def = parsed_attrs.iter().map(|(f, attrs)| {
        let field_name = &f.ident;
        let field_ty = &f.ty;

        if attrs.is_key {
            // key field is always sent, so it is not Option
            quote! { pub #field_name: #field_ty }
        } else if attrs.is_immutable || attrs.is_value {
            // immutable and atomic value fields are Option<T> in the patch type
            quote! { pub #field_name: Option<#field_ty> }
        } else {
            // standard fields: resolve patch type using GetPatchType associated type
            quote! { pub #field_name: <#field_ty as ::pv_protocol_core::diff::GetPatchType>::FieldPatch }
        }
    });

    // 2. Generate diff method implementation
    let diff_fields = parsed_attrs.iter().map(|(f, attrs)| {
        let field_name = &f.ident;
        let field_ty = &f.ty;

        if attrs.is_key {
            quote! {
                #field_name: self.#field_name.clone()
            }
        } else if attrs.is_immutable {
            quote! {
                #field_name: None
            }
        } else if attrs.is_value {
            quote! {
                #field_name: if self.#field_name != new.#field_name {
                    Some(new.#field_name.clone())
                } else {
                    None
                }
            }
        } else {
            quote! {
                #field_name: <#field_ty as ::pv_protocol_core::diff::GetPatchType>::resolve_diff(&self.#field_name, &new.#field_name)
            }
        }
    });

    // 3. Generate has_changes check: a diff patch is Some only if at least one non-key, non-immutable field changed.
    let has_changes_checks = parsed_attrs
        .iter()
        .filter_map(|(f, attrs)| {
            let field_name = &f.ident;

            if !attrs.is_key && !attrs.is_immutable {
                Some(quote! { patch.#field_name.is_some() })
            } else {
                None
            }
        })
        .collect::<Vec<_>>();

    let has_changes_expr = if has_changes_checks.is_empty() {
        quote! { false }
    } else {
        quote! { #( #has_changes_checks )||* }
    };

    // 4. Generate apply_patch method implementation
    let apply_fields = parsed_attrs.iter().map(|(f, attrs)| {
        let field_name = &f.ident;
        let field_ty = &f.ty;

        if attrs.is_key {
            quote! {
                self.#field_name = patch.#field_name.clone();
            }
        } else if attrs.is_immutable || attrs.is_value {
            quote! {
                if let Some(ref val) = patch.#field_name {
                    self.#field_name = val.clone();
                }
            }
        } else {
            quote! {
                <#field_ty as ::pv_protocol_core::diff::GetPatchType>::resolve_apply(&mut self.#field_name, &patch.#field_name);
            }
        }
    });

    // 5. Generate to_full_patch implementation
    let full_fields = parsed_attrs.iter().map(|(f, attrs)| {
        let field_name = &f.ident;
        let field_ty = &f.ty;

        if attrs.is_key {
            quote! {
                #field_name: self.#field_name.clone()
            }
        } else if attrs.is_immutable || attrs.is_value {
            quote! {
                #field_name: Some(self.#field_name.clone())
            }
        } else {
            quote! {
                #field_name: <#field_ty as ::pv_protocol_core::diff::GetPatchType>::resolve_full(&self.#field_name)
            }
        }
    });

    // 6. Generate merge_patch implementation
    let merge_fields = parsed_attrs.iter().map(|(f, attrs)| {
        let field_name = &f.ident;
        let field_ty = &f.ty;

        if attrs.is_key {
            quote! {
                old.#field_name = new.#field_name.clone();
            }
        } else if attrs.is_immutable || attrs.is_value {
            quote! {
                if new.#field_name.is_some() {
                    old.#field_name = new.#field_name.clone();
                }
            }
        } else {
            quote! {
                <#field_ty as ::pv_protocol_core::diff::GetPatchType>::resolve_merge(&mut old.#field_name, &new.#field_name);
            }
        }
    });

    let expanded = quote! {
        #[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq)]
        pub struct #patch_name {
            #( #patch_fields_def, )*
        }

        impl ::pv_protocol_core::diff::Diffable for #name {
            type Patch = #patch_name;
            type Key = #key_type;

            fn get_key(&self) -> Self::Key {
                #get_key_expr
            }

            fn diff(&self, new: &Self) -> Option<Self::Patch> {
                let patch = #patch_name {
                    #( #diff_fields, )*
                };

                if #has_changes_expr {
                    Some(patch)
                } else {
                    None
                }
            }

            fn apply_patch(&mut self, patch: &Self::Patch) {
                #( #apply_fields )*
            }

            fn to_full_patch(&self) -> Self::Patch {
                #patch_name {
                    #( #full_fields, )*
                }
            }

            fn merge_patch(old: &mut Self::Patch, new: &Self::Patch) {
                #( #merge_fields )*
            }
        }
    };

    TokenStream::from(expanded)
}

struct FieldAttrs {
    is_key: bool,
    is_immutable: bool,
    is_value: bool,
}

fn parse_field_attrs(field: &Field) -> Result<FieldAttrs, syn::Error> {
    let mut is_key = false;
    let mut is_immutable = false;
    let mut is_value = false;

    for attr in &field.attrs {
        if attr.path().is_ident("diff") {
            let mut found_any = false;
            attr.parse_nested_meta(|meta| {
                found_any = true;
                if meta.path.is_ident("key") {
                    if is_key {
                        return Err(meta.error("duplicate `key` attribute on field"));
                    }
                    is_key = true;
                    Ok(())
                } else if meta.path.is_ident("immutable") {
                    if is_immutable {
                        return Err(meta.error("duplicate `immutable` attribute on field"));
                    }
                    is_immutable = true;
                    Ok(())
                } else if meta.path.is_ident("value") {
                    if is_value {
                        return Err(meta.error("duplicate `value` attribute on field"));
                    }
                    is_value = true;
                    Ok(())
                } else {
                    Err(meta.error(
                        "unrecognized diff attribute; only `key`, `immutable`, and `value` are supported",
                    ))
                }
            })?;
            if !found_any {
                return Err(syn::Error::new_spanned(
                    attr,
                    "empty #[diff] attribute; expected #[diff(key)], #[diff(immutable)], or #[diff(value)]",
                ));
            }
        }
    }

    let flag_count = usize::from(is_key) + usize::from(is_immutable) + usize::from(is_value);
    if flag_count > 1 {
        return Err(syn::Error::new_spanned(
            field,
            "a field may have at most one of `key`, `immutable`, or `value`",
        ));
    }

    Ok(FieldAttrs {
        is_key,
        is_immutable,
        is_value,
    })
}
