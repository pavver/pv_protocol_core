use super::{
    Diffable, VecPatch, apply_value_list, compact_keyed_ops, diff_value_list, merge_value_list,
};

/// Trait used by the Diffable derive macro to automatically resolve the patch type
/// and diff/apply operations for fields.
pub trait GetPatchType {
    type Key: Eq
        + std::hash::Hash
        + Clone
        + std::fmt::Debug
        + serde::Serialize
        + for<'de> serde::Deserialize<'de>;

    type ItemPatch: serde::Serialize
        + for<'de> serde::Deserialize<'de>
        + std::fmt::Debug
        + Clone
        + PartialEq;

    type FieldPatch: serde::Serialize
        + for<'de> serde::Deserialize<'de>
        + std::fmt::Debug
        + Clone
        + PartialEq;

    /// Whether this type supports ID-based list diffing.
    const IS_ID_BASED: bool;

    fn resolve_diff(old: &Self, new: &Self) -> Self::FieldPatch;
    fn resolve_apply(target: &mut Self, patch: &Self::FieldPatch);
    fn resolve_full(val: &Self) -> Self::FieldPatch;
    fn resolve_merge(old: &mut Self::FieldPatch, new: &Self::FieldPatch);

    fn diff_list_op(old: &[Self], new: &[Self]) -> VecPatch<Self::Key, Self, Self::ItemPatch>
    where
        Self: Clone + PartialEq;

    fn apply_list_patch(target: &mut Vec<Self>, patch: &VecPatch<Self::Key, Self, Self::ItemPatch>)
    where
        Self: Clone + PartialEq;

    fn merge_list_patch(
        old: &mut VecPatch<Self::Key, Self, Self::ItemPatch>,
        new: &VecPatch<Self::Key, Self, Self::ItemPatch>,
    ) where
        Self: Clone + PartialEq;
}

// Blanket implementation for any type T that implements Diffable + Clone (nested structures).
impl<T> GetPatchType for T
where
    T: Diffable + Clone,
{
    type Key = T::Key;
    type ItemPatch = T::Patch;
    type FieldPatch = Option<T::Patch>;

    const IS_ID_BASED: bool = true;

    fn resolve_diff(old: &Self, new: &Self) -> Self::FieldPatch {
        old.diff(new)
    }

    fn resolve_apply(target: &mut Self, patch: &Self::FieldPatch) {
        if let Some(inner_patch) = patch {
            target.apply_patch(inner_patch);
        }
    }

    fn resolve_full(val: &Self) -> Self::FieldPatch {
        Some(val.to_full_patch())
    }

    fn resolve_merge(old: &mut Self::FieldPatch, new: &Self::FieldPatch) {
        if let Some(new_patch) = new {
            if let Some(old_patch) = old {
                T::merge_patch(old_patch, new_patch);
            } else {
                *old = Some(new_patch.clone());
            }
        }
    }

    fn diff_list_op(old: &[Self], new: &[Self]) -> VecPatch<Self::Key, Self, Self::ItemPatch>
    where
        Self: Clone + PartialEq,
    {
        let ops = crate::list::diff_list(old, new);
        if ops.is_empty() {
            VecPatch::NoChange
        } else {
            VecPatch::Keyed(ops)
        }
    }

    fn apply_list_patch(target: &mut Vec<Self>, patch: &VecPatch<Self::Key, Self, Self::ItemPatch>)
    where
        Self: Clone + PartialEq,
    {
        match patch {
            VecPatch::NoChange => {}
            VecPatch::Full(full) => {
                *target = full.clone();
            }
            VecPatch::Keyed(ops) => {
                for op in ops {
                    let single_op = vec![op.clone()];
                    if let Err(e) = crate::list::apply_list(target, &single_op) {
                        tracing::warn!("Failed to apply keyed list op: {e}");
                    }
                }
            }
            VecPatch::Indexed(_) => {
                tracing::warn!("Indexed patch applied to ID-based list");
            }
        }
    }

    fn merge_list_patch(
        old: &mut VecPatch<Self::Key, Self, Self::ItemPatch>,
        new: &VecPatch<Self::Key, Self, Self::ItemPatch>,
    ) where
        Self: Clone + PartialEq,
    {
        match new {
            VecPatch::NoChange => {}
            VecPatch::Full(full) => {
                *old = VecPatch::Full(full.clone());
            }
            new_patch => match old {
                VecPatch::NoChange => {
                    *old = new_patch.clone();
                }
                VecPatch::Full(old_full) => {
                    Self::apply_list_patch(old_full, new_patch);
                }
                VecPatch::Keyed(old_ops) => {
                    if let VecPatch::Keyed(new_ops) = new_patch {
                        old_ops.extend(new_ops.clone());
                        compact_keyed_ops::<Self>(old_ops);
                        if old_ops.is_empty() {
                            *old = VecPatch::NoChange;
                        }
                    } else {
                        *old = new_patch.clone();
                    }
                }
                _ => {
                    *old = new_patch.clone();
                }
            },
        }
    }
}

// Helper macro to implement GetPatchType for value types (non-diffable leaf nodes).
#[macro_export]
macro_rules! impl_value_diff {
    ($ty:ty) => {
        impl $crate::diff::GetPatchType for $ty {
            type Key = usize;
            type ItemPatch = Option<$ty>;
            type FieldPatch = Option<$ty>;

            const IS_ID_BASED: bool = false;

            fn resolve_diff(old: &Self, new: &Self) -> Self::FieldPatch {
                if old != new { Some(new.clone()) } else { None }
            }

            fn resolve_apply(target: &mut Self, patch: &Self::FieldPatch) {
                if let Some(val) = patch {
                    *target = val.clone();
                }
            }

            fn resolve_full(val: &Self) -> Self::FieldPatch {
                Some(val.clone())
            }

            fn resolve_merge(old: &mut Self::FieldPatch, new: &Self::FieldPatch) {
                if new.is_some() {
                    *old = new.clone();
                }
            }

            fn diff_list_op(
                old: &[Self],
                new: &[Self],
            ) -> $crate::diff::VecPatch<Self::Key, Self, Self::ItemPatch>
            where
                Self: Clone + PartialEq,
            {
                $crate::diff::diff_value_list(old, new)
            }

            fn apply_list_patch(
                target: &mut Vec<Self>,
                patch: &$crate::diff::VecPatch<Self::Key, Self, Self::ItemPatch>,
            ) where
                Self: Clone + PartialEq,
            {
                $crate::diff::apply_value_list(target, patch);
            }

            fn merge_list_patch(
                old: &mut $crate::diff::VecPatch<Self::Key, Self, Self::ItemPatch>,
                new: &$crate::diff::VecPatch<Self::Key, Self, Self::ItemPatch>,
            ) where
                Self: Clone + PartialEq,
            {
                $crate::diff::merge_value_list(old, new);
            }
        }
    };
}

// Implement GetPatchType for standard library types.
impl_value_diff!(String);
impl_value_diff!(u8);
impl_value_diff!(u16);
impl_value_diff!(u32);
impl_value_diff!(u64);
impl_value_diff!(i8);
impl_value_diff!(i16);
impl_value_diff!(i32);
impl_value_diff!(i64);
impl_value_diff!(f32);
impl_value_diff!(f64);
impl_value_diff!(bool);
impl_value_diff!(uuid::Uuid);

// Implement GetPatchType for Option of standard types.
impl<T> GetPatchType for Option<T>
where
    T: PartialEq + Clone + serde::Serialize + for<'de> serde::Deserialize<'de> + std::fmt::Debug,
{
    type Key = usize;
    type ItemPatch = Option<Option<T>>;
    type FieldPatch = Option<Option<T>>;

    const IS_ID_BASED: bool = false;

    fn resolve_diff(old: &Self, new: &Self) -> Self::FieldPatch {
        if old != new { Some(new.clone()) } else { None }
    }

    fn resolve_apply(target: &mut Self, patch: &Self::FieldPatch) {
        if let Some(val) = patch {
            *target = val.clone();
        }
    }

    fn resolve_full(val: &Self) -> Self::FieldPatch {
        Some(val.clone())
    }

    fn resolve_merge(old: &mut Self::FieldPatch, new: &Self::FieldPatch) {
        if new.is_some() {
            *old = new.clone();
        }
    }

    fn diff_list_op(old: &[Self], new: &[Self]) -> VecPatch<Self::Key, Self, Self::ItemPatch>
    where
        Self: Clone + PartialEq,
    {
        diff_value_list(old, new)
    }

    fn apply_list_patch(target: &mut Vec<Self>, patch: &VecPatch<Self::Key, Self, Self::ItemPatch>)
    where
        Self: Clone + PartialEq,
    {
        apply_value_list(target, patch);
    }

    fn merge_list_patch(
        old: &mut VecPatch<Self::Key, Self, Self::ItemPatch>,
        new: &VecPatch<Self::Key, Self, Self::ItemPatch>,
    ) where
        Self: Clone + PartialEq,
    {
        merge_value_list(old, new);
    }
}

impl<T> GetPatchType for Vec<T>
where
    T: GetPatchType
        + PartialEq
        + Clone
        + serde::Serialize
        + for<'de> serde::Deserialize<'de>
        + std::fmt::Debug,
{
    type Key = usize;
    type ItemPatch = VecPatch<T::Key, T, T::ItemPatch>;
    type FieldPatch = VecPatch<T::Key, T, T::ItemPatch>;

    const IS_ID_BASED: bool = false;

    fn resolve_diff(old: &Self, new: &Self) -> Self::FieldPatch {
        T::diff_list_op(old, new)
    }

    fn resolve_apply(target: &mut Self, patch: &Self::FieldPatch) {
        T::apply_list_patch(target, patch);
    }

    fn resolve_full(val: &Self) -> Self::FieldPatch {
        VecPatch::Full(val.clone())
    }

    fn resolve_merge(old: &mut Self::FieldPatch, new: &Self::FieldPatch) {
        T::merge_list_patch(old, new);
    }

    fn diff_list_op(old: &[Self], new: &[Self]) -> VecPatch<Self::Key, Self, Self::ItemPatch>
    where
        Self: Clone + PartialEq,
    {
        diff_value_list(old, new)
    }

    fn apply_list_patch(target: &mut Vec<Self>, patch: &VecPatch<Self::Key, Self, Self::ItemPatch>)
    where
        Self: Clone + PartialEq,
    {
        apply_value_list(target, patch);
    }

    fn merge_list_patch(
        old: &mut VecPatch<Self::Key, Self, Self::ItemPatch>,
        new: &VecPatch<Self::Key, Self, Self::ItemPatch>,
    ) where
        Self: Clone + PartialEq,
    {
        merge_value_list(old, new);
    }
}
