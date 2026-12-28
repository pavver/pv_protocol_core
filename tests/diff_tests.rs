use pv_protocol_core::Diffable;
use pv_protocol_core::diff::{GetPatchType, IndexOp, VecPatch};
use pv_protocol_core::list::{ListOp, Position};
use uuid::Uuid;

#[derive(Debug, Clone, Diffable, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SubConfig {
    #[diff(key)]
    pub sub_id: Uuid,
    pub name: String,
}

#[derive(Debug, Clone, Diffable, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct UserProfile {
    #[diff(key)]
    pub id: Uuid,

    pub display_name: String,

    #[diff(immutable)]
    pub created_at: u64,

    // Inlined nested Diffable struct (detected automatically!)
    pub config: SubConfig,
}

#[test]
fn test_to_full_patch() {
    let sub_id = Uuid::new_v4();
    let profile_id = Uuid::new_v4();

    let profile = UserProfile {
        id: profile_id,
        display_name: "Pavlo".to_string(),
        created_at: 123456789,
        config: SubConfig {
            sub_id,
            name: "Default".to_string(),
        },
    };

    let full_patch = profile.to_full_patch();

    assert_eq!(full_patch.id, profile_id);
    assert_eq!(full_patch.display_name, Some("Pavlo".to_string()));
    // Immutable field must be Some in the full patch
    assert_eq!(full_patch.created_at, Some(123456789));
    assert_eq!(
        full_patch.config,
        Some(SubConfigPatch {
            sub_id,
            name: Some("Default".to_string())
        })
    );
}

#[test]
fn test_rebuild_from_full_patch() {
    let sub_id = Uuid::new_v4();
    let profile_id = Uuid::new_v4();

    let profile = UserProfile {
        id: profile_id,
        display_name: "Pavlo".to_string(),
        created_at: 123456789,
        config: SubConfig {
            sub_id,
            name: "Default".to_string(),
        },
    };

    let full_patch = profile.to_full_patch();
    assert_eq!(full_patch.created_at, Some(123456789));

    let mut blank = UserProfile {
        id: Uuid::nil(),
        display_name: String::new(),
        created_at: 0,
        config: SubConfig {
            sub_id: Uuid::nil(),
            name: String::new(),
        },
    };

    blank.apply_patch(&full_patch);
    assert_eq!(blank, profile);
}

#[test]
fn test_incremental_diff_and_apply() {
    let sub_id = Uuid::new_v4();
    let profile_id = Uuid::new_v4();

    let mut old_profile = UserProfile {
        id: profile_id,
        display_name: "Pavlo".to_string(),
        created_at: 123456789,
        config: SubConfig {
            sub_id,
            name: "Default".to_string(),
        },
    };

    let new_profile = UserProfile {
        id: profile_id,
        display_name: "Pavlo Updated".to_string(), // changed
        created_at: 999999999,                     // changed but immutable (should be ignored)
        config: SubConfig {
            sub_id,
            name: "Default".to_string(), // not changed
        },
    };

    // Calculate diff
    let patch = old_profile.diff(&new_profile).expect("Should have diff");

    // Verify patch details
    assert_eq!(patch.id, profile_id);
    assert_eq!(patch.display_name, Some("Pavlo Updated".to_string()));
    assert_eq!(patch.created_at, None); // immutable field remains None in incremental diff
    assert_eq!(patch.config, None); // nested struct config was not changed

    // Apply patch
    old_profile.apply_patch(&patch);

    // Verify mutated state
    assert_eq!(old_profile.display_name, "Pavlo Updated");
    assert_eq!(old_profile.created_at, 123456789); // immutable field stayed unchanged
    assert_eq!(old_profile.config.name, "Default");
}

#[test]
fn test_nested_incremental_diff() {
    let sub_id = Uuid::new_v4();
    let profile_id = Uuid::new_v4();

    let mut old_profile = UserProfile {
        id: profile_id,
        display_name: "Pavlo".to_string(),
        created_at: 123456789,
        config: SubConfig {
            sub_id,
            name: "Default".to_string(),
        },
    };

    let new_profile = UserProfile {
        id: profile_id,
        display_name: "Pavlo".to_string(), // not changed
        created_at: 123456789,
        config: SubConfig {
            sub_id,
            name: "Custom Settings".to_string(), // nested field changed
        },
    };

    // Calculate diff
    let patch = old_profile.diff(&new_profile).expect("Should have diff");

    assert_eq!(patch.id, profile_id);
    assert_eq!(patch.display_name, None);
    assert_eq!(
        patch.config,
        Some(SubConfigPatch {
            sub_id,
            name: Some("Custom Settings".to_string())
        })
    );

    // Apply patch
    old_profile.apply_patch(&patch);
    assert_eq!(old_profile.config.name, "Custom Settings");
}

#[test]
fn test_vec_scalar_diff() {
    let old_vec = vec![1u32, 2, 3];
    let new_vec = vec![1u32, 4, 3, 5]; // 2 -> 4, add 5 at the end

    let patch = <Vec<u32> as GetPatchType>::resolve_diff(&old_vec, &new_vec);

    assert_eq!(
        patch,
        VecPatch::Indexed(vec![
            IndexOp::Update {
                index: 1,
                patch: Some(4)
            },
            IndexOp::Insert { index: 3, value: 5 },
        ])
    );

    let mut target = old_vec;
    <Vec<u32> as GetPatchType>::resolve_apply(&mut target, &patch);
    assert_eq!(target, vec![1, 4, 3, 5]);

    // Test deletion from end
    let shorter_vec = vec![1u32, 4];
    let delete_patch = <Vec<u32> as GetPatchType>::resolve_diff(&target, &shorter_vec);
    assert_eq!(
        delete_patch,
        VecPatch::Indexed(vec![
            IndexOp::Remove { index: 3 },
            IndexOp::Remove { index: 2 },
        ])
    );

    <Vec<u32> as GetPatchType>::resolve_apply(&mut target, &delete_patch);
    assert_eq!(target, vec![1, 4]);
}

#[test]
fn test_vec_nested_diffable_diff() {
    let sub_id1 = Uuid::new_v4();
    let sub_id2 = Uuid::new_v4();

    let old_vec = vec![
        SubConfig {
            sub_id: sub_id1,
            name: "Sub1".to_string(),
        },
        SubConfig {
            sub_id: sub_id2,
            name: "Sub2".to_string(),
        },
    ];

    let new_vec = vec![
        SubConfig {
            sub_id: sub_id1,
            name: "Sub1".to_string(),
        },
        SubConfig {
            sub_id: sub_id2,
            name: "Sub2 Updated".to_string(),
        }, // changed name
    ];

    let patch = <Vec<SubConfig> as GetPatchType>::resolve_diff(&old_vec, &new_vec);

    match &patch {
        VecPatch::Keyed(ops) => {
            assert_eq!(ops.len(), 1);
            match &ops[0] {
                ListOp::Update {
                    key,
                    patch: nested_patch,
                } => {
                    assert_eq!(*key, sub_id2);
                    assert_eq!(
                        nested_patch,
                        &SubConfigPatch {
                            sub_id: sub_id2,
                            name: Some("Sub2 Updated".to_string()),
                        }
                    );
                }
                _ => panic!("Expected ListOp::Update"),
            }
        }
        _ => panic!("Expected VecPatch::Keyed"),
    }

    let mut target = old_vec;
    <Vec<SubConfig> as GetPatchType>::resolve_apply(&mut target, &patch);
    assert_eq!(target[1].name, "Sub2 Updated");
}

#[test]
fn test_vec_deep_nesting_diff() {
    let sub_id = Uuid::new_v4();
    let profile_id = Uuid::new_v4();

    let old_vec = vec![UserProfile {
        id: profile_id,
        display_name: "Pavlo".to_string(),
        created_at: 12345,
        config: SubConfig {
            sub_id,
            name: "Old Config".to_string(),
        },
    }];

    let new_vec = vec![UserProfile {
        id: profile_id,
        display_name: "Pavlo".to_string(),
        created_at: 12345,
        config: SubConfig {
            sub_id,
            name: "Deep Updated Config".to_string(), // nested changed
        },
    }];

    let patch = <Vec<UserProfile> as GetPatchType>::resolve_diff(&old_vec, &new_vec);

    match &patch {
        VecPatch::Keyed(ops) => {
            assert_eq!(ops.len(), 1);
            match &ops[0] {
                ListOp::Update {
                    key,
                    patch: user_patch,
                } => {
                    assert_eq!(*key, profile_id);
                    assert_eq!(user_patch.id, profile_id);
                    assert_eq!(user_patch.display_name, None);
                    assert_eq!(
                        user_patch.config,
                        Some(SubConfigPatch {
                            sub_id,
                            name: Some("Deep Updated Config".to_string()),
                        })
                    );
                }
                _ => panic!("Expected ListOp::Update"),
            }
        }
        _ => panic!("Expected VecPatch::Keyed"),
    }

    let mut target = old_vec;
    <Vec<UserProfile> as GetPatchType>::resolve_apply(&mut target, &patch);
    assert_eq!(target[0].config.name, "Deep Updated Config");
}

#[derive(Debug, Clone, Diffable, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct TestItem {
    #[diff(key)]
    pub id: u32,
    pub val: String,
}

#[test]
fn test_vec_id_based_insert_in_middle() {
    let old_vec = vec![
        TestItem {
            id: 1,
            val: "a".to_string(),
        },
        TestItem {
            id: 3,
            val: "c".to_string(),
        },
    ];
    let new_vec = vec![
        TestItem {
            id: 1,
            val: "a".to_string(),
        },
        TestItem {
            id: 2,
            val: "b".to_string(),
        },
        TestItem {
            id: 3,
            val: "c".to_string(),
        },
    ];

    let patch = <Vec<TestItem> as GetPatchType>::resolve_diff(&old_vec, &new_vec);
    assert!(patch.is_some());

    let mut cur = old_vec;
    <Vec<TestItem> as GetPatchType>::resolve_apply(&mut cur, &patch);
    assert_eq!(cur, new_vec);
}

#[test]
fn test_vec_id_based_reorder_only() {
    let old_vec = vec![
        TestItem {
            id: 1,
            val: "a".to_string(),
        },
        TestItem {
            id: 2,
            val: "b".to_string(),
        },
        TestItem {
            id: 3,
            val: "c".to_string(),
        },
    ];
    let new_vec = vec![
        TestItem {
            id: 2,
            val: "b".to_string(),
        },
        TestItem {
            id: 3,
            val: "c".to_string(),
        },
        TestItem {
            id: 1,
            val: "a".to_string(),
        },
    ];

    let patch = <Vec<TestItem> as GetPatchType>::resolve_diff(&old_vec, &new_vec);
    assert!(patch.is_some());
    assert!(!matches!(patch, VecPatch::NoChange));

    let mut cur = old_vec;
    <Vec<TestItem> as GetPatchType>::resolve_apply(&mut cur, &patch);
    assert_eq!(cur, new_vec);
}

#[test]
fn test_vec_id_based_remove_move_update_together() {
    let old_vec = vec![
        TestItem {
            id: 1,
            val: "a".to_string(),
        },
        TestItem {
            id: 2,
            val: "b".to_string(),
        },
        TestItem {
            id: 3,
            val: "c".to_string(),
        },
        TestItem {
            id: 4,
            val: "d".to_string(),
        },
    ];
    let new_vec = vec![
        TestItem {
            id: 3,
            val: "c_updated".to_string(),
        },
        TestItem {
            id: 1,
            val: "a".to_string(),
        },
        TestItem {
            id: 4,
            val: "d".to_string(),
        },
    ];

    let patch = <Vec<TestItem> as GetPatchType>::resolve_diff(&old_vec, &new_vec);
    assert!(patch.is_some());

    let mut cur = old_vec;
    <Vec<TestItem> as GetPatchType>::resolve_apply(&mut cur, &patch);
    assert_eq!(cur, new_vec);
}

#[test]
fn test_merge_consecutive_update() {
    let mut old_patch: VecPatch<u32, TestItem, TestItemPatch> =
        VecPatch::Keyed(vec![ListOp::Update {
            key: 1,
            patch: TestItemPatch {
                id: 1,
                val: Some("v1".to_string()),
            },
        }]);
    let new_patch: VecPatch<u32, TestItem, TestItemPatch> = VecPatch::Keyed(vec![ListOp::Update {
        key: 1,
        patch: TestItemPatch {
            id: 1,
            val: Some("v2".to_string()),
        },
    }]);

    <Vec<TestItem> as GetPatchType>::resolve_merge(&mut old_patch, &new_patch);

    match &old_patch {
        VecPatch::Keyed(ops) => {
            assert_eq!(ops.len(), 1);
            match &ops[0] {
                ListOp::Update { key, patch } => {
                    assert_eq!(*key, 1);
                    assert_eq!(patch.val, Some("v2".to_string()));
                }
                _ => panic!("Expected Update"),
            }
        }
        _ => panic!("Expected Keyed patch"),
    }
}

#[test]
fn test_merge_insert_then_update() {
    let mut old_patch: VecPatch<u32, TestItem, TestItemPatch> =
        VecPatch::Keyed(vec![ListOp::Insert {
            item: TestItem {
                id: 1,
                val: "v1".to_string(),
            },
            at: Position::First,
        }]);
    let new_patch: VecPatch<u32, TestItem, TestItemPatch> = VecPatch::Keyed(vec![ListOp::Update {
        key: 1,
        patch: TestItemPatch {
            id: 1,
            val: Some("v2".to_string()),
        },
    }]);

    <Vec<TestItem> as GetPatchType>::resolve_merge(&mut old_patch, &new_patch);

    match &old_patch {
        VecPatch::Keyed(ops) => {
            assert_eq!(ops.len(), 1);
            match &ops[0] {
                ListOp::Insert { item, at } => {
                    assert_eq!(item.id, 1);
                    assert_eq!(item.val, "v2");
                    assert_eq!(*at, Position::First);
                }
                _ => panic!("Expected Insert"),
            }
        }
        _ => panic!("Expected Keyed patch"),
    }
}

#[test]
fn test_merge_update_then_remove() {
    let mut old_patch: VecPatch<u32, TestItem, TestItemPatch> =
        VecPatch::Keyed(vec![ListOp::Update {
            key: 1,
            patch: TestItemPatch {
                id: 1,
                val: Some("v1".to_string()),
            },
        }]);
    let new_patch: VecPatch<u32, TestItem, TestItemPatch> =
        VecPatch::Keyed(vec![ListOp::Remove { key: 1 }]);

    <Vec<TestItem> as GetPatchType>::resolve_merge(&mut old_patch, &new_patch);

    match &old_patch {
        VecPatch::Keyed(ops) => {
            assert_eq!(ops.len(), 1);
            match &ops[0] {
                ListOp::Remove { key } => {
                    assert_eq!(*key, 1);
                }
                _ => panic!("Expected Remove"),
            }
        }
        _ => panic!("Expected Keyed patch"),
    }
}

#[test]
fn test_merge_insert_then_remove_no_anchor() {
    let mut old_patch: VecPatch<u32, TestItem, TestItemPatch> =
        VecPatch::Keyed(vec![ListOp::Insert {
            item: TestItem {
                id: 1,
                val: "v1".to_string(),
            },
            at: Position::First,
        }]);
    let new_patch: VecPatch<u32, TestItem, TestItemPatch> =
        VecPatch::Keyed(vec![ListOp::Remove { key: 1 }]);

    <Vec<TestItem> as GetPatchType>::resolve_merge(&mut old_patch, &new_patch);

    assert_eq!(old_patch, VecPatch::NoChange);
}

#[test]
fn test_merge_insert_then_remove_with_anchor() {
    let mut old_patch: VecPatch<u32, TestItem, TestItemPatch> = VecPatch::Keyed(vec![
        ListOp::Insert {
            item: TestItem {
                id: 1,
                val: "v1".to_string(),
            },
            at: Position::First,
        },
        ListOp::Insert {
            item: TestItem {
                id: 2,
                val: "v2".to_string(),
            },
            at: Position::After(1),
        },
    ]);
    let new_patch: VecPatch<u32, TestItem, TestItemPatch> =
        VecPatch::Keyed(vec![ListOp::Remove { key: 1 }]);

    <Vec<TestItem> as GetPatchType>::resolve_merge(&mut old_patch, &new_patch);

    // Both Insert(1) and Remove(1) must remain because 2 anchors After(1)
    match &old_patch {
        VecPatch::Keyed(ops) => {
            assert_eq!(ops.len(), 3);
            let mut cur = Vec::new();
            <Vec<TestItem> as GetPatchType>::resolve_apply(&mut cur, &old_patch);
            assert_eq!(
                cur,
                vec![TestItem {
                    id: 2,
                    val: "v2".to_string()
                }]
            );
        }
        _ => panic!("Expected Keyed patch"),
    }
}

// Simple deterministic LCG for random testing
struct SimpleLcg {
    state: u64,
}

impl SimpleLcg {
    fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    fn next_u32(&mut self) -> u32 {
        self.state = self
            .state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.state >> 32) as u32
    }

    fn next_range(&mut self, max: usize) -> usize {
        if max == 0 {
            0
        } else {
            (self.next_u32() as usize) % max
        }
    }
}

#[test]
fn test_merge_equivalence_random_sequences() {
    let mut lcg = SimpleLcg::new(123456789);

    for _trial in 0..60 {
        // Generate base list of 4-8 items
        let base_len = 4 + lcg.next_range(5);
        let mut base = Vec::with_capacity(base_len);
        for id in 1..=(base_len as u32) {
            base.push(TestItem {
                id,
                val: format!("val_{id}"),
            });
        }

        // Generate v1 by modifying base
        let mut v1 = base.clone();
        mutate_list(&mut v1, &mut lcg);

        // Generate v2 by modifying v1
        let mut v2 = v1.clone();
        mutate_list(&mut v2, &mut lcg);

        let patch1 = <Vec<TestItem> as GetPatchType>::resolve_diff(&base, &v1);
        let patch2 = <Vec<TestItem> as GetPatchType>::resolve_diff(&v1, &v2);

        // Sequential application: base -> v1 -> v2
        let mut seq_result = base.clone();
        <Vec<TestItem> as GetPatchType>::resolve_apply(&mut seq_result, &patch1);
        assert_eq!(seq_result, v1);
        <Vec<TestItem> as GetPatchType>::resolve_apply(&mut seq_result, &patch2);
        assert_eq!(seq_result, v2);

        // Merged patch application: base -> v2
        let mut merged = patch1.clone();
        <Vec<TestItem> as GetPatchType>::resolve_merge(&mut merged, &patch2);

        let mut merged_result = base.clone();
        <Vec<TestItem> as GetPatchType>::resolve_apply(&mut merged_result, &merged);
        assert_eq!(
            merged_result, v2,
            "Merged patch did not produce the expected state v2"
        );
        assert_eq!(
            merged_result, seq_result,
            "Merged patch not equivalent to sequential application"
        );
    }
}

fn mutate_list(list: &mut Vec<TestItem>, lcg: &mut SimpleLcg) {
    let num_ops = 1 + lcg.next_range(4);
    for _ in 0..num_ops {
        let op_type = lcg.next_range(4);
        match op_type {
            0 => {
                // Update an existing item
                if !list.is_empty() {
                    let idx = lcg.next_range(list.len());
                    list[idx].val = format!("updated_{}", lcg.next_u32() % 100);
                }
            }
            1 => {
                // Remove an item
                if list.len() > 1 {
                    let idx = lcg.next_range(list.len());
                    list.remove(idx);
                }
            }
            2 => {
                // Insert a new item
                let new_id = 100 + lcg.next_u32() % 500;
                if !list.iter().any(|i| i.id == new_id) {
                    let idx = lcg.next_range(list.len() + 1);
                    list.insert(
                        idx,
                        TestItem {
                            id: new_id,
                            val: format!("new_{new_id}"),
                        },
                    );
                }
            }
            3 if list.len() > 1 => {
                // Move/swap items
                let i = lcg.next_range(list.len());
                let j = lcg.next_range(list.len());
                list.swap(i, j);
            }
            _ => {}
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
enum BookState {
    Unstarted,
    InProgress { track: u32, pos: u64 },
    Finished,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, Diffable)]
struct BookWithValueFields {
    #[diff(key)]
    id: u32,
    title: String,
    #[diff(value)]
    state: BookState,
    #[diff(value)]
    tags: std::collections::BTreeSet<String>,
}

#[test]
fn test_diff_value_attribute_for_enum_and_set() {
    let mut b1 = BookWithValueFields {
        id: 7,
        title: "Book".to_string(),
        state: BookState::Unstarted,
        tags: ["litrpg".to_string()].into_iter().collect(),
    };
    let b2 = BookWithValueFields {
        id: 7,
        title: "Book".to_string(),
        state: BookState::InProgress { track: 1, pos: 90 },
        tags: ["litrpg".to_string(), "favorite".to_string()]
            .into_iter()
            .collect(),
    };

    assert!(b1.diff(&b1).is_none());
    let mut p1 = b1.diff(&b2).expect("value fields changed");
    assert_eq!(p1.id, 7);
    assert!(p1.title.is_none());
    assert_eq!(p1.state, Some(BookState::InProgress { track: 1, pos: 90 }));
    assert_eq!(p1.tags.as_ref().map(|t| t.len()), Some(2));

    let b3 = BookWithValueFields {
        state: BookState::Finished,
        ..b2.clone()
    };
    let p2 = b2.diff(&b3).expect("state changed");
    assert!(p2.tags.is_none());
    BookWithValueFields::merge_patch(&mut p1, &p2);
    assert_eq!(p1.state, Some(BookState::Finished));
    assert_eq!(p1.tags.as_ref().map(|t| t.len()), Some(2));

    b1.apply_patch(&p1);
    assert_eq!(b1, b3);

    let full = b3.to_full_patch();
    assert_eq!(full.state, Some(BookState::Finished));
    assert_eq!(full.tags, Some(b3.tags.clone()));
}
