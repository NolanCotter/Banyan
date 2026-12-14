use agentfs::{BranchLimits, MergePreference, Volume, WriteFile};

#[test]
fn policies_can_be_replaced_without_charging_other_branches() {
    let temp = tempfile::tempdir().unwrap();
    let vol = Volume::create(temp.path().join("volume")).unwrap();
    vol.put("main", "inherited", vec![1; 128]).unwrap();
    vol.fork("main", "limited").unwrap();
    vol.set_branch_limits(
        "limited",
        BranchLimits {
            protected: vec!["keep".into()],
            ..Default::default()
        },
    )
    .unwrap();
    vol.put("limited", "inherited", vec![2]).unwrap();
    assert!(vol.put("limited", "keep", vec![1]).is_err());
    vol.put("main", "keep", vec![1]).unwrap();
    vol.set_branch_limits("limited", BranchLimits::default())
        .unwrap();
    vol.put("limited", "keep", vec![3]).unwrap();
    assert_eq!(vol.get("main", "keep").unwrap(), vec![1]);
}

#[test]
fn limits_cover_batches_aliases_and_merges_without_partial_commits() {
    let temp = tempfile::tempdir().unwrap();
    let vol = Volume::create(temp.path().join("volume")).unwrap();
    vol.put("main", "locked/data", vec![1]).unwrap();
    vol.hard_link("main", "locked/data", "alias").unwrap();
    vol.fork("main", "work").unwrap();
    vol.set_branch_limits(
        "work",
        BranchLimits {
            protected: vec!["locked".into()],
            files: Some(3),
            storage: Some(4),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(vol.put("work", "alias", vec![2]).is_err());
    assert!(vol
        .put_batch(
            "work",
            vec![WriteFile::new("a", vec![0]), WriteFile::new("b", vec![0])]
        )
        .is_err());
    assert!(vol.put("work", "a", vec![0; 3]).is_err());
    assert!(vol.diff("main", "work").unwrap().is_empty());
    vol.put("work", "a", vec![0; 2]).unwrap();
    vol.put("main", "b", vec![1]).unwrap();
    assert!(vol.merge("main", "work", MergePreference::Strict).is_err());
    assert!(vol.get("work", "b").is_err());
    vol.delete_batch("work", &["a".into()]).unwrap();
    vol.put("work", "b", vec![1]).unwrap();
    vol.set_branch_limits(
        "work",
        BranchLimits {
            expires_at: Some(1),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(vol.put("work", "b", vec![0]).is_err());
    assert_eq!(vol.get("work", "b").unwrap(), vec![1]);
}
