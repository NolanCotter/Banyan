use super::{apply_event, normalize_path, DiffItem, Error, Event, Result, State, Volume};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// Session admission policy. The daemon reinstalls these before accepting clients.
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BranchLimits {
    pub storage: Option<u64>,
    pub files: Option<usize>,
    pub expires_at: Option<u64>,
    pub commits_per_second: Option<u32>,
    pub protected: Vec<String>,
}

struct Meter {
    policy: BranchLimits,
    start: Instant,
    count: u32,
    bytes: u128,
    generation: u64,
}

#[derive(Default)]
pub(super) struct Policies(BTreeMap<String, Meter>);

impl BranchLimits {
    pub fn validated(mut self) -> Result<Self> {
        for path in &mut self.protected {
            *path = normalize_path(path)?;
        }
        Ok(self)
    }
}

impl Volume {
    pub fn expired_branches(&self) -> Vec<String> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        self.limits
            .lock()
            .expect("limits poisoned")
            .0
            .iter()
            .filter(|(_, meter)| meter.policy.expires_at.is_some_and(|end| now >= end))
            .map(|(branch, _)| branch.clone())
            .collect()
    }

    pub fn set_branch_limits(&self, branch: &str, policy: BranchLimits) -> Result<()> {
        let policy = policy.validated()?;
        let state = self.state.read().expect("state lock poisoned");
        let world = state
            .worldlines
            .get(branch)
            .ok_or_else(|| Error::WorldlineNotFound(branch.into()))?;
        self.limits.lock().expect("limits poisoned").0.insert(
            branch.into(),
            Meter {
                policy,
                start: Instant::now(),
                count: 0,
                bytes: world.files.values().map(|m| u128::from(m.size)).sum(),
                generation: world.generation,
            },
        );
        Ok(())
    }
}

impl Policies {
    pub(super) fn check(&mut self, state: &State, event: &Event) -> Result<()> {
        if self.0.is_empty() {
            return Ok(());
        }
        // Use the same hard-link propagation and rename semantics as replay.
        // No mutation is published before every affected branch passes.
        let mut next = state.clone();
        apply_event(&mut next, event)?;
        let mut accepted = Vec::new();
        for (name, meter) in &mut self.0 {
            let Some(before) = state.worldlines.get(name) else {
                continue;
            };
            let Some(after) = next.worldlines.get(name) else {
                continue;
            };
            if before.generation == after.generation {
                continue;
            }
            let p = &meter.policy;
            let refuse = |reason: &str| Error::InvalidInput(format!("{name}: {reason}"));
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            if p.expires_at.is_some_and(|end| now >= end) {
                return Err(refuse("workspace expired"));
            }
            if meter.start.elapsed().as_secs() > 0 {
                meter.count = 0;
                meter.start = Instant::now();
            }
            if p.commits_per_second.is_some_and(|n| meter.count >= n) {
                return Err(refuse("write rate exceeded"));
            }
            if p.files
                .is_some_and(|n| after.files.len() > n && after.files.len() > before.files.len())
            {
                return Err(refuse("file quota exceeded"));
            }
            // A failed journal append must not leave a speculative charge.
            if meter.generation != before.generation {
                meter.bytes = before.files.values().map(|m| u128::from(m.size)).sum();
                meter.generation = before.generation;
            }
            let mut bytes = meter.bytes;
            for item in before.files.diff(&after.files) {
                let (path, old, new) = match item {
                    DiffItem::Add(path, m) => (path, 0, m.size),
                    DiffItem::Remove(path, m) => (path, m.size, 0),
                    DiffItem::Update {
                        old: (path, a),
                        new: (_, b),
                    } => (path, a.size, b.size),
                };
                if p.protected.iter().any(|prefix| {
                    path == prefix
                        || path
                            .strip_prefix(prefix)
                            .is_some_and(|s| s.starts_with('/'))
                }) {
                    return Err(refuse("protected path"));
                }
                bytes = bytes - u128::from(old) + u128::from(new);
            }
            if p.storage
                .is_some_and(|n| bytes > u128::from(n) && bytes > meter.bytes)
            {
                return Err(refuse("storage quota exceeded"));
            }
            accepted.push((meter, bytes, after.generation));
        }
        for (meter, bytes, generation) in accepted {
            meter.generation = generation;
            meter.bytes = bytes;
            meter.count = meter.count.saturating_add(1);
        }
        Ok(())
    }
}
