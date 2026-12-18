# Product roadmap

This document describes the product direction and near-term validation plan.
It is a planning document, not a promise of dates or availability. The
engineering compatibility contract remains in [FORMAT.md](FORMAT.md), and
current qualified limits remain in [PRODUCTION_READINESS.md](PRODUCTION_READINESS.md).
Exact containment claims belong in [CONTAINMENT.md](CONTAINMENT.md); this
roadmap does not expand them.

## Initial wedge

Banyan's first product is a local Linux control plane for parallel
coding-agent workspaces. It gives each agent a separate writable branch that
shares unchanged file data, freezes the evaluated result and exports the
accepted outcome back to Git.

The initial customers and users to validate are:

1. **AI coding power users** running several agents or models against the
   same repository on a Linux workstation or build host.
2. **Developer-tool builders** adding workspace isolation, evaluation and
   lifecycle management to agent runners or CI products.
3. **Platform teams** that need policy-controlled automated patches across
   many concurrent branches.

The wedge is deliberately narrow. Banyan should not try to replace every Git
worktree use case. For one short-lived workspace in a small repository,
ordinary Git tooling can be simpler and faster. The product becomes more
valuable as the number of concurrent or persistent agent workspaces grows
and as review, quota, retention, network-policy and reproducibility
requirements become more important.

## Validation questions

The next phase should answer these questions with external users:

- How many concurrent agent workspaces do target users actually run today?
- Is the strongest pain disk/workspace overhead, lifecycle cleanup,
  reproducible evaluation, review safety, network containment or policy
  enforcement?
- Is Git interoperability sufficient, or do users need a native Git index in
  every workspace?
- Which interface is the product wedge: CLI, MCP server, race runner,
  library, CI integration or a team control plane?
- Which parts should remain open infrastructure, and what sustainability
  model can support maintenance without closing the core: support, hosted
  control-plane services, enterprise policy/audit features or something else?

## Ninety-day product milestones

These milestones are measurable validation goals rather than committed
delivery dates.

### 1. Public beta readiness

- Publish a repeatable Linux beta path covering installation, first race,
  comparison, acceptance, Git export, backup and uninstall.
- Produce a short recorded demo using a real repository and multiple coding
  agents.
- Tighten first-run documentation around trust boundaries, kernel/FUSE and
  user-namespace requirements, failure recovery and when ordinary Git
  worktrees are a better fit.
- Make the repository easy for a new evaluator to understand within five
  minutes, including licensing, demo evidence and a clear first-run path.

### 2. External validation

- Interview 20–30 target users across AI coding power users, developer-tool
  builders and platform teams.
- Onboard 5–10 external design partners or testers, if the target users are
  available, and measure actual usage rather than signups alone.
- Have at least 3 partners complete a real multi-agent race on their own
  repository and report what they accepted or rejected.
- Track concrete operational metrics: workspaces created, concurrent
  workspaces kept open, races completed, accepted branches, isolation modes
  used, failure modes, disk saved and operator time saved.

### 3. Containment and reliability hardening

- Exercise the network `off`, `loopback` and `proxy` modes against real
  provider CLIs and document which providers work in each mode.
- Expand adversarial and failure-injection coverage around race teardown,
  proxy death, stale mounts and partially reviewed branches.
- Publish updated performance and durability evidence using reproducible
  workloads and explicit non-goals.
- Keep the engine's crash-ordering and backup guarantees ahead of feature
  expansion.

### 4. Platform scope

- Decide whether the macOS companion should remain a prototype, become a
  scoped alpha or be deferred in favor of Linux/CI customers.
- If macOS remains in scope, validate a signed Xcode build, sandbox
  exceptions, brokered-daemon access, notarization and real mount behavior
  on a disposable volume.
- Keep Linux as the reference platform until external demand proves another
  platform is worth the maintenance cost.

### 5. Adoption and sustainability

- Test which open integrations make Banyan useful inside existing agent
  runners rather than only as a standalone CLI.
- Seek concrete evidence of willingness to sustain the project — pilot
  commitments, support demand, hosted-runner interest or contributor
  adoption — without treating compliments or repository stars as validation.
- Use the results to decide whether the long-term wedge is open developer
  tooling, agent infrastructure or enterprise automation infrastructure.

## Near-term product boundaries

- Banyan is not a complete sandbox. Same-user host processes, credentials
  deliberately placed in the environment, and provider behavior outside the
  enforced namespace remain the operator's responsibility.
- Race network isolation is explicit. The default `host` mode is not
  isolated; `off`, `loopback` and `proxy` have different semantics and must
  be selected deliberately.
- A branch mount is a workspace boundary, not a security boundary against a
  process running as the same user.
- The storage engine is experimental. External beta users must keep ordinary
  backups and understand the journal compatibility rules.
- Performance claims should stay workload-specific. Do not generalize from
  the current small synthetic fixtures to large monorepos or production CI.

## Longer-term direction

If the wedge validates, possible expansion includes team-oriented workspace
policy, audit trails, fleet-oriented runner integration, cross-host
replication and review analytics. Those directions should be tested with
design partners before substantial engineering investment, and the open
workspace/evaluation core should remain usable without a hosted service.
