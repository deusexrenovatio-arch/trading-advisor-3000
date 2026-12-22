# Development Workflow (Dual-Surface Delivery)

## Objective
Provide a predictable and enforceable workflow for governance-first delivery in a repository that contains both shell and isolated product-plane surfaces.

## Canonical ordinary loop
1. Read hot docs (`docs/agent/*`).
2. Confirm the change surface (`shell`, `product-plane`, or `mixed`), keep domain logic out of shell control-plane files, and keep the same surface declaration in PR metadata.
3. For non-trivial code changes or new code inside an existing subsystem, start with targeted source inspection and `rg` for symbols, local patterns, impact, and references before broad scans or implementation.
4. Use the minimal context route that owns the current artifact or risk.
5. If the diff matches a critical contour, keep the claim explicit: target, staged, or fallback, with matching evidence in the PR.
6. Run loop gate: `python scripts/run_loop_gate.py --from-git --git-ref HEAD --snapshot-mode changed-files --profile none`.
7. Run PR gate before closeout.

For product-plane tasks, read `docs/architecture/product-plane/STATUS.md` before treating older phase-closure language as current truth.

Classify architectural impact before implementation using
[Architecture Review](docs/agent/architecture-review.md). Ordinary accepted
implementation uses the short `none` declaration. New architectural choices
require independent design and implementation review; changing an accepted
boundary also updates its owning decision. Triggered decisions persist and pin
their owning architecture document; `none` needs no document or pin. Use the
policy's semantic threshold rather than PR size. Keep review evidence in the existing
task/PR body. Loop diagnostics do not imply design admission; PR gate enforces
fresh review evidence for the selected scope. Hosted post-merge nightly reuses
checks as hygiene, not a second architecture admission.

## Gate order
Default order: `loop gate -> pr gate -> nightly gate -> dashboard refresh`.

## CI lane model
1. `branch-lane` lives in the branch-diagnostic workflow for push/manual diagnostics and is not merge-required.
2. `pr-lane` is the only repo-owned merge-required PR lane. It runs `run_pr_gate.py`, which includes loop gate, PR size, and PR-closeout checks.
   - planner: `python scripts/run_surface_pr_matrix.py --plan-only ...`
   - executor: `python scripts/run_surface_pr_matrix.py ...`
3. `nightly-lane` lives in the nightly workflow for hygiene, telemetry, and report generation.
4. `dashboard-refresh` lives in the dashboard workflow for deterministic report/dashboard rebuild.
5. Hosted lane execution is opt-in via repository variable:
   - `AI_SHELL_ENABLE_HOSTED_CI=1`
   - default is disabled to avoid false-red checks when hosted runners are unavailable.

Main merge requirement:
- GitHub protection for `main` must require successful `pr-lane` before merge.
- `pr-lane` is reserved for pull request events so push-range failures cannot shadow a green PR-range check.
- PR size is enforced inside `pr-lane` by `python scripts/validate_pr_size.py`.
- `nightly-lane` and `dashboard-refresh` are non-merge lanes and remain post-PR hygiene/report lanes.

## Efficient task execution

Change surface: `shell` for these execution rules and gate/CI plumbing.

1. One owner fixes the scope, required checks, done evidence and next action. This
   brief lives with the task; do not create a separate ceremony for each substep.
2. Default to one executor. When delegation is explicitly authorized, send one
   bounded work packet: inputs, owned files, acceptance checks, and result artifact.
   Continue independent work while waiting; ask again only for a new blocking fact.
3. Plan focused regression and mandatory gates before the patch. An unchanged
   result is not a reason to broaden validation. After two failures on the same
   path, diagnose/remediate that path before extending scope.
4. Observe CI/long jobs with the status watcher below. It polls without model
   calls and emits only selected-field changes, failure, completion or timeout.
5. Integrate and verify the code, freeze its SHA and accepted input references,
   then run promotion and its control cycle. New improvements are separate work;
   actual correctness blockers remain part of the current task.

### Local fast-check reuse

`run_pr_gate.py` still invokes canonical `run_loop_gate.py`. The latter reuses
only a successful `run_boring_checks.py --profile quick --scope changed` result
for up to ten minutes in `.tmp/gate-reuse/`. Its key binds the checkout and HEAD,
tracked and non-ignored untracked file contents, command/stdin, changed-file scope,
mapping, snapshot/profile markers, Python/platform, package versions and environment (excluding shell-only `PROMPT`).
An input changed during the check is not cached. Failed, malformed, expired or
mismatched receipts cause fresh execution. Environment values are never stored.

All other validators, PR-only tests, native proofs and live checks execute afresh.
`CI`/`GITHUB_ACTIONS` disable reuse; required `pr-lane` remains fresh for each HEAD.
Use `--no-reuse` on either gate to force a local fresh run. These receipts are local
performance hints, not transferable publication or production-acceptance evidence.

### Status-change watcher

Watch one existing CI run with a shell-free command, options before `--command`:

```powershell
python scripts/watch_task_status.py --max-wait-seconds 1800 --command gh run view RUN_ID --json status,conclusion
```

Or watch an existing JSON status producer:

```powershell
python scripts/watch_task_status.py --status-file .tmp/task-status.json --fields status,conclusion,active_step
```

The producer remains responsible for writing status. The watcher does not launch,
restart or cancel the observed job. Missing files wait; invalid JSON/command failure
returns 2; observed failure returns 1; timeout returns 3; success returns 0.
Unchanged fields and heartbeat-only changes produce no additional messages.

PR CI uses workflow/PR concurrency to cancel superseded runs of that same PR.
Production deployment and data jobs are outside that cancellation group.

## Hosted CI fallback
If hosted runners are unavailable, replay lanes locally for acceptance evidence:
1. `python scripts/run_surface_pr_matrix.py --plan-only --from-git --git-ref HEAD --output-json artifacts/ci/pr-surface-plan.json --summary-file artifacts/ci/pr-surface-plan.md`
2. `python scripts/run_pr_gate.py --from-git --git-ref HEAD --snapshot-mode changed-files --profile runtime-api --summary-file artifacts/ci/pr-gate-summary.md`
3. `python scripts/run_nightly_gate.py --from-git --git-ref HEAD`
4. `python scripts/build_governance_dashboard.py --output-json artifacts/governance-dashboard.json --output-md artifacts/governance-dashboard.md`

## TA3000 Production Workflow
The production nightly contour is a runtime contour, not a development contour.

- Runtime branch: `ta3000-production`.
- Runtime checkout: `D:/TA3000-production`.
- Runtime data root: `D:/TA3000-data/trading-advisor-3000-primary-20261011`.
- Production launcher: `C:/Users/Admin/run_ta3000_production_nightly.cmd`.
- Product staging bootstrap: `scripts/run_ta3000_product_staging_bootstrap.cmd`.
- Production log: `D:/TA3000-data/logs/ta3000-production-nightly.log`.

Runtime surfaces:

- Production staging is `moex_product_staging`. It is the long-lived product
  runtime surface backed by `D:/TA3000-production` for code and
  `D:/TA3000-data/trading-advisor-3000-primary-20261011` for data. Its containers expose
  the production checkout as `/workspace` and the product data root as
  `/ta3000-data/moex-historical`.
- Production staging runs the supported MOEX updater through Dagster:
  `moex_baseline_daily_update_schedule` owns the nightly tick and
  `moex_baseline_update_job` owns the update work. Windows Task Scheduler only
  bootstraps or refreshes this container runtime; it must not run the updater
  directly with host Python.
- Test staging is `moex_test_staging_on_demand`. Use it for verification runs,
  route changes, seeded smoke tests, and risky data-plane checks before touching
  production staging. It writes under
  `D:/TA3000-data/trading-advisor-3000-verification` and must not mutate the
  production data root.
- Runtime instance names, paths, mounts, and launch defaults are declared in the
  MOEX runtime registry.

Concrete references:

- Product staging registry entry: `moex_product_staging` in
  [deployment/runtime-instances/moex-runtime-instances.v1.yaml](../deployment/runtime-instances/moex-runtime-instances.v1.yaml).
- Test staging registry entry: `moex_test_staging_on_demand` in
  [deployment/runtime-instances/moex-runtime-instances.v1.yaml](../deployment/runtime-instances/moex-runtime-instances.v1.yaml).
- Product staging base compose:
  [deployment/docker/dagster-staging/docker-compose.dagster-staging.yml](../deployment/docker/dagster-staging/docker-compose.dagster-staging.yml).
- Product staging production-checkout bind:
  [deployment/docker/dagster-staging/docker-compose.dagster-product-main-bind.yml](../deployment/docker/dagster-staging/docker-compose.dagster-product-main-bind.yml).
- Product staging bootstrap:
  [scripts/run_ta3000_product_staging_bootstrap.cmd](../scripts/run_ta3000_product_staging_bootstrap.cmd).
- Production nightly runbook:
  [docs/runbooks/app/ta3000-production-nightly.md](docs/runbooks/app/ta3000-production-nightly.md).
- Runtime contract test:
  [tests/process/test_ta3000_product_staging_nightly_contract.py](../tests/process/test_ta3000_product_staging_nightly_contract.py).

`ta3000-production` is not used for feature work, fixes, experiments, or review
branches. Changes reach it only by promoting already-verified `main`. The
promotion cadence is intentionally manual until a separate operating decision
sets a stronger rule.

To make a code change reach production staging, merging to `main` is not enough.
After the change is verified on `main`, promote `main` into the
`ta3000-production` branch and refresh the product staging containers. Until
that branch is updated, production staging continues to run the previous
`ta3000-production` code.

The production checkout and data root must stay separate. The scheduler may
create ordinary runtime/cache traces inside the checkout, but it must not use
the data root as a git checkout and must not clean these data-root folders:
`raw`, `canonical`, `research`, `staging`, `verification`, and
`moex-baseline-update`.

The production launcher pulls `origin/ta3000-production`, not `origin/main`, then
delegates to `scripts/run_ta3000_product_staging_bootstrap.cmd`. The launcher
must not run the MOEX baseline update with host Python. Dagster daemon inside
product staging owns the nightly data job through
`moex_baseline_daily_update_schedule`.

The retired `C:/Users/Admin/run_moex_nightly_backfill.cmd` launcher is kept for
forensic reference only. The target scheduler state is a direct action pointing
at `C:/Users/Admin/run_ta3000_production_nightly.cmd`; if local permissions
block that update, the old path may exist only as a compatibility shim that
delegates to the production launcher and does not run the retired route.

Operator details live in
`docs/runbooks/app/ta3000-production-nightly.md`.

## Guardrails
1. No direct main pushes by default.
2. No legacy gate aliases.
3. No manual bypass when enforced scripts exist.
4. No domain-specific logic inside shell control-plane files.
5. Product-plane work must stay inside isolated app paths unless a governance change is explicit.
6. Critical contour tasks must not claim target closure with scaffold, sample, smoke, or synthetic evidence.
7. Every PR must declare `shell`, `product-plane`, or `mixed`, with boundary rationale when `mixed`.
8. Code navigation should reduce context and risk. Use bounded symbol, pattern, and reference inspection before broad source reads.
9. Broad architecture context belongs to Architecture Orientation Routing, not the general coding loop.

## Change management policy
1. One patch set equals one major governance concept.
2. High-risk surfaces follow ordered series: `contracts -> code -> docs`.
3. Repeated failure rule:
   - First failure: fix and retry.
   - Second failure: stop scope expansion and remediate process.

## Emergency policy
Direct-main emergency requires both:
- `AI_SHELL_EMERGENCY_MAIN_PUSH=1`
- `AI_SHELL_EMERGENCY_MAIN_PUSH_REASON=<non-empty>`

Emergency path is for incident containment only.

## Windows Git protection

Run from the reviewed checkout with Git for Windows in its standard Program Files
location, 64-bit Python 3.12 and the task owner's PowerShell. Use absolute paths
to one or two independent main checkouts. Save the original local config and
info/exclude privately before first installation. One installation covers all
linked worktrees. A new clone needs installation. The existing hook installer
is independent.

```powershell
$roots = @('D:\example\dev', 'D:\example\production')
foreach ($root in $roots) {
    python -I -B -S scripts/install_git_safety.py --repo-root $root
    if ($LASTEXITCODE) { throw 'Preview failed' }
}
# After reviewing the preview, install and register under the current account.
foreach ($root in $roots) {
    python -I -B -S scripts/install_git_safety.py --repo-root $root --apply
    if ($LASTEXITCODE) { throw 'Installation failed' }
}
.\scripts\register_git_maintenance.ps1 -RepoRoots $roots -Apply
```

Omit `-Apply` for the scheduler preview. Use local MSK time. The daily task
`TA3000-Git-Maintenance` runs at 12:30 while the user is logged on, without
wake or catch-up. Deployment fetches should also pass `--no-auto-maintenance`.
No production checkout switch, service restart or history rewrite is involved.
Reapply from reviewed sources for upgrades. Resolve conflicts explicitly.

The installed `.git/ta3000/bounded_repack.py --check` tests the Job and current
conditions. Use Python with `-I -B -S`. Scheduled actions run sequentially.
Check each store's `.git/ta3000/last-scheduled.json` for freshness, status,
reason and metrics. Exit zero includes a safe skip. A scheduler exit code
alone cannot confirm that either store was packed. Direct Git commands have
local tuning only. The 4 GiB commit cap applies to the operator's Windows Job.

Starts require 09:00 to 20:30 MSK, CPU at most 40%, at least 8 GiB each of
available RAM, commit headroom and free disk, no detected Git contention,
fewer than 80 packs, up to 512 MiB of loose objects and at least 256 reachable
unpacked objects. CPU samples and time windows cannot rule out overlapping
workloads. A ten-minute deadline bounds each operation. No automatic deletion
or retry. Investigate stale reports, errors or repeated capacity skips before
planning any separate cleanup. Retaining loose objects can increase disk use.

For rollback disable the task, wait for the operator to exit, then restore only
the affected local keys and added exclude rules against the private backup.
Use `.git/ta3000/installation.json` to identify additions. Keep later edits and
all Git objects. Other clones and application state remain independent.
