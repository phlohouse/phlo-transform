# Phase 5 Nessie environments and WAP

Versioned lakehouse state is a first-class primitive: Nessie references are the
environment, and production changes go through write-audit-publish rather than
writing `main` directly.

## Nessie boundary

`phlo-transform-nessie` provides a `NessieClient` trait, separate from SQL
execution:

```text
get_reference
list_references
create_branch
delete_branch
merge            (with expected target hash)
can_merge
assign_reference (rollback/reset)
```

Two implementations ship: `NessieRestClient` (Nessie REST v2) and
`InMemoryNessie` (offline/tests). WAP orchestration is tested against the
in-memory client.

## Environments

`--ref <reference>` (alias `--reference`) and `--environment <name>` name the
same logical environment for `plan`/`apply`/`run`/`test`; it is recorded in
plans, runs and state. They are aliases — when both are given they must agree.
Without a Nessie endpoint an environment is a state-scoping label only; with
Nessie it maps to the candidate branch and its catalogue. There is no separate
environment abstraction layered on top of Nessie.

Two Nessie addresses exist: `--nessie-endpoint` (or `PHLO_NESSIE_ENDPOINT`) is
the REST endpoint this process calls, and `--nessie-catalog-uri` (or
`PHLO_NESSIE_CATALOG_URI`) is the address written into provisioned catalogues —
the one the warehouse uses. They default to the same value; set the catalogue
URI when Trino reaches Nessie on a different address than the CLI does, e.g. a
container-network hostname versus a host-mapped port.

A provisioned candidate catalogue is a branch view of the whole repository at
the candidate ref, not a view over just the models a run produces. Compiled
SQL therefore qualifies every external source reference into the
environment's catalogue — reads and writes both happen on the candidate
branch, so seeds loaded for a candidate and sources it reads are
branch-consistent and nothing silently resolves through the warehouse's
session catalogue. Source schema enrichment, by contrast, always probes the
project's own catalogue, which is the only catalogue guaranteed to exist while a
read-only preview compiles.

## Reference management

```bash
phlo-transform ref list
phlo-transform ref show ci/pr-1
phlo-transform ref create ci/pr-1 --from main
phlo-transform ref delete ci/pr-1
```

`list`/`show` are read-only. `create` and `delete` are the only commands that
mutate Nessie references directly, and they do exactly what they say — nothing
creates or deletes a branch as a side effect of another operation except the
explicit provisioning on `apply`/`run --ref` and `--cleanup` on
`promote`. `ref delete` also drops the environment's candidate catalogue when
recorded evidence says phlo provisioned it (`catalog_status = created`) — a
catalogue phlo did not provably create is left in place and reported rather than
dropped. Both `ref delete` and `--cleanup` are idempotent: a branch that is
already gone counts as deleted, so a retry after a partially-completed cleanup
still reaches the evidence-removal step. `plan`/`test --ref` resolve the same
environment read-only — they
compile against the candidate's catalogue when it exists and never create
anything — and they fail where a run would: when the environment resolves to
the generated catalogue and the adapter cannot provision catalogues, the preview
fails closed rather than naming a target no run reaches. `ref delete main` is
refused outright: `main` is every environment's default base, not a scratch
branch.

## WAP

```text
PLAN → WRITE candidate branch → AUDIT (tests) → PUBLISH (promote)
```

`apply --ref <candidate> --from <base>` provisions the candidate automatically:

1. the Nessie branch is created from `--from` (default `main`) when missing;
2. a branch-scoped Trino catalogue is created dynamically (Trino cannot switch
   the Nessie reference of an existing catalogue at query time), pointing at the
   branch;
3. models are compiled with that catalogue as the physical target and applied
   there. `main` is untouched until promotion.

The provisioned catalogue name defaults to `phlo_<sanitised ref>_<hash>` — the
readable ref plus 8 hex of its SHA-256, so punctuation-equivalent refs
(`ci/pr-1`, `ci_pr_1`) can never collide on one physical catalogue — and can be
overridden with `--catalog`; `--warehouse` sets the Iceberg warehouse (for
example `local:///tmp/phlo-warehouse` or `s3://bucket/wh`). Because a
catalogue's bound Nessie ref cannot be read back over SQL and the generated
name is a public convention anyone can mint, an existing catalogue is never
adopted on name alone: an `unverified` catalogue is accepted only when a
recorded artifact binds that catalogue to this ref — an artifact that
vetted the catalogue before (recorded with the `catalog_owned_by_phlo`
ownership flag; a pre-flag `unverified` record may itself have been
adopted on the name alone and is not evidence), or an explicit
`ref create --catalog` pin —
and a catalogue another candidate's evidence claims is refused outright.
Refusal rolls back a just-created candidate branch so a failed
provisioning attempt leaves no stray ref. The provisioning records `catalog_status` (`created`,
`unverified`, `unmanaged`) so cleanup drops only catalogues phlo provably
created. Provisioning is recorded as an immutable
environment `EvidenceRecord` in the state store — the portable authority —
and exported to `.phlo/transform/environment.json` (the workspace's
current environment) plus a per-candidate copy named
`environment_<sanitised ref>_<hash>.json`, so one candidate's evidence
survives another being provisioned and similarly-named refs never share a
file. The record is written before the files, so a failed store write cannot
leave a newer artifact masked behind an older record; and re-provisioning an
unchanged binding does not append a duplicate — a new record appears only
when the binding itself changes. Both file and record are removed when the
branch is deleted.

Each record carries the commit the candidate was *provably* cut from as
`created_from` — set when `ref create` or provisioning creates the branch,
and preserved across later re-provisioning. A branch phlo did not create has
unrecorded provenance unless earlier evidence captured it; `promote`
refuses such candidates rather than treat today's target as their base.

A failed run or audit leaves the candidate isolated and does not advance
`main`. The live `nessie_wap_e2e` test exercises candidate isolation, branch
diff, gate evaluation, promotion, stale-promotion rejection and branch cleanup
against Nessie + Trino/Iceberg.

Two reviews precede promotion, one per axis:

- `lineage --diff <git-ref>` — the **code-side** delta: models, datasets,
  columns, tests and dependency edges added, removed or changed relative
  to the merge-base the work branched from, plus the consumers each
  removal orphans and the downstream each lost lineage path affects.
  Persisted as lineage-diff evidence and exported to `lineage_diff.json`;
  `promote` surfaces it as `current`, `advisory` or `stale`. See
  `docs/lineage.md`.
- `diff --from <candidate> --to <target>` — the **data-side** delta:
  dataset classification, schema and contract changes, row counts and
  keyed value diffs between the two Nessie references. Persisted as
  branch-diff evidence and exported to `branch_diff.json`. See below.

## Branch diff

```bash
phlo-transform diff --from ci/pr-1 --to main
phlo-transform diff --from ci/pr-1 --to main --full   # deep keyed diffs
```

With no model argument, `diff` compares two references: every dataset known to
the workspace or recorded in state is classified `added`, `removed`,
`changed`, `unchanged` or `absent`, schema and nullability changes are listed
per model, and row counts come from the catalogues. `--full` additionally runs
keyed value diffs on changed models that declare keys. The report is
persisted as a branch-diff `EvidenceRecord` in the state store — the
portable audit authority `promote` reads — and exported to
`.phlo/transform/branch_diff.json` for inspection. See `docs/diff.md`.

## Promotion

```bash
phlo-transform promote ci/pr-1 --to main
phlo-transform promote --from ci/pr-1 --to main        # equivalent
phlo-transform promote ci/pr-1 --to main --check
```

Promotion is authorised by named gates over **persisted evidence**: every
artifact an audit produces — environment bindings, branch diffs, lineage
diffs — is recorded as an immutable `EvidenceRecord` in the state store
(see `docs/state.md`), so a shared PostgreSQL backend carries the evidence
from whichever machine or CI stage produced it to the one that promotes.
Reads are store-first: a workspace that only has artifact files keeps
working — file evidence the store lacks is imported on read — but a store
read failure fails closed rather than silently falling back to files that
could disagree with what another stage recorded, and an import that
cannot persist rejects the artifact instead of auditing it locally.

The gates, printed and emitted identically in JSON:

```text
PASS run        — run ba168bc5 passed candidate@3f8c…
PASS tests      — 3 tests passed
PASS blocked    — no blocked or cancelled work
PASS schema     — no breaking schema changes
PASS data_diff  — data diff passed
PASS base       — target unchanged since the evidence base was recorded
PASS conflicts  — candidate merges cleanly
```

- `run` — the candidate's latest recorded run finished fully passed **and**
  validated the exact commit being promoted: a passed run is bound to the
  candidate branch's **post-run** head (`reference_hash`), since a Nessie
  branch advances with every write the run makes. A branch that advanced
  since its run — or a run recorded before commit binding — fails this
  gate.
- `tests` — no test in that run failed.
- `blocked` — no model, seed or test was left blocked or cancelled.
- `schema` — a fresh audited diff inspected this pair at these commits and
  found no breaking schema or contract changes, or they were waived with
  `--allow-breaking-schema`. Physical schema breaks come from the audited
  diff; contract breaks (a dropped contract column, a removed contract,
  enforcement turned off, an incompatible type change, a relaxed
  nullability guarantee, a declared rename, a changed or dropped effective
  key) are computed live at promotion time — the workspace's desired
  contracts against the contracts the target environment last recorded —
  so editing a contract after `diff` cannot bypass the gate on stale
  evidence. A state-store error fails promotion rather than reading as "no
  contracts recorded". Without audited evidence the gate fails closed:
  "no evidence" never reads as "no changes". The waiver covers the schema
  gate only — it does not waive provenance or run binding.
- `data_diff` — only evaluated with `--require-diff`; the audited diff
  (the branch-diff evidence from a `--full` branch diff) must exist, pass
  its policies, cover this exact candidate→target pair **at the commits
  being promoted** (the evidence records both refs' resolved heads; a
  report bound to older heads, or to none, is rejected), and still be
  fresh (its recorded versions match both sides' current
  materialisations). A shallow
  branch diff — schema and row counts only, no value-level policies — or a
  diff that compared a relation to itself does not satisfy it. A
  single-model `diff.json` is never promotion evidence: it examined one
  model and cannot certify a branch.
- `base` — the target's hash still equals the commit the evidence was
  established against: the hash-bound diff report's recorded base, or
  failing that the immutable `created_from` provenance recorded when the
  candidate branch was cut. A candidate whose origin is unrecorded and which
  was never audited against this target fails this gate — its base is never
  silently redefined as today's head. A target that advanced fails too; the
  merge itself asserts the hash the gates were evaluated against (the
  evidence hash, or the hash resolved at promotion time when none was
  recorded) so a racing commit is rejected by Nessie rather than silently
  merged. The same holds on the candidate side: a branch that advanced
  between gate evaluation and merge is refused rather than promoted
  unaudited.
- `conflicts` — a non-destructive merge check reported no conflicts. Against
  a real Nessie this is the server's `dryRun` merge: the same conflict
  detection the merge performs, without committing anything.

`--check` evaluates and prints the gates without merging. A promotion that
passes every gate merges, writes `promotion.json` to `.phlo/transform/` and
persists the record in the state store's `promotions` table — promotion id,
candidate/target refs and hashes, plan/run ids, gate results, merged flag,
conflicts, timestamp — for later APIs and audit. The record also carries
`evidence`: the immutable ids of the branch-diff, lineage-diff and
environment records the evaluation consulted, captured at evaluation time,
so a historical promotion names the exact audit rows that authorised it —
no "latest evidence" lookup after the merge can redefine what the decision
rested on. Records written before evidence ids existed simply carry none.
With `--cleanup`, the candidate branch and its catalogue are removed after a
successful merge only; a cleanup failure is reported and fails the command
(the promotion record already persisted still shows the merge succeeded).

## Rollback

```bash
phlo-transform rollback --ref main --to <nessie-hash>
```

Environment-level rollback moves a reference to a known prior hash.

## State

Runs record the environment (Nessie reference). The same logical model version
materialised on one reference is not treated as current on another: state is
keyed by model and environment.

## Limitations

- Trino's Nessie Iceberg catalogue does not support views; candidate environments
  therefore support table and incremental models, and view models must use a
  different catalogue type.
- Iceberg snapshot ids are used for source state and as the branch diff's
  physical version signal when no state record exists, but are not recorded in
  the promotion record itself.
- Promotion merges at the Nessie reference level; a candidate planned against a
  base that has advanced is rejected rather than rebased. `--cleanup` removes
  the candidate after a successful merge.
