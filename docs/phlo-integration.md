# phlo integration

phlo consumes this engine through the `phlo-transform` Python package in the
[phlo monorepo](https://github.com/phlohouse/phlo/tree/main/packages/phlo-transform).
The package is an adapter, not a second compiler: every semantic answer comes
from this CLI's JSON reports.

## Contract the adapter depends on

| Command | Fields used |
| --- | --- |
| `list --json` | `models[].{name, namespace, materialization, target, version, path, tags, owner?, depends_on, sources, incremental?, key?, problem?}`, `tests[].{name, targets, sources, warns?, problem?}`, `sources[].name`, `diagnostics[].{severity, message, models?, test?, path?, line?}` |
| `run --json` | `status`, `run_id`, `plan_id`, `counts`, `warnings`, `models[].{model, status, duration_ms, query_id, failure?}`, `tests[].{test, status, row_count, failure?, sql?}` |
| `test --json` | `tests[].{test, status, row_count, failure?, sql?}` |
| `capabilities --json` | `version`, `contract`, `adapters[]`, `features[]` |
| `check --json`, `plan --json`, `lineage --json`, `doctor --json` | Passed through unchanged by `phlo transform <command> --json` |

`capabilities --json` needs no workspace. A host reads `adapters` to decide
which query engines it can run on and `features` (`full_refresh`,
`partition_key`, ...) before passing the matching flags, instead of assuming
what a binary supports. `contract` is bumped only for a breaking change to
the fields above.

`tests[].sql` is the query that returned violating rows, as it ran. It is only
present when a test returned rows, so a host can show them. The status of a
`-- @warn` test that returned rows is `warned`.

`models[].problem` is why a model cannot be built. A host leaves such a model,
and the models that depend on it, out of a run: a run that needs one is refused.
`tests[].problem` is why a test cannot run. It is reported as failed, and stops
no model. A diagnostic without `models` and `test` is an error of the workspace,
which stops every run.

These fields are treated as a machine-facing API. Additive fields are safe;
renames or removals need a coordinated adapter change.

## Mapping to phlo assets

- One compiled model becomes one phlo asset. The default key is the last
  dotted name segment (`analytics.stg_orders` becomes `stg_orders`), which
  matches a dbt model name so a migrated project keeps its asset keys.
  `PHLO_TRANSFORM_ASSET_KEY=logical` keeps the namespace prefix.
- `depends_on` becomes asset dependencies. Source-to-asset edges are declared
  by the project in the provider-owned table below, because the engine
  resolves sources to physical relations and does not know the ingestion
  assets.
- `incremental` (`{"strategy": "partition", "columns": ["d"]}`, absent for
  non-incremental models) tells the host which models can run one partition
  at a time: a partition model with exactly one column becomes a daily
  partitioned asset whose runs pass `--partition-key`.
- `key` (`["order_id", "line"]`, absent without one) names the columns of
  `@key`, or of `@incremental key=`. The host matches rows on it when it
  compares two builds of a model.
- `owner` (absent when not declared) is the model's `@owner`, or the owner set
  in configuration. The host records it on the asset.
- Each test whose `targets` include the model becomes an asset check. It is
  blocking, unless the test has `warns`.
- A test without `targets` reads only sources. It becomes a check of a model
  that reads one of them.
- Materialising an asset runs `run --select <model> --json`; a failed model
  or test becomes a failed asset run, never a silent skip.

```toml
# phlo.toml - ignored by the engine, read by the phlo provider
[phlo_transform.sources]
"raw.orders" = "sling_orders"
```

## Orchestrated execution

The adapter resolves the phlo query engine and passes `--adapter trino`, the
endpoint and catalogue, and `--trino-catalog`. A non-main runtime ref is
provisioned through phlo's `RefQueryCatalogManager` and passed as
`--catalog` with `--environment <ref>`, so writes land in the ref's catalogue
rather than `main`.

Without orchestration the adapter does not guess: the CLI's own adapter
defaults and error guidance apply unless `PHLO_TRANSFORM_ADAPTER` is set.

## Version compatibility

`phlo transform install` downloads the engine of the commit phlo pins from the
engine image below. The JSON contract above is what makes an independently
released engine safe to upgrade.

## Engine image

Every commit on `main` publishes the engine binary as a scratch image,
`ghcr.io/phlohouse/phlo-transform-engine:<full commit SHA>`, for linux/amd64,
linux/arm64, darwin/amd64, darwin/arm64 and windows/amd64. The Linux binaries
are built on manylinux_2_28, so they run on any glibc 2.28+ base. phlo pins one
commit and its image digest. Its service images copy `/phlo-transform` from that
image, and `phlo transform install` downloads the binary for the machine it runs
on (`phlo-transform.exe` on Windows), so neither spends 15 to 20 minutes on a
Rust build. `workflow_dispatch` with a commit SHA publishes the image for an
older commit.
