# Domains

Transform DAGs merge into the wider phlo graph; scheduling stays in
phlo-transform.

## Ownership

A domain is everything about one topic, in `domains/<name>/`. Its models are in
`transform/`, and its SQL tests in `checks/`.

A model in `domains/<name>/transform/**` inherits domain ownership
`<name>`. A folder inside `transform/` names the namespace, so
`domains/shop/transform/gold/sales.sql` is `gold.sales` in the domain `shop`. The domain is exposed on `CompiledModel.domain` and in `inspect`
(`domain` field in JSON, shown in human output).

## Unified graph

`Compilation::graph_artifact()` is the stable graph interface. Nodes are typed:

- `model` (with `domain` ownership),
- `source`,
- `quality_gate` (tests, including generated assertion tests).

Edges are typed `model`, `source` and `quality_gate`. The orchestrator can
consume this structure (or the library) instead of scraping CLI output and can
collapse a domain's models into a single node.

## Cross-domain dependencies

`select * from manufacturing.batches` inside another domain creates a normal
workspace edge. Policy is declarative:

```toml
[dependencies]
cross_domain = "allow" | "warn" | "error"
```

`warn` and `error` emit a `DEPENDENCIES001` diagnostic; `error` fails
`check`/planning.

## Consumer registration

`ConsumerRegistry` lets the phlo host register non-transform consumers (API
outputs, data products). `Compilation::impact_report_with(target, registry)`
includes them; `impact_report` uses an empty registry. `impact` output has a
`consumers` field.

## Quality gates

Tests and generated assertion tests appear as `quality_gate` nodes, so a
domain can gate a downstream task on transform quality status. WAP promotion
remains phlo-transform's `promote` operation.

## Run correlation

Domain/transform run correlation is represented by the environment/reference
recorded on runs. A dedicated field is not yet added.

## Limitations

- `domain.toml` parsing and task-level graph nodes belong to the phlo host;
  this engine exposes transform-side metadata only.
- Partial transform-group success policy is conservative (all selected models
  must succeed).
- Visibility boundaries (`@visibility`) are not implemented.
