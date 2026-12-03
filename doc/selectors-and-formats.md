# View selectors, exact names and response formats

[All guides](README.md) · [Readers](readers.md) · [Caches](cache-and-warmup.md)

Selectors resolve authored column names and explicit mappings. Identifier comparison
is case-insensitive; punctuation and identifier parts remain distinct. The framework
does not invent snake/camel spellings, suffixes or join aliases. Duplicate output
column names are errors rather than silently overwritten or renamed.

For example, `b.id`, `b_id` and `bid` are distinct names unless the author explicitly
maps them. `name` and `Name` use the existing case-insensitive identifier comparison.
If joins produce two `id` columns, choose explicit unique output names.
An authored alias
must retain its source-column and public-field identity through query building,
projection, cache reuse and serialization.

For a named DQL graph, an outer direct-column alias renames a Go field while
retaining its original SQLX mapping and vendor output. A real alias inside the
view SQL remains a SQL result name. Public `format`/`json` names are separate.
See the [v1 shaping contract](shaping-contract.md) before changing these names.

## Scope each selector to a view

Use `.QuerySelector('inventory')` in DQL or
`querySelector:"inventory"` in Go. The target is the declared view identity,
not the output holder path or a guessed SQL alias. The selector property comes
from the declared logical control, such as Fields, OrderBy, Offset, Limit, Page
or Criteria. An optional second argument overrides that inferred property:
`.QuerySelector('inventory', 'page')` supports any independently named declaration.
The existing one-argument form is unchanged. Binding locations are authored
independently; no prefix or SQL-alias heuristic determines the selector target.

A binding enables its property only if view policy is unspecified. Explicit
permissions take precedence: `selector_order_by(inventory,false)` in DQL or
`selectorOrderBy=false` in a Go view tag remains disabled even with an OrderBy
binding. The same rule applies to fields, criteria, limit, offset, and page.
Code constructing canonical metadata can use `Selector.SetPermission` to retain
the distinction between an explicit false and an unspecified boolean.

Declaration fragment; adapt to the [complete reader contract](../llm/datly-reader/references/reader-examples.md#parameterized-dql-reader)
with the target view identity and existing input/output bindings.

```sql
#define($_ = $Fields<[]string>(query/fields).Optional().QuerySelector('inventory'))
#define($_ = $Limit<int>(query/limit).Optional().QuerySelector('inventory'))
#define($_ = $Offset<int>(query/offset).Optional().QuerySelector('inventory'))
```

This fragment needs a view named `inventory`. Each explicit `QuerySelector`
declaration enables its own property on that view; no duplicate
`selector_fields`, `selector_limit`, or `selector_offset` setting is required.
For independently named controls, prefer the optional explicit property:

```sql
#define($_ = $FlightsPage<int>(query/flightsPage).Optional().QuerySelector('flights','page'))
#define($_ = $FlightsFields<[]string>(query/flightsFields).Optional().QuerySelector('flights','fields'))
```

These declarations use authored names; automatic relation-prefix generation is
not implied. The equivalent explicit `.Tag('querySelector:"view=flights,property=page"')`
form also remains supported. Conflicting fluent and tagged declarations are rejected.

Child/sibling views have independent controls. Selector policy settings remain
available for defaults, caps, allowed columns/methods, and selectors injected
without a declared field. Offset requires a positive limit; page and limit
follow the view's supported pagination policy. Use bound values for Criteria
and exact authored order mappings; arbitrary SQL expressions are not request
input. A declared Criteria field uses the compiled view's columns when no
narrower `selector_filterable` allowlist is authored.

Allowed source columns must actually belong to the selected query/view and the
authored public policy. A column's existence does not grant access. In the default query mode, omitted
relations do not execute solely to populate hidden payloads. Keep complete
join keys internally for relation assembly, even when no parent scalar is
selected. Request-specific presentation must not mutate shared registered shapes.

## Select a stored field through its MCP contract

A stored reader field declared with `json:"-" selectorVisibility:"contract"`
can be selected in MCP when the effective output contract gives it a public
name. Author the tags with `tag(view.column, 'json:"-" selectorVisibility:"contract"')`
and use the name from the MCP output contract in `Fields`. Datly validates
the field before reading from the database and uses the normal sparse output
filter. With the default HTTP contract, the field's Go and SQL aliases yield
the standard unknown-field error.

## Preserve lifecycle inputs during response selection

`Fields` projects SQL scalars and prunes relations by default. For a view whose
`OnFetch` or `OnRelation` hooks compute public values from other scalars or
relations, author `selector_field_selection(view,'outputOnly')` in the outer
DQL SELECT. The generated view tag is `selectorFieldSelection=outputOnly`;
canonical metadata uses `Selector.FieldSelection = spec.FieldSelectionOutputOnly`.
`query` explicitly selects the compatibility default. Unknown modes fail loading.

In `outputOnly` mode, request `Fields` still uses native name validation and the
same output filter for JSON and tabular formats. The view reads its complete
internal scalar and relation graph so hooks receive the same inputs as an
unselected read. Dynamic Contract still controls field visibility. This choice
retains the complete read workload even for a small response. Explicit trusted
`Columns` and relation restrictions continue to narrow reads. Each child view
keeps its independently authored mode and selectors; the mode does not mutate
request values or shared view policy.

For an unbounded, to-many child read whose parent derives values from all
authorized children, `selector_window_after_relation(child,true)` applies
explicit MCP order, page, offset and limit after the relation hooks complete.
The existing child query and default hook ordering supply the complete graph.
REST keeps its query-phase selector behavior. The existing whitelist governs
explicit ordering and must name projected integer fields. Null sorts first in
ascending order. With no ordering request, paging follows the order left by
the lifecycle hook. Use output-only selection when projected fields also feed
the lifecycle calculation.

## Formats and their bounded representations

Datly v1 uses Structology’s `encoding/csv` codec for CSV, including standard
double-quote escaping. The legacy SQLX CSV package is unchanged.

The candidate's multiview v4 output uses native typed codecs and a per-request
presentation plan. JSON/CSV/XML/tabular/XLSX project only selected output fields.
This format proof is separate from acceptance of the active naming correction.

| Format | Shape and null behavior |
| --- | --- |
| JSON | Declared direct/enveloped typed output; omitted fields differ from selected nulls. |
| CSV | Selected headers and records; nested relation slices expand as a Cartesian table. Selected null is `null`, zero is `0`. A flat row cannot distinguish no child from one all-null child. |
| XML | Default `result` root and `row` for direct rows; named holders retain their names. Selected null holders/scalars use `nil="true"`; empty nonnil holders remain explicit elements. |
| Tabular | Native header/value arrays, including nested selected relations; zero/null remain `0`/`null`. Envelopes embed native tabular output. |
| XLS/XLSX | Native XLSX workbook bytes, selected headers/cells; numeric zero stays zero and null is a blank cell. Both supported route names use XLSX, not a separate binary XLS encoding. |
| Raw bytes | Application declares media type/status/headers and static documentation; raw bytes do not acquire inferred field selection or an MCP object schema. |

Configure format selection through the actual HTTP output policy. Do not derive
new format spellings or aliases. Test each exposed media type with the active
build, including empty data and relation-only projection.

CSV and XLS/XLSX use the effective output Contract's enum scalar codecs, including
output-only aliases, before passing typed values to their existing encoders.
Column names and relation expansion stay with those encoders. Field selection
composes with Contract visibility before encoding, so a hidden value cannot
trigger a strict-unknown enum error. Contract policies that remove managed enum
tags preserve storage values for REST exports. Source models remain unchanged.
XML and tabular retain their existing scalar representations; JSON-specific
custom owners do not acquire spreadsheet support.

## Singleton authority

A named `output/view` or `output/body` holder can identify a struct/pointer
singleton. Explicit `DataField` is another existing owner input. A direct root
requires cardinality One; a pointer alone does not establish reader authority.
The singleton becomes a typed zero-or-one row sequence for row-oriented codecs.

Nil named singletons yield header-only CSV and empty tabular rows while preserving
the surrounding envelope and siblings. A nil envelope retains empty CSV / null
tabular behavior. Arrays use typed slice carriers for native codecs. Selected
fields must not cause a child collection to be mistaken for the root result.
JSON envelope shape is preserved. The scoped singleton/body approval covers
these reader-versus-codec authority rules.

## Acceptance

Check exact valid names, rejected spelling variants, explicit aliases and duplicate
output errors after the correction is accepted. Exercise two views sharing Go
row types, independent selectors, complete keys, zero/null/empty relations and
concurrent requests with different projections. Validate native cache hits with
the source unavailable and cube measure narrowing with every dimension retained.
