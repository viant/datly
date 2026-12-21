## Warmup query cases

The DQL parser supports a dedicated connector, an index column/parameter and case
values:

Declaration fragment; adapt to the [complete reader contract](../../llm/datly-reader/references/reader-examples.md#parameterized-dql-reader)
with the target view identity and existing input/output bindings.

```sql
#setting($_ = $cache_warmup('order_id', 'Connector=bq_metrics_prewarm', 'IndexParameter=OrderId', 'Period=today,yesterday', 'Granularity=hour,day'))
```

This fragment requires those canonical input parameters, index column and both
connectors to exist. The `Period`/`Granularity` values expand into combinations;
select limits deliberately rather than accidentally warming an unbounded product.
Configured `CacheWarmupSettings` additionally exposes `Name`, `Priority`,
`Limit`, `MaxCases`, `FieldNames`, `IndexColumn`, `IndexParameter`, `IndexMeta`,
`Connector`, `ResultFetchWorkers`, `CaseRefs` and `Cases`. Per-case field names and excluded defaults
belong to the typed settings; do not invent DQL options for every Go field.

For a BigQuery warmup, add `'ResultFetchWorkers=4'` to the declaration to
fetch result ranges concurrently during the fill. The driver delivers rows in
query order. The setting accepts positive integers. An explicit `1` requests
sequential paging, and the driver caps concurrency at eight. Omitting the
setting preserves the incoming context and the driver's default sequential paging.

When source SQL uses the native field selection to choose its fact table or joins, warm each required selection separately. `FieldNames` selects columns to store. Supply the logical selection through the reader's typed `kind=selectors` input. For example, a typed cache policy can set the following cases for a reader with a `Selection state.Selectors` input and a `facts` view. Each JSON string is one case value.

```json
{
  "cases": [{
    "set": [{
      "name": "Selection",
      "excludeDefault": true,
      "values": [
        "[{\"Name\":\"facts\",\"Fields\":[\"campaign_id\",\"clicks\"]}]",
        "[{\"Name\":\"facts\",\"Fields\":[\"campaign_id\",\"clicks\",\"data_spend\"]}]"
      ]
    }]
  }]
}
```

Use the same selector column names and ordering as the ordinary request. Preparation and fill bind the native selector for each case. Exact cache replay then uses the resulting query and arguments. A projection that changes row membership needs its own matching query.

A cache may declare several warmups: the singular `Warmup` plus an ordered
plural `Warmups` list, with named reusable case sets in `SharedCases`. The
singular contract is unchanged and executes first; plural entries follow in
declaration order and each warmup owns its cases, connector, limits, projection
and index settings. `CaseRefs` expand per warmup ahead of inline cases with no
cartesian product across indexes and no shared mutable case slices. Duplicate
effective warmup names or index identities (an absent name derives from
`IndexParameter`, then `IndexColumn`) fail initialization, and an empty plural
list never shadows a valid singular warmup. A regular request selects the most
restrictive supplied index by explicit `Priority`; equal priorities let the
later, more specific declaration win. Required index inputs are omitted only
for the warmup that owns them.

`IndexMeta` selects related output queries for warmup too. Each target needs its
native cache service. Limits and counts describe completed warmup work, not a
promise that every later query shape can reuse it. Partial failure can leave
already-populated entries; warmup is not a cross-query cache transaction.

After native reader initialization, `exec.ReaderWarmupTargeter.WarmupTargets()`
exposes each scheduled policy with `Origin`, `PolicyRef`, `CacheName`, `Backend`,
and a `Work` list. Native `Origin` is `inline` for policies supplied by the
component/view and `host` for policies loaded from host configuration. `PolicyRef`
is the selected logical host configuration key, distinct from `Settings.Name`
(the policy's own name) and `CacheName` (storage configuration). It is empty for
inline policies. Custom targeters may leave origin unset when it is not known.
Inline policies using host-configured storage still have `Origin=inline`.
Reading this metadata does not execute reader SQL or populate caches.

### Targeted inline root and child plans

Bind storage independently, then declare a plan for the root or any child:

```sql
#setting($_ = $cache_warmup_cases('recent', 'Period=today,yesterday', 'ExcludeDefault=Period'))

SELECT orders.*, items.*,
       use_cache(orders, 'shared'),
       use_cache(items, 'shared'),
       cache_warmup(orders, '', 'Limit=0'),
       cache_warmup(items, 'order_id', 'CaseRefs=recent', 'Limit=0')
FROM orders
LEFT JOIN items ON items.order_id = orders.id
```

This is a declaration fragment; declare the `Period` input in the component and
supply the `shared` cache through host configuration. Three or more arguments
select an inline plan: view, index column, then the existing component warmup
options. An empty index column declares a non-indexed plan. `Limit=0` explicitly
requests no row limit; omitted budgets remain omitted. Repeated declarations
reuse component rules: compatible index identities merge cases, while distinct
indexes append ordered policies.

Exactly two arguments retain the host-reference meaning:
`cache_warmup(items, 'startup')` selects the host policy configuration `startup`.
It does not declare an inline plan with index column `startup`.

For the root, a nonempty targeted inline collection takes precedence over
component `$cache_warmup(...)` settings, which take precedence over the host
binding. Children select targeted inline policies before their host binding;
ordinary children do not inherit root policies. Nil, empty, and all-nil
collections retain fallback behavior. Select one policy collection as a whole;
do not merge policies across these sources.

Inline `CaseRefs` resolve only against the component's `$cache_warmup_cases`
definitions, with detached cases for each view. Case definitions alone neither
enable root storage nor schedule root work. Missing case sets and malformed
authored inline options remain errors, even when another policy source exists.

A missing selected host reference remains an initialization error. A host
reference shadowed for policy resolution is not reported as `PolicyRef`.
Storage resolution remains independent: without an explicit storage binding,
that host configuration may still supply storage and must pass native storage
validation. Different views may therefore report different policy origins.

`Backend` is `afs` or `aerospike`; it is empty for a supplied service whose
backend cannot be reliably identified. `CacheName` is the selected logical
configuration name or explicit view binding and may be empty for unnamed caches.
Provider URLs, credentials and storage locations are not included in these fields.

`Work` describes the actual view/policy selections for that target, including
output views added by `IndexMeta`, using execution's native work expansion.
Each work item's `Origin` and `PolicyRef` describe its effective policy: fallback
work added by `IndexMeta` inherits the parent's policy source, while a summary's
own policies retain their own source. The containing target identifies the
originating scheduled policy. These work entries are descriptive: do not schedule
them separately. Returned settings and
work lists are detached snapshots; changing them does not change the reader.

## Choose the warmup identity to match the SQL

For a query that always filters one ID, warm the concrete parameter case without
an index column:

```sql
#package('example.com/app/records/warmup')
#setting($_ = $input_type('RecordsInput'))
#setting($_ = $output_type('RecordsOutput'))
#setting($_ = $case_format('lc'))
#setting($_ = $route('/records', 'GET'))
#setting($_ = $connector('main'))
#define($_ = $ID<int>(query/id).Required())
#define($_ = $Records<[]*Record>(output/view))
#setting($_ = $cache_warmup('', 'ID=1'))
SELECT r.id, r.name, type(r, 'Record') FROM records r WHERE r.id=:ID
```

Configure `main`, `records(id,name)` and the native read cache for this reader.
`RecordsOutput.Records []*Record` receives the root rows as JSON `records`.
The explicit `ID` input supplies the exact warmup SQL/argument pair;
another ID can fill its own lazy cache entry. A successful warmup response alone
does not prove later reuse: verify the read after making the database unavailable.

Indexed warmup needs an all-row form of the query. Ordinary lookup clears the
configured index parameter when computing the warmup identity, then retrieves
its requested groups. The authored predicate must support that cleared-input
form, and warmup must use the same identity. Combining fixed `id=:ID` SQL with
`IndexParameter=ID` and a concrete `ID=1` warmup case produces different identities.
Use per-query warmup for that SQL, or author an optional predicate and warm its
whole-group form. Other inputs, such as tenant authorization and period, remain
part of the identity and must match.

When an authorization predicate calls `SelectCacheIndex`, native cache selection
must match a configured warmup index. A selected column without a configured
index vetoes indexed replay; the reader executes its authorized SQL instead,
without falling back to request-supplied indexes. Configured selections still
use their canonical warmup, and reads without an authorization selection retain
ordinary request-based matching. Ambiguous matching indexes, invalid selections,
authorization failures and invocation-scope violations remain errors.


> Packaging boundary: Exact maintained author-facing section: includes declarative configuration and behavior; excludes repository navigation, implementation/test evidence and unrelated authoring workflows. Other feature contracts remain in the canonical skill references.
