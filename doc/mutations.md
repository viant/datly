# Writer lifecycle: transcription, generated mutators and application behavior

[All guides](README.md) · [Programming model](programming-model.md) · [DQL grammar](dql.md) · [Reader/writer diagrams](hooks.md)

This guide follows a writer from authored DQL through generated code, request
binding, database comparison, hooks, transactions and response delivery. The
generated mutation policy emits pure Go code. Its typed handler, capture,
validation, sequencing and DML support execute as Go. Direct generated Go and
authored Go handlers use the same invocation capabilities with explicitly
selected orchestration. Reader generation is a separate choice; Datly does not automatically
generate a combined reader/writer component in one struct.

## Application binding boundary

Application Inputs, handlers and lifecycle hooks bind public Xdatly interfaces.
Datly provides their scoped implementations. Keep framework implementation imports
in runtime/bootstrap adapters rather than business packages.

| Capability | Application contract |
| --- | --- |
| Component invocation and typed request/seed | `handler.ComponentInvoker`, `handler.ComponentRequest`, `handler.WithInput` |
| Buffered writes and sequencing | `handler.DML`, `handler.Sequencer` |
| Validation and mutation reports | `handler.Validator`, `handler.MutationReporter` |
| Difference calculation | `differ.Differ` |
| Logging and responses | `logger.Logger`, `response.Status` and public response contracts |

Here `handler`, `differ`, `logger` and `response` are packages under
`github.com/viant/xdatly`. Retain the existing binding kinds, canonical component
identity, presence markers, authorization, shared DML buffer and transaction owner.
Do not construct a Datly runtime implementation to satisfy application DI. Existing
Datly invocation contracts remain supported for compatibility; new application
examples use Xdatly. Runtime-only options require the documented runtime adapter
and must not be presented as fields of the public Xdatly request.

## Contents

1. [Choose the writer product](#choose-the-writer-product)
2. [Describe the writable graph](#describe-the-writable-graph)
3. [CLI generation and generated code](#cli-generation-and-generated-code)
4. [Walkthrough: transcribe, then add application logic](#walkthrough-transcribe-then-add-application-logic)
5. [Understand the complete lifecycle](#understand-the-complete-lifecycle)
6. [Separate the four kinds of state](#separate-the-four-kinds-of-state)
7. [Use Has markers for sparse requests](#use-has-markers-for-sparse-requests)
8. [Understand SyncPresence](#understand-syncpresence)
9. [Backfill invariant groups](#backfill-invariant-groups)
10. [Customize the writing hooks](#customize-the-writing-hooks)
11. [Inject services and publish messages](#inject-services-and-publish-messages)
12. [Control errors](#control-errors)
13. [Shape custom output](#shape-custom-output)
14. [Understand finalizer selection](#understand-finalizer-selection)
15. [Sequence IDs and reconcile foreign keys](#sequence-ids-and-reconcile-foreign-keys)
16. [Regenerate and test](#regenerate-and-test)

## Choose the writer product

Select the write operation in the CLI and declare the HTTP route in DQL.
The usual combinations are:

| CLI operation | Route method | Intent |
| --- | --- | --- |
| `patch` | `PATCH` | Apply supplied fields while preserving omitted values. |
| `post` | `POST` | Insert the writable graph. |
| `put` | `PUT` | Apply the generated update policy for the writable graph. |
| `patch` or `put` | `DELETE` | Use an explicit physical delete marker, or compose deletes from a relation-free auxiliary root's component lifecycle. |

Generation emits Go and creates the request/output contracts and state reads
needed by the operation. The route method alone does not generate that code. Native `post` generation
also supports an authored `PATCH` route when the application requires insert-only
behavior under that transport. It retains POST mutation semantics: an existing
identity does not turn the request into an update.
An auxiliary DELETE root declares `lifecycle_type` and has no delete or
concurrency markers. Its lifecycle validates the canonical input and invokes
child writers through the shared buffer; the parent performs no automatic row
DML. The selected PATCH/PUT policy and normal lifecycle linking and signature
checks still apply. The DELETE transport does not imply deletion by omission.
For a sparse update, Datly matches the authorized previous database rows using
complete identities; the application authors the graph and lifecycle behavior.

A reader is generated separately with `get` and its own DQL/package. An
existing application handler remains an explicit alternative with its own
orchestration; it is not required for this generated-writer workflow.

### Keep an existing imperative writer's persistence ownership

A same-package `handler_factory` can generate its local Input/Output and SQL-derived
body while the application handler retains its existing scoped DML and sequencing.
Use canonical `transcribe post` for this factory path with the authored POST, PATCH
or PUT route, or a DELETE route with independently declared Current reads. The
public route remains exactly as declared; the factory path does not synthesize an
automatic mutation handler. Ordinary `transcribe put` continues
to select the generated update policy described above.

When a request body is needed, declare one body parameter as the direct generated
`*Record` or `[]*Record` type.
An object remains an object; a collection remains a collection. Describe the row
in the DQL SQL graph, using the real authoring connector so transcription derives
columns, keys and FK metadata. Regeneration updates that shape after schema changes.
An optional object binds omitted data and explicit null to nil, preserving its
presence marker so the application's original validation can distinguish them.
An explicit existing codec may normalize an alternative provider source, provided
its declared output is exactly the local SQL-derived `*Record` or `[]*Record`.
For example, `$Data<json.RawMessage,[]*orders.Record>(body/data).WithCodec('orders.RecordJSON')`
uses an imported `encoding/json` source and a discovered application codec factory.
Transcription keeps SQL as body-shape authority and derives cardinality from the
codec destination. The native compiler validates the source type and codec factory.
Missing, foreign, value or wrapper destinations, extra body parameters and body
emission remain rejected. Use the existing `.WithStatusCode(400)` parameter option when the
original contract requires codec input errors to return HTTP 400.
A codec cannot replace the generated body with an unrelated application type.

A Current-only DELETE factory needs no body graph. Its declared read views generate
the Input fields and bind before the handler runs; the handler decides which rows
to delete through scoped DML. The HTTP verb does not infer deletion or create an
automatic mutation handler.

A factory with or without a SQL-derived body can borrow an independent authored
Current row in its own package or another package. A local row may use its bare
name, canonical package identity or a declared import alias in the view parameter,
for example `[]*Record` or `[]*rows.Record`; keep the SQL
projection in DQL. Transcription links that exact type and preserves its SQLX
column mappings and presence marker. Fetched rows do not acquire write presence;
the handler sets the fields it intends to write. Mixed generated `?` read rows
continue to evolve from their SQL schema independently.
The fresh body root and its generated descendants remain owned by body SQL;
borrowing an independent local row does not replace that authority.
The borrowed row retains its canonical package identity when other imports
declare a row with the same name.

The explicitly selected factory package owns generated contracts even when the
DQL is stored elsewhere. Borrowed local rows must be exported authored types in
the selected Go build; a stale generated row is not reusable type authority.
Borrowed rows cannot declare generated destinations, change wrappers/cardinality
or use CAST to redefine their fields. Keep a named type anchor such as
`var _anchorRecord = reflect.TypeFor[Record]()` when the row needs runtime package
discovery; an anchor retains the type without registering it.

When a Current read shares the SQL-derived body row, it may select physical
columns explicitly excluded by the body's `internal_transient(column)` metadata.
The reader consumes those values, including SQL NULL, without assigning them to
the body, marking presence or creating scalar read indexes. Those fields remain
excluded from SQLX writes, JSON and diffs. Current cannot introduce an unrelated
field or widen the body; physical source identity must be unambiguous. Ordinary
mapped fields retain their type and CAST checks.

The body SQL is a shape source, not an executable body read or a second persistence
owner. Independent Current/read parameters retain their normal native bindings.
The handler uses the invocation's existing `handler.DML` and `handler.Sequencer`
capabilities. With buffered composition, child calls share the caller's journal;
only its completion owner executes and commits the writes. Do not flush from a
child, or queue those same records through another generated writer.

## Describe the writable graph

### Queue one statement, optionally retaining its inserted identity

For a single static INSERT, UPDATE or DELETE that does not return an identity,
use the existing buffered `Execute` call. Its arguments are typed scalar
Input/Output fields in SQL placeholder order:

```sql
#package('pkg/constraints')
#setting($_ = $route('/constraints/{type}', 'PATCH'))
#define($_ = $ConstraintType<int>(path/type))
#define($_ = $Identity<int64>(output/body))

$dml.Execute("UPDATE constraints SET audience_ids = '' WHERE type = ?", $Input.ConstraintType)
```

Run `datly transcribe patch` with the normal source and destination options.
This queues the authored bulk statement rather than reading identities and
rewriting it as individual row updates. The normal root completion owns its
transaction and reports execution failures; a child does not commit or flush.
`Execute` does not populate `Identity` or expose a rows-affected result.

For a route whose write is one static INSERT, operation-based transcription can
generate a typed buffered statement handler. Declare scalar inputs and a signed
integer output destination, then author the statement in DQL:

```sql
#package('pkg/records')

#setting($_ = $route('/records/{name}', 'PATCH'))

#define($_ = $Name<string>(path/name))
#define($_ = $Identity<int64>(output/body))

$dml.ExecuteWithResult("INSERT INTO records(name) VALUES (?)", $Output.Identity, $Input.Name)
```

Run `datly transcribe patch` with the normal source and destination options.
Generation preserves this route's lack of a request body. An optional single
SELECT graph can supply SQL-derived output shapes; its wildcard fields evolve
when the authoring schema changes and the component is regenerated. That graph
does not add a second persistence owner or an automatic response read.

The generated handler binds the invocation's existing DML capability and queues
the exact SQL and typed arguments. Root completion executes it in journal order
using the existing shared buffer and transaction. The statement's `LastInsertId`
is checked for signed overflow and assigned before output finalization,
independently of `RowsAffected`. Application input initialization and validation
and output finalization use the normal contract lifecycle. An injected child
does not flush the caller's buffer.

`ExecuteWithResult` accepts one static INSERT with one explicit VALUES row,
scalar Input/Output field arguments, and an addressable signed integer identity
destination. `Execute` accepts one static INSERT, UPDATE or DELETE with scalar
field arguments and no result destination. Both reject dynamic SQL, multiple
writes, transaction control, DDL, record sequencing,
reconciliation, identity/action policies, entity hooks and mutation tokens.
It does not allocate IDs, classify inserts versus updates, retry statements,
or query an identity afterward. Other writable graphs continue to use their
existing generated mutation policy.

Use `ExecuteWithOptionalResult` only when the source contract permits an
unavailable inserted identity. It accepts the same static INSERT and destination
as `ExecuteWithResult`. A `LastInsertId` extraction error or nonpositive ID leaves
the destination unchanged; a positive ID uses the same checked assignment.
SQL execution, overflow, cancellation and transaction completion errors still
fail normally. The default `ExecuteWithResult` remains strict. Optional result
handling adds no identity query or retry; any existing conditional fallback
belongs to the application after successful completion.

Arguments may also be one pointer to a supported scalar, including `*time.Time`.
A nil pointer binds SQL NULL; a nonnil pointer binds its value, including zero.
The original pointer is queued without dereferencing or snapshotting, so keep
its target stable until the caller completes the buffer. Pointer identity
destinations, double pointers, records and collections remain unsupported.

### Typed buffered updates

For an existing typed record update, use the canonical two-selector statement:

```sql
$dml.Update($Input.Table, $Input.Row)
```

Declare Table as a string input and Row as a pointer to the existing named record
using its qualified type/import. Transcription generates a call to the existing
`Update(string, any) error` capability, retaining the original record pointer,
SQLX mapping, sparse Has markers and NULL values. It adds no reads, allocation,
classification, flush or transaction owner. The queued record is observed using
the existing runtime timing; do not mutate it after the application has finalized
its intended values.

Prefer this form over expanding a typed update into a column list and opaque
`Execute` SQL. Typed operations preserve buffered record metadata used by later
reference validation; an opaque SQL statement intentionally cannot provide that
proof. Never compensate by flushing the caller early or weakening validation.
Existing legacy Update syntax retains its original transcription path.

Buffered statements can use declared immutable identifier constants with the
same quoted identifier notation as reader SQL. For example, a declared
`$const('Table','CONSTRAINTS')` permits:

```sql
$dml.Execute("UPDATE `${Table}` SET AUDIENCE_IDS = '' WHERE TYPE = ?", $Input.ConstraintType)
```

The compiler validates the SQL using the authored default while preserving the
original template. The generated handler binds the server's effective constant
and uses the existing identifier renderer before queueing. Request query/body
values do not select the target. Invalid identifier values fail before queueing;
ordinary values remain bound scalar arguments. Request templates, calls and
unknown constants remain unsupported.

For an explicit SQLX row batch, a generated statement handler accepts four
canonical selectors:

```sql
#define($_ = $Table<string>(param/table))
#define($_ = $Rows<[]*model.Record>(param/rows))
#define($_ = $BatchSize<int>(query/batchSize).Value('8000'))
#define($_ = $Affected<int64>(output/body))
$dml.Insert($Input.Table, $Input.Rows, $Input.BatchSize, $Output.Affected)
```

Use `$dml.Delete` with the same arguments for key-based deletion. The linked row
shape must expose SQLX column tags and, for deletion, primary-key tags. Batch size
must be positive, rows must be a typed slice of nonnil struct pointers, and the
result must be an addressable `int64` Output field. The existing SQLX service
builds statements; affected rows come from the database after successful journal
execution. Empty slices queue no write. Root completion owns the transaction,
including rollback if a later chunk fails. Explicit batch size does not create
an independent commit per chunk. Existing two-argument DML calls retain their
existing handling.

For MySQL's fixed `INSERT IGNORE` behavior, use the same four selectors:

```sql
$dml.InsertIgnore($Input.Table, $Input.Rows, $Input.BatchSize, $Output.Affected)
```

This emits `INSERT IGNORE INTO` through SQLX's existing row/column binder and
requires MySQL; other dialects reject the mode. It accepts no fifth conflict
suffix. Ordinary `Insert` continues to emit `INSERT INTO`. Map only the intended
insert columns: when the database owns an omitted AUTO_INCREMENT ID, leave that
ID out of the row type. A mapped identity still follows the existing source-slice
requirement for a native allocated identity before queue admission. Perform
business filtering and first-occurrence deduplication before queueing, retain
row order, and set BatchSize to the complete qualifying row count to preserve
one multirow statement. Empty rows remain a no-op and completion remains with
the caller. `ON DUPLICATE KEY UPDATE`, including a no-op update, does not preserve
IGNORE's warning, trigger, or timestamp behavior and is not a substitute.

For a MySQL conflict update, Insert accepts an optional fifth SQL string literal:

```sql
$dml.Insert($Input.Table, $Input.Rows, $Input.BatchSize, $Output.Affected, "ON DUPLICATE KEY UPDATE VALUE = VALUES(VALUE), UPDATED = CURRENT_TIMESTAMP")
```

SQLX renders and binds the batch; the literal suffix selects the conflict behavior.
The suffix cannot come from a request field or dynamically constructed expression.
The four-argument Insert and Delete forms remain unchanged. Use a typed row with
only the intended insert columns so omitted timestamp columns retain database
defaults. Fields absent from the conflict clause retain their existing values.

When preserving a single multirow statement, set BatchSize to the complete
qualifying row count after business filtering, and retain source row order.
Do not split it into per-row calls or read/diff updates: those can change conflict,
trigger and timestamp behavior. Preceding and following buffered writes share
the same transaction; an explicit batch does not flush or commit early.

Consider three tables:

| Table | Role | Relationship |
| --- | --- | --- |
| `ORDERS` | Writable parent | Full parent identity and scalar business fields |
| `ITEMS` | Writable children | Many items belong to an order through ORDER_ID |
| `ORDER_KINDS` | Auxiliary lookup | Supplies kind data; never a DML target |

```mermaid
erDiagram
    ORDER_KINDS ||--o{ ORDERS : "lookup only"
    ORDERS ||--o{ ITEMS : "mutable children"
```

The high-level PATCH generation input describes the graph and its field policies.
This is the same outer-view structure used for a reader. The selected operation
controls generation; writer annotations add behavior to its graph. Reader and
writer DQL are authored independently and can select different fields, relations
and filters.
Declare the input and output contract names alongside their destination package.
The generator derives their fields, key projections and Current-state declarations
from the graph:

```sql
#package('example.com/shop/orders/write')
#setting($_ = $input_type('OrdersInput'))
#setting($_ = $output_type('OrdersOutput'))
#setting($_ = $case_format('lc'))
#define($_ = $Data<[]*Order>(output/body))
#setting($_ = $route('/orders', 'PATCH'))
#setting($_ = $connector('main'))
SELECT orders.*, items.*, kind.*,
       type(orders, 'Order'),
       type(items, 'Item'),
       type(kind, 'Kind'),
       lifecycle_type(orders, 'OrderLifecycle'),
       lifecycle_type(items, 'ItemLifecycle'),
       invariant(orders.WINDOW_START, 'DeliveryWindow'),
       invariant(orders.WINDOW_END, 'DeliveryWindow')
FROM (
    SELECT o.* FROM ORDERS o
) orders
LEFT JOIN (
    SELECT i.* FROM ITEMS i
) items ON items.ORDER_ID = orders.ID
LEFT JOIN (
    SELECT k.* FROM (ORDER_KINDS) k
) kind ON kind.ID = orders.KIND_ID AND 1=1
```

The database metadata supplies the real column types and keys. Use a start/end
date pair for WINDOW_START/WINDOW_END. The generator derives the request graph,
Previous reads and typed Go write support for the selected PATCH operation.
`input_type` and `output_type` name the component contracts (`OrdersInput` and
`OrdersOutput`) in the declared package. The outer `type(orders, 'Order')` and
`type(items, 'Item')` and `type(kind, 'Kind')` annotations name the individual shapes inside that
graph; they do not replace the input or output contract declarations.
`$Data<[]*Order>(output/body)` explicitly selects the typed main output holder;
`Data` is the Go output field and `body` is the writer output binding. The generated
writer populates it with the changed rows. Global `case_format('lc')` applies
Structology lower-camel casing to output names. Use this setting for routine
casing; do not add per-column JSON tags or a holder `WithTag` just to lowercase.
StructQL key projection is generated plumbing; the application should not need
to write a template loop to load Current rows.

The outer query defines the view graph: `orders`, `items` and `kind` are named
views, each supplied by its own subquery. The inner aliases `o`, `i` and `k` are
local to those SQL queries. Outer annotations address a view's projected column,
for example `orders.WINDOW_START`.

`FROM (ORDER_KINDS)` inside the `kind` view marks its source as auxiliary/nonmutating.
`AND 1=1` marks that joined relation as a single holder while keeping its real
key equality. The `items` view remains many. The generator must not infer that every joined
table is writable. Foreign-key constraints still belong to the database.

Null collection entries are rejected for auxiliary and writable views alike.

## CLI generation and generated code

Start each writer DQL with an explicit destination package declaration. The reader
uses its own package, for example `example.com/shop/orders/read`; the writer uses
`example.com/shop/orders/write`. The project root is the filesystem argument, while
DQL owns the Go package and shape declarations.

The high-level generation command is available in the `v1` source tree:

```sh
datly transcribe patch \
  -dir "$PROJECT" \
  -schema -connector main -driver sqlite3 -dsn "$PROJECT/orders.db" \
  example.com/shop/orders/source
```

`-dir` selects the existing project/module root. The final argument selects the
source package containing the DQL. The first argument after `transcribe` selects the operation; `-schema` and the
connector options select the database metadata used for generation. The generator
emits pure Go into the package declared by DQL. Use separately authored reader DQL
and `get` for the reader; do not generate a combined reader/writer declaration.

This is a command-line workflow. Application authors should not need to construct
compiler objects, metadata registries, body contracts or Current queries in Go.


Use `datly transcribe <operation>` for this high-level workflow. Lower-level transcription accepts
already-authored contracts and is a separate API; application authors do not need
to recreate those contracts to generate a standard writer.

The CLI reports the operation, language and artifact count. Inspect emitted files
without a package sidecar, then add business behavior to
the create-once Go hook file, build/link the component and run it. Do not create
a combined reader/writer component or manually recreate generated matching and
Current-state support.

The generated writer contains more than a request struct:

| Artifact concern | What the generated code does |
| --- | --- |
| Input/output | Binds authored request sources and defines the public response |
| View/entity types | Carries the typed writable graph and linked lookup values |
| Markers/setters | Represents supplied fields and marker-aware application changes |
| Original capture | Retains detached identity, presence and topology before initialization |
| Previous matching | Indexes authoritative database rows by full identity tuples |
| Invariants | Backfills declared business groups from known Previous fields |
| Hook bindings | Supplies typed entity/parent state and invocation-scoped dependencies |
| DML/actions | Sequences, diffs, reconciles and queues the selected writable tables |
| Component/resources | Connects routes, handler factory, SQL and embedded resources |
| Ownership records | Protects authored files and detects regeneration conflicts |

Exact file/type names come from the plan and authored naming settings. Edit the
create-once hook file rather than modifying private generated capture, matching
or DML code. Build and link the emitted package before publishing a runtime
generation. The generation step itself does not execute the business mutation.

### Contract and code ownership

Preserve existing callable Go contracts during migration. A pointer field does
not require changing an original convenience setter from `SetLabel(string)` to
`SetLabel(*string)`. Keep that accessor in an authored file and let transcription
retain it instead of emitting a duplicate. Native generation permits convenience
signatures only with the application Go build context and successful preview and
final staged compilation; the standard project CLI supplies this context. Direct
calls without it remain strict. When a native writer generates several packages,
Datly builds the component, row and lookup packages together against the same
proposed files and removals. The final check uses the staged files before
publication. Keep a handwritten setter with its receiver and compile existing
external callers separately to verify their public signatures. Compare setters
and presence fields across the whole package, not just the row declaration file.

The authoring flow is **DQL SQL graph + schema metadata → selected native
operation → generated Go contracts and mutation program → authored lifecycle
behavior**. The outer projection and relations describe the body records;
parameter declarations describe where the request and dependencies come from.
Schema discovery supplies column types, nullability, keys and references. A
body struct hand-written independently of that graph is not the input to this
standard generation workflow. An explicitly linked reusable Go type keeps its
own type authority; DQL still declares how the component uses it.

Keep the graph, casts, field policies, lifecycle names and destinations in DQL.
Change those declarations or the schema and re-transcribe to change generated
contracts. Keep business rules in the named lifecycle's authored Go methods.
The generator owns presence capture, Current reads, matching, validation calls,
allocation, link reconciliation and buffered DML. Hooks consume their typed
state and scoped services rather than recreating those phases. Existing imported
lifecycles remain authored code; local placeholders are created only for an
explicit `lifecycle_type` declaration. See [hook contracts](hooks.md) and
[shape ownership](shaping-contract.md).

The generation operation selects the mutation policy. An explicitly authored
`$route('/records','PATCH','PUT')` can use `transcribe patch` when both transports
share the upsert policy. Both retain allocation and sparse presence; a parameter
bound to `http_request/method` supplies the actual transport method to lifecycle
code. This does not change `transcribe put`, which selects update-only policy.

## Walkthrough: transcribe, then add application logic

### 1. Save the graph

In an existing Datly project with Go module `example.com/shop` and its runtime
dependencies configured, save the DQL above as
`orders/source/Orders.dql`. `#package('example.com/shop/orders/write')` selects the generated
package. The outer `type` annotations name the mutable shapes `Order` and `Item`.
The separate `lifecycle_type` declarations explicitly name `OrderLifecycle` and
`ItemLifecycle` in that destination package. Removing those declarations produces
an ordinary hookless writer: no lifecycle bindings or placeholders are inferred.

The example assumes the three database tables above and date/time columns for
WINDOW_START and WINDOW_END. Run the shown `datly transcribe patch` command from a
build containing the high-level generator. Generation inspects the schema and
produces source; it does not execute the application's mutations.

### 2. Inspect what transcription produced

The default layout under `orders/write/` uses plain filenames. An optional
prefix applies to defaults; explicit DQL filename overrides take precedence:

| File | Purpose |
| --- | --- |
| `views.go` | Typed views, relation holders and internal Has markers. |
| `input.go`, `output.go` | The generated request and response contracts. |
| `lifecycle.go` | Create-once methods for the explicitly named local lifecycle structs: edit this file. |
| `entities.go` | Setters, presence synchronization and invariant helpers. |
| `indexes.go` | Detached typed read collections, canonical key/link maps and on-demand business constructors. |
| Generated support files, when needed | Concrete component support methods and hook adapters. Capture, Previous matching, validation and action execution use the shared writer runtime; empty phase files are not emitted. |
| `router.go`, `resources.go`, SQL assets | Component registration and embedded SQL resources; linked-type support is emitted only when required. |

Optional `$file_prefix('orders_')` prefixes defaults; explicit DQL file overrides
remain exact. See [filename settings](dql.md#generated-filenames-and-destinations).

The generator derives the needed current-state reads and key projections.
Auxiliary `kind` remains available as data, but receives no mutation lifecycle
scaffold or INSERT/UPDATE actions.

### 3. Open the lifecycle placeholders

`lifecycle.go` contains the following root methods, plus the child lifecycle.
Each generated body initially contains only `return nil`:

```go
type OrderLifecycle struct{}

func (hooks *OrderLifecycle) Init(ctx context.Context, entity *Order,
    state xhandler.LifecycleContext[Order, xhandler.NoParent, OrdersOutput]) error {
    return nil
}

func (hooks *OrderLifecycle) Validate(ctx context.Context, entity *Order,
    state xhandler.LifecycleContext[Order, xhandler.NoParent, OrdersOutput]) error {
    return nil
}

func (hooks *OrderLifecycle) AfterSequence(ctx context.Context, entity *Order,
    state xhandler.LifecycleContext[Order, xhandler.NoParent, OrdersOutput]) error {
    return nil
}

func (hooks *OrderLifecycle) AfterQueue(ctx context.Context, entity *Order,
    state xhandler.LifecycleContext[Order, xhandler.NoParent, OrdersOutput]) error {
    return nil
}

func (hooks *OrderLifecycle) Finalize(ctx context.Context, input *OrdersInput,
    output *OrdersOutput, outcome xhandler.Outcome) error {
    return nil
}
```

Here `xhandler` imports `github.com/viant/xdatly/handler`. Child methods use
`LifecycleContext[Item, Order, OrdersOutput]`, so they have a typed parent and
the invocation-owned response. Keep methods you do not need as no-ops.

### Child lifecycle with a typed parent

For the declared `Order → Items` relation, `lifecycle_type(items, 'ItemLifecycle')`
selects a lifecycle whose state is `LifecycleContext[Item, Order, OrdersOutput]`. Replace its generated
`Validate` body with application logic such as the following (imports: `context`,
`fmt`, `time`, and `xhandler "github.com/viant/xdatly/handler"`):

```go
func (hooks *ItemLifecycle) Validate(
    ctx context.Context,
    item *Item,
    state xhandler.LifecycleContext[Item, Order, OrdersOutput],
) error {
    order := state.Parent
    if order == nil {
        return fmt.Errorf("item requires an order")
    }
    if order.WindowEnd != nil && order.WindowEnd.Before(time.Now()) {
        return fmt.Errorf("cannot modify items after the delivery window closes")
    }
    return nil
}
```

This example uses the parent Order's declared `WindowEnd` field. `Parent` is the
current typed parent; `Previous` is the matched previous **item**, not the previous
order. The same parent-bearing state is available in `Init`, `AfterSequence`, and
`AfterQueue`. A recursive relation also exposes its immediate `SelfParent`.
Keep validation read-only; use marker-aware setters in initialization when values
need to change. Use `AfterSequence` for logic that requires allocated identifiers.

### 4. Replace a placeholder with a business rule

Add `fmt` to the file's imports and replace the existing `Validate` body with:

```go
func (hooks *OrderLifecycle) Validate(ctx context.Context, entity *Order,
    state xhandler.LifecycleContext[Order, xhandler.NoParent, OrdersOutput]) error {
    if entity.WindowStart != nil && entity.WindowEnd != nil &&
        entity.WindowStart.After(*entity.WindowEnd) {
        return fmt.Errorf("start must not exceed end")
    }
    return nil
}
```

The outer DeliveryWindow annotations let generated preparation backfill a missing
sibling from known Previous data before this method runs. The business rule sees
the effective interval. Returning an error stops later mutation phases; this
method must not modify the row or its markers.

Put value preparation in `Init`, using generated setters such as
`entity.SetWindowStart(value)` to record application changes. Use `AfterSequence`
when logic needs allocated IDs. `AfterQueue` means work was buffered, not committed;
commit-dependent messages belong in the outcome-aware `Finalize` method described
below. Avoid implementing those framework phases yourself.

### 5. Test, regenerate and build

```sh
gofmt -w orders/write/lifecycle.go
go test ./orders/write
go build ./...
```

Test an increasing interval, an equal start/end, and an invalid reversed interval.
Add invocation tests for sparse backfill and rejected writes, not just direct
method calls. Then rerun the same generation command and confirm that your
lifecycle edits remain unchanged. Adding injected fields or changing contracts
also requires regeneration and rebuilding so the compiled bindings stay current.

The generated-package fixtures cover date validation and preservation of edited
lifecycle files on identical regeneration; run these checks for your component.
DQL-owned field tags and types can change through regeneration when the existing
field still matches its recorded generated version. Conflicting manual field edits
stop generation before publication; resolve that ownership conflict explicitly.

For an existing lifecycle type, declare its package with `#import` and attach
it to the outer view using `lifecycle_type`. Its authored methods are preserved
and validated; generation does not overwrite them. See [Customize the writing hooks](#customize-the-writing-hooks).

## Understand the complete lifecycle

### Invocation and input hooks

1. Resolve the registered component and bind its declared inputs, codecs and
   dependencies. Current-state reader dependencies may run their own OnFetch and
   OnRelation hooks as part of those reads.
2. The generated mutation definition captures original input presence, identity
   and topology, detached Previous evidence, and public read indexes before
   initialization.
3. Run input `Init(context.Context) error` when implemented.
4. For an MCP invocation with the corresponding context, run
   `InitMCP(context.Context, mcp.Context) error` when implemented.
5. Execute the selected writer product with its invocation binder and Data owner.

Input Init and InitMCP are ordered hooks, not interchangeable alternative names.
A failure stops subsequent execution. The generated Program is invocation-local;
its immutable Definition can be shared by the runtime.

### Generated mutation policy


This is the optional generated mutation policy. Custom Go handlers can
compose the same capabilities with explicitly authored orchestration; the HTTP
verb alone does not install this policy.

```mermaid
sequenceDiagram
    participant Request as HTTP / MCP
    participant Writer as Generated writer
    participant Lifecycle as OrderLifecycle
    participant Data as Invocation data owner
    Request->>Writer: Bind input and dependency reads
    Writer->>Writer: Capture original identity, presence and topology
    Note over Writer: Input Init / InitMCP, scoped DI, SyncPresence
    Writer->>Writer: Match resolved identity to Previous and freeze decision
    Writer->>Writer: Backfill invariant groups from Previous
    Writer->>Lifecycle: Init(ctx, order, state)
    Writer->>Writer: Framework validation
    Writer->>Lifecycle: Validate(ctx, order, state)
    Writer->>Data: Sequence stable IDs
    Data-->>Writer: Assigned identities
    Writer->>Lifecycle: AfterSequence(ctx, order, state)
    Writer->>Writer: Diff, reconcile links, validate produced values
    Writer->>Data: Queue DML in dependency order
    Writer->>Lifecycle: AfterQueue(ctx, order, state)
    Data->>Data: Flush and complete owned transactions
    Data-->>Writer: Outcome
    Writer->>Lifecycle: Finalize(ctx, input, output, outcome)
    Writer-->>Request: Output or completion error
    Note over Writer,Lifecycle: A failed phase stops later write phases. Failure finalization still applies
```

The generated policy runs these phases in order after input initialization:

| Phase | Generated responsibility and application seam |
| --- | --- |
| Prepare | Resolve the invocation-scoped hook, validation and mutation capabilities. |
| SyncPresence | Synchronize working markers, match resolved identities against captured Previous data, and freeze the mutation frames. Original client presence remains detached. |
| Invariants | Backfill declared groups from known Previous fields without marking those values client-supplied. |
| Init | Run the declared entity lifecycle's initialization. |
| Validate | Check captured concurrency tokens and initial framework constraints, then run business validation. The optional root `ValidateInput` contract has its own aggregate-violation policy described below. |
| Sequence | Start or join the required transaction and allocate pending identities through the selected native strategy. |
| AfterSequence | Run declared callbacks that need allocated identifiers. |
| Diff and Reconcile | Derive changes, repair declared parent links and perform final framework validation of produced values before queuing. |
| Queue | Verify the graph and validated payload, then append DML in dependency order. |
| AfterQueue | Run the declared callbacks and verify queued values; queued work is still pending completion. |
| Complete and Finalize | The invocation owner drains or aborts work, resolves transaction evidence, then calls outcome-aware finalization. |

Transaction admission depends on the selected handler path. The generated
mutation adapter starts the required transaction after initial validation and
before allocation. The runtime writer handler can additionally request a
pre-binding transaction when its graph contains a writable record. A child can
also join an already-started parent unit. Do not assume that every generated
policy begins a transaction before binding. No-op and auxiliary-only work retain
their own eligibility; do not infer transaction or DML activity from the HTTP verb.

Sparse existing rows use supplied working fields for mutation and validation;
new rows receive complete validation. A supplied zero, false or null remains
supplied. Initialization and allocation do not rewrite the immutable Original
snapshot or turn an insert into an update. Auxiliary rows can supply read data
and carry writable descendants, but their own physical table receives no
sequence allocation or DML. Row mutation callbacks must target eligible
writable entities; a leaf auxiliary component's input hooks are a separate seam.
See [structural validation and queue observation](session-lifecycle.md) for
null slots, identity-only no-ops and per-item eligibility, and
[mutation recovery](mutation-recovery.md) for admitted replay after completion.

Any failing phase stops later write phases. The invocation owner resolves failure
and transaction completion before outcome-aware finalization. A failed early
capture can reach `Definition.FinalizeFailure` without a prepared Program.
A caller-owned transaction remains pending from this invocation's perspective.

The order is implemented by the [mutation adapter](../runtime/handler/mutation/adapter.go)
and [generated policy phases](../transcribe/handler/golang/mutation_program.go).


### Direct generated Go row writing hooks

The direct generated row-writing path can call
`InitWrite(context.Context) error` and `ValidateWrite(context.Context) error` on
typed entities after the generated identity/link preparation and before DML.
These are not aliases for `EntityHooks[T,P,O].Init/Validate`: they belong to a
different generated orchestration seam. Custom handlers must invoke the policy
and capabilities they intend to use.

```mermaid
flowchart LR
    A[Generated direct row orchestration] --> B[Prepare IDs and relation keys]
    B --> C[InitWrite when implemented]
    C --> D[ValidateWrite when implemented]
    D --> E[Buffered DML]
    E --> F[Invocation completion and selected output hooks]
```

The SDK also declares `WriteHook.BeforeWrite`; the current generated mutation
Program does not dispatch it. Use the supported EntityHooks Init/Validate and
sequence/queue observations shown above, or explicitly author custom orchestration.

## Separate the four kinds of state

| State | Source | Meaning |
| --- | --- | --- |
| Original presence/identity | Detached capture before input Init | What the client actually supplied, independently of later identity resolution |
| Working values/markers | Bound and subsequently prepared entity | What validation, sequencing and DML currently process |
| Previous row | Authored database Current read | Existing database values for comparison/backfill |
| Previous field evidence | Completed typed read projection | Which Previous fields are known, rather than omitted from that read |

An ID allocated by sequencing is not evidence that a database row already exists.
A Previous row is not the original request snapshot. Unknown Previous
fields are not known zero values. These distinctions remain important in nested
and self-referencing graphs.

### Decide INSERT or UPDATE from Previous data

The presence of an ID does not decide the operation. A caller may supply a new
ID, and initialization may resolve an omitted ID to a row that already exists.
The decision must come from matching the resolved, complete identity against the
authoritative Previous snapshot:

| Match result | Mutation decision |
| --- | --- |
| Matching Previous row exists | UPDATE, when permitted by the selected operation. |
| No matching row exists | INSERT only when the selected operation and read scope permit it. |
| Identity is incomplete, ambiguous or outside the allowed scope | Report the applicable error; do not guess an UPDATE. |

Keep original request presence separate from resolved identity. Input
initialization can resolve an existing child from authorized parent-scoped reads
before frame preparation fixes its mutation decision. Once matching has decided
the operation, sequencing supplies IDs for new rows without reclassifying them
as existing rows.

Nonzero scalars and non-nil pointers (including pointers to zero) are resolved
candidates regardless of their original marker. An absent scalar zero needs
explicit presence, such as a generated setter. Frame preparation freezes known
key parts, including partial composite tuples, and the match/missing-row decision.
Entity Init cannot retarget that decision. Captured producer rules govern pending
allocator/parent parts. See [identity and read indexes](go-patch-indexes.md).

Business initialization also needs typed indexes over previous and auxiliary
collections: key-to-entity lookups and key-to-collection groupings. Those let
lifecycle logic resolve related records and validate business rules efficiently.
The matched row passed as `state.Previous` is useful, but does not replace access
to those collections.

Generated inputs prepare invocation-cached typed read indexes before `Input.Init`.
The default preparation builds primary/composite key maps and groups required by
canonical relationship links. Additional business-field indexes are available
through typed collection methods and are built only when called:

```go
reads, err := input.ReadIndexes(ctx)
if err != nil {
    return err
}
existing := reads.CurrentItemsById.Has(itemID)
children := reads.CurrentItemsGroupedByOrderId[orderID]
byName := reads.CurrentItems.GroupByName()
```

Names follow the generated read slots and Go field names. `IndexByName()` returns
an error for duplicate keys; `GroupByName()` retains all matching rows. A generated
`indexes.go` holds this support, with optional prefix and
`#setting($_ = $support_dest('indexes', 'lookup.go'))` override.

Read-index helpers are separate from the authoritative Previous snapshot:
changing an application lookup map cannot authorize an UPDATE. Loaded-field
checks prevent missing columns from being interpreted as known zero values.
Imported input types use the generated free builder and adapter rather than
adding methods or storage to a foreign type.

### Matching parents, children and deeper descendants

Generated matching follows every mutable role in the graph, including
`Order → Items → child relations of Item`. Original capture records a parent
before descending into its children and retains each entity's original identity,
presence and graph association.

Each role has its own Previous-row index keyed by the complete declared identity.
A composite identity compares every key part. Working entities are associated
with their original capture and matched Previous row; the generator does not
pair rows by slice position or use one unqualified ID map for the entire graph.

The lifecycle receives the resulting typed context:
`LifecycleContext[Item, Order, OrdersOutput]` provides the current parent, the
matched Previous item and `Output *OrdersOutput`. A deeper child receives its
own declared parent type. Recursive self-relations also expose `SelfParent`.
If the schema defines identity as a parent key plus a local child key, both parts
must participate in that composite identity.

This separation keeps ID allocation safe: a new child acquiring an ID during
sequencing remains originally new. Missing key parts or conflicting associations
are errors, rather than reasons to guess a match. Auxiliary views remain available
for lookup logic but do not enter mutable-entity traversal.

## Use Has markers for sparse requests

These order-entity fragments have different meanings:

```json
{"id": 1}
```

```json
{"id": 1, "note": null, "items": [{"id": 11, "quantity": 0}]}
```

The first does not request a Note or child update. The second explicitly supplies
a null Note and a zero Quantity for item 11. Go values alone cannot preserve
that distinction, so the generated shape carries
Has/set-marker information alongside the working fields.

- Omitted means the client did not request replacement of that field.
- Explicit null remains supplied and must be validated as null.
- Zero and false remain supplied, valid values where business/database rules permit.
- Has is internal metadata, excluded from SQL and public JSON/MCP schemas.
- Original presence is captured separately from mutable working Has markers.

Use `state.Original.Has("Note")` to ask about client intent. Use the working
marker or a generated setter to manage a deliberate application change. Field
names in these contracts are canonical Go field names, not guessed SQL aliases.
`Original.Has` does not use a string-keyed presence map: its generated switch
reads boolean fields from a private captured marker. The working entity retains
its generated typed marker, such as `entity.Has.Note`. The shared hook interface
exposes the immutable snapshot without letting hooks change the captured bits.

## Understand SyncPresence

Input initialization can modify a working value after original capture.
`SyncPresence` compares the working graph against that original baseline and
marks permitted non-identity changes without rewriting original intent.

For example, input Init fills an omitted Note with a default. Synchronization
can mark the working Note for persistence while Original.Has("Note") remains
false. An explicitly supplied zero stays supplied even if the value is unchanged.

Generated owned entities may expose `entity.SyncPresence(snapshot)` as a typed
delegate to `handler.EntitySnapshot[T].SyncPresence(entity)`. The mutation Program
runs this phase. It is not a SQL update, database reload or commit operation.

Synchronization verifies captured associations and fails on ambiguous or changed
topology. It does not silently rematch by an incomplete identity prefix. Marker
changes are not partially applied when synchronization fails. Hooks running after
this phase should use the generated marker-aware setters for business changes;
do not expect a later hidden SyncPresence pass to repair arbitrary direct writes.

### Audit fields and update eligibility

Declare server-maintained audit columns with the existing writer-role tag:

```go
UpdatedAt *time.Time `sqlx:"UPDATED_AT" writer:"audit"`
UpdatedBy *int       `sqlx:"UPDATED_BY" writer:"audit"`
```

In DQL, the ordinary `tag` declaration can carry the same role, for example
`tag(r.updated_at, 'writer:"audit"')`. This role is independent of JSON visibility,
authorization and `diff:"-"`; it does not make a column read-only or assign its
value. Business initialization continues to supply audit values and markers.

For an ordinary matched UPDATE, audit markers alone do not justify a write.
When no business write markers remain, the writer restores marked audit values
from loaded Previous and clears their write markers, preserving the no-op
response as well as storage. A real business change retains its audit writes.
Inserts retain their complete validation and persistence behavior. Children
continue to be processed independently when their parent has no update.

Identity markers and invariant-only validation coverage do not justify an
UPDATE. Invariant coverage is recomputed after initialization; backfilled group
members remain validation-only. Audit fields cannot be identity, deletion or
concurrency controls, transient fields, or members of business invariants.

Native mutation generation emits the existing typed
`SynchronizePresentMarker(previous)` comparison for owned marked shapes. For
ordinary matched updates, the universal writer invokes that method before
invariant activation and after initialization. Only currently supplied persisted
scalar fields represented in the Current projection are compared. Unknown
Previous fields retain their markers; a missing projected field is never treated
as a loaded zero or null. Current readers must actually load their declared
projection. Regenerate externally owned shapes in their owning package; without
the method, existing lifecycle-owned synchronization remains necessary.

Original request presence, identity markers, deletion/concurrency controls and
relation markers are preserved. Each child is compared against its own Previous.
The writer isolates marker holders, including when incoming rows share a Has
pointer, and uses the generated comparator rather than a second runtime equality
implementation. This database comparison is separate from original-request
`SyncPresence` described above. SQLX transient fields remain available to hooks
but do not qualify a physical UPDATE.

This does not change explicit
`writer_action_policy(row, 'update')` commands, which have no Previous and retain
their ordered command semantics. Their caller owns change detection.

### Prepare association writes without replacing the request graph

When an API accepts a desired membership list, initialization may need to derive
insertions and removals from the existing memberships. Keep the public request
relation auxiliary and prepare physical actions in a separate hidden relation.
Do not replace already captured parents or reorder captured physical children.

The two relations can explicitly share one SQL-generated leaf type when their
fields, types, SQLX mappings, tags, destination and presence contract are identical.
They must be siblings under an auxiliary parent: one auxiliary request role and
one physical `insert-delete` role. Datly emits one row and `Has` type while keeping
each relation's SQL, links and write policy separate. Use the physical declaration
first when it also supplies the row type for an independent Current read.

For example, a team-membership writer can declare:

```sql
SELECT team.*, type(team,'Team'),
       prepared.*, type(prepared,'Membership','PreparedMemberships'),
       tag(prepared,'json:"-" internal:"true" mcp:"-"'),
       internal_transient(prepared.remove), cast(prepared.remove AS bool),
       delete_marker(prepared.remove), writer_action_policy(prepared,'insert-delete'),
       requested.*, type(requested,'Membership','Memberships'),
       internal_transient(requested.remove), cast(requested.remove AS bool),
       tag(requested.remove,'writer:"delete"')
FROM (SELECT id FROM (teams)) team
LEFT JOIN (SELECT *, false AS remove FROM memberships) prepared
  ON team.id=prepared.team_id
LEFT JOIN (SELECT *, false AS remove FROM (memberships)) requested
  ON team.id=requested.team_id
```

Declare the body, output and authorized Current read as usual. The physical
relation still requires genuine Current rows and complete schema keys. The
auxiliary projection retains the shared Go field's `writer:"delete"` tag, but
does not declare a `delete_marker` operation of its own.

In `Input.Init`, authorize and validate the request, then populate the initially
empty `PreparedMemberships` relation with admitted insertions and explicit removal
rows. Keep the original `Team` pointer and `Memberships` slice intact. Accepted
insertions may share request-row pointers so generated IDs remain visible in the
response; removal rows should be separate copies of Current rows. Return the
public request graph, not the prepared actions.

The writer captures newly introduced physical rows when they are first framed.
After that point, identity, deletion decisions, holder positions and parent
ownership remain guarded through shared transaction completion. This pattern
does not permit later graph replacement or disable validation, rollback or
post-queue guards. Hidden prepared relations are excluded from public JSON and
MCP contracts.

### Shared body rows in independent Current reads

A native writer with an auxiliary root may explicitly reuse its generated body
row types for independent Current reads, including rows beneath that root. The
body owns the Go type and relations; each Current read keeps its own flat query
and does not infer the body's child reads. Reuse requires matching physical table,
connector, scalar coverage, types, tags and destination. Keep real nullable-to-value
compatibility casts explicit. Current reads cannot add fields or relations to the
shared body type, and auxiliary parents receive no DML.

## Add and remove primitive association members

On a PATCH writer, opt a relation into MCP primitive additions and removals by tagging its collection holder. For example, an order can expose creative IDs through its existing creative assignments.

```sql
tag(creative,'association:"collection=creativeIds,member=CreativeId"')
```

`creative` is the SQL alias of the relation. Its source supplies the association table, and its existing join supplies the parent key mapping. `CreativeId` is the Go field on the child row that identifies the related creative. The association row can have a separate primary key. An ordinary writable relation must provide a parent-scoped Current read, the row identity, and its explicit delete marker.

For a caller with access to the tagged relation and member, the MCP tool accepts both lists in a single request. Within the order object, a request can supply:

```json
{"id":17,"creativeIdsToAdd":[42],"creativeIdsToDelete":[31]}
```

Omitted siblings are preserved. Adding an existing member or removing an absent member produces no association write. An ID appearing in both lists makes the request ambiguous and is rejected. The generated companions apply only to MCP inputs. The ordinary REST collection and its existing omission policy retain their declared behavior.
A writer that prepares its own link rows can opt into database-generated link IDs for signed MCP additions on MySQL with transient sequencing. Declare the exact physical role on the auxiliary input and grant its table in the component.

```sql
#setting($_ = $protected_flush_tables('ci_order_creative'))
tag(creative,'association:"collection=creativeIds,member=CreativeId,insertIdentityRole=PreparedCreatives"')
```

The named sibling must be a writable insert/delete leaf with the same row type, table, and complete parent-key mapping. Every physical writer role in this graph must be mapped. Each link needs a single autoincrement key of built-in type `int`, `int8`, `int16`, `int32`, or `int64`. The insertion applies to the exact added row after admission and runs once inside the caller’s transaction. The declared table grant is reserved for this operation. Other transports and sequence strategies continue using their original allocation path.

An eligible leaf can observe its physical link with `AfterQueueRow(context.Context, *Row) error` on a fieldless receiver. It receives a detached copy containing the row’s key and scalar values, timestamps and presence flags. Treat this as a synchronous row-local audit callback. Use the context for cancellation or a row-local recorder. Do not recover or inspect the surrounding graph through captured state, enqueue other writes, or publish commit-dependent messages. A later failure still rolls back the transaction. On a successful queue, `AfterQueueInput` can inspect all generated IDs together. On failure, report the transaction error; an unattempted insert has no generated identity.

Every hook in the mapped graph must support that timing. The compiler rejects whole-graph `AfterQueue`, `AfterSequence`, `WriteEligible`, reconciliation and phase/queue observers. The runtime also rejects an externally supplied phase observer or a substituted framework validator for the optimized invocation. A shallow Go validation predicate can read its complete row, including the surrogate key. Eligible link leaves therefore use native SQL checks on ordinary scalar columns, without application Go predicates, uniqueness or composite-reference rules, or an identity-dependent foreign key or zero-to-null mapping. The writer still runs both validation passes.


For an auxiliary input relation, the existing lifecycle owns admission and effects. It can read the normalized intent with `handler.LookupAssociationDelta` and apply rules such as a maximum number of active memberships to the admitted final set. Physical inserts and deletes share the writer transaction, so a failed write rolls back the other changes.

## Explicit insert/delete leaf policy

A PATCH physical leaf can opt into insert/delete semantics when an update would
change the original application behavior. Add the policy to that leaf's outer
projection, alongside its genuine Current read, inferred keys and logical delete
marker:

```sql
SELECT records.*, type(records, 'Record'),
       writer_action_policy(records, 'insert-delete'),
       CAST(records.should_delete AS bool),
       delete_marker(records.should_delete)
FROM (SELECT r.*, '' AS should_delete FROM RECORDS r) records
```

A true delete marker requests an authorized DELETE. Every other admitted row
requests INSERT, including a row with a matching Previous identity. It does not
borrow omitted business fields from Previous for an insert. Database constraints
still apply. One DELETE and one INSERT with the same complete key in the same
role may express replacement; repeated actions of the same kind and collisions
between roles fail. Do not use this policy to deduplicate repeated input.

The policy is explicit per role and is not inherited. It requires PATCH, a
physical leaf, a genuine Current read, keys and a delete marker. A physical leaf
below an auxiliary parent is supported. Readers, POST/PUT, auxiliary targets,
roles with descendants, identity overrides, concurrency tokens, mutation
predicates, scoped sequences and recovery hooks are unsupported combinations.
Other roles retain their ordinary policy and native allocation mechanism.

The native writer retains the captured role, row association, identity and
removal decision through queueing and transaction completion. A captured program
belongs to its exact handler, input and binder and may be attempted only once;
retries require a fresh native capture. Caught failures from opted executions
remain failures of their shared transaction. Caller-owned transactions retain
caller-pending completion and remain the caller's responsibility.

Managed `TransactionSQL.QueryContext` and `QueryRowContext` are unsupported in an
invocation enrolled in these captured execution guards, including earlier use
in that invocation. Native typed transaction-aware Current reads remain
supported. This restriction does not change ordinary writer invocations.

## Explicit SQLX UPDATE command leaf

A SQL-derived PATCH physical leaf may opt into `writer_action_policy(row,
'update')` when the application needs an ordered SQLX UPDATE command rather than
Previous-based matching:

```sql
SELECT r.*, type(r, 'Record'), writer_action_policy(r, 'update')
FROM RECORDS r
```

This mode always queues typed `DML.Update` using the discovered SQLX primary keys
and sparse Has markers. It does not infer or read Current, fabricate Previous,
insert on a miss, delete, allocate an identity, or require positive keys or
Has.Id. A missing database row is an ordinary zero-effect UPDATE. Repeated and
equal-value updates preserve their order and physically execute where SQLX would.
Even an identity-only row enters the journal; SQLX owns empty SET behavior.

This is an explicit command contract: no hydrated framework schema validation
or existence check runs before queueing. Authored lifecycle/business hooks still
run with no Previous, and database constraints are checked when the shared
journal drains. Errors retain the existing shared transaction rollback and
completion behavior. Ordinary PATCH, PUT, assigned-update and insert-delete
policies retain their existing validation and matching semantics.

The caller owns capture semantics. To preserve a scalar write point while
retaining live pointer fields and Has, pass a shallow struct copy there. The
writer passes that typed payload to the existing DML journal; it does not add a
new capture mode or freeze those aliases.

The policy requires a physical leaf with keys. Auxiliary targets, descendants,
Previous-dependent concurrency/deletion/predicate/identity controls,
reconciliation, scoped recovery and source-row/source-slice queue contracts are
unsupported. Canonical native generation uses the universal writer. Direct typed
Go lowering also emits UPDATE only; legacy component-specific MutationProgram,
MutationActionSupport/MutationValidationSupport and Velty reject this policy
explicitly because their snapshot/Previous contracts differ.

## Backfill invariant groups

The outer `invariant` annotations place WINDOW_START and WINDOW_END in the
DeliveryWindow group; generated Go fields carry `invariant:"DeliveryWindow"`.
A PATCH may supply only WindowStart, but validation needs a complete interval.
Invariant backfill restores missing group values from the authoritative Previous
row where the policy allows it, before EntityHooks.Init and Validate.

Backfilling WindowEnd does not mean the client supplied WindowEnd. New inserts
cannot borrow a nonexistent Previous row. Missing read evidence must not be
interpreted as a loaded default. Invariant preparation and database constraints
are complementary: SQL NOT NULL rejects null, not every zero or false value.

### Start/end date example

For date/time fields, the invariant is chronological. Suppose the database has:

```json
{"id": 1, "windowStart": "2026-09-14T09:00:00Z", "windowEnd": "2026-09-16T17:00:00Z"}
```

A sparse entity update supplies only the new start:

```json
{"id": 1, "windowStart": "2026-09-15T09:00:00Z"}
```

Invariant backfill supplies the known Previous WindowEnd for validation. The
working interval is valid, and Original.Has("WindowEnd") remains false. Moving
the start to `2026-09-17T09:00:00Z` instead must fail validation and leave the
stored interval unchanged. With pointer-valued `time.Time` fields, compare using
`row.WindowStart.After(*row.WindowEnd)`, not numeric ordering operators.
The generated PATCH acceptance gate must verify the actual generated date shape and setters.

## Customize the writing hooks

The attached Go struct holds application business rules for one view's rows.
Datly invokes its methods during generated write processing; Datly continues to
own snapshot matching, sequencing, diffing, queued SQL and transaction handling.
The struct name is application-defined, not a required framework suffix.

| Method | Purpose |
| --- | --- |
| `Init` | Apply application defaults or normalize business values using marker-aware setters. |
| `Validate` | Check the effective row, including invariant backfill, without changing it. |
| `AfterSequence` | Run after IDs have been assigned and before diffing; preserve validated business values. |
| `AfterQueue` | Observe successfully queued work; this does not mean the transaction committed. |

`Init` and `Validate` form the current required contract. The other methods are
optional capabilities on the same invocation-scoped object. Commit-dependent
side effects belong in outcome-aware finalization.

The root lifecycle may declare a separate optional preparation boundary:

```go
func (hooks *RecordLifecycle) AfterValidateInput(ctx context.Context, input *Input, output *Output) error {
    // Use a declared native reader and prune existing working child rows.
    return nil
}
```

This exact canonical Input/Output signature is root-only and runs on the same
invocation-local lifecycle after all initial schema and business validation
succeeds, before action planning or allocation. It also runs for successful empty
inputs. Initial violations, operational errors, cancellation and panics suppress
it. Aggregate `ValidateInput` and row `Validate` remain mutually exclusive.

This boundary permits only ordered pruning of existing child occurrences. Roots,
retained identity, values, markers, parent ownership, authorized Current,
Previous, Original and input scope remain fixed. Initialized source counts and
other payload facts stay unchanged. An existing Output body alias may expose the
same pruning; replacing the output body or changing independent body values is
rejected. Independent response metadata remains available. Native compilation
currently supplies direct relation holders; richer embedded holder metadata and
ambiguous duplicate associations fail closed for this boundary.

The callback uses the existing managed read-only guard: declared native readers
remain available, while mutation children, allocation, DML and completion are
forbidden. Discarded capability errors remain failures. The writer verifies graph
and evidence even when the callback fails or panics. Illegal changes retire the
captured attempt and cannot request automatic recovery. Successful native recovery
continues with a fresh capture and lifecycle, once per preparation attempt.

Surviving native frames keep Original suppliedness, Previous, presence overlays
and lifecycle state. The writer refreshes positions, prunes removed frames,
reconciles links and reruns native initial checks without replaying Init or
application business checks. Existing final validation remains active.

The root lifecycle may also declare an optional whole-input queue boundary:

```go
func (hooks *OrderLifecycle) AfterQueueInput(ctx context.Context, input *Input, output *Output) error {
    // Synchronously invoke declared buffered components or prepare a
    // source-required pre-completion effect. Do not change queued body state.
    return nil
}
```

`AfterQueueInput` receives the canonical generated Input and Output on the same
invocation-local lifecycle object. Descendant declarations, variadic methods,
foreign lookalike types and incompatible results are rejected during native hook
compilation and runtime metadata compilation. A pure auxiliary component without
a mutation graph does not expose this boundary. Authored optional methods survive
normal create-once lifecycle regeneration; the generator does not add this method
to hooks that have not declared it.

The universal writer invokes it once per execution attempt after every native
queue action, per-row `AfterQueue` and queued-state guard has succeeded. It also
runs for successful empty and no-action graphs. Earlier validation, allocation,
queue, callback, cancellation or panic failures suppress it. It precedes output
publication, admission closure, preparation, drain, commit and outcome finalization.
An error or panic from this callback fails the owning invocation; ignoring its
error cannot authorize a retained journal to complete successfully.

The callback may update independent response metadata and synchronously invoke
existing scoped components under the caller's buffered policy. It must preserve
queued values, identity, presence, parent associations, action membership and
Current/Previous/Original evidence, including through Output aliases. Native
guards verify these facts again after it returns and through owner completion.
Child preparation is not commit, and this callback does not introduce a separate
transaction or promise rollback of an external effect. Outcome `Finalize` remains
the place for commit-dependent publication.

After this callback has been entered, native transaction retry, scoped-sequence
replay and mutation recovery are disabled for that attempt. Re-executing its
captured Program is rejected. This prevents automatic duplication of a
pre-completion external effect; a new explicit request is a separate attempt.
Components without this method retain their existing lifecycle and replay policy.

An authored root hook can have this shape, with application Order/Input types:

```go
type OrderLifecycle struct {
    Input *Input `bind:"kind=input,required"`
    Bus handler.MessageBus `bind:"kind=mbus,required"`
}

func (h *OrderLifecycle) Init(ctx context.Context, row *Order,
    state handler.LifecycleContext[Order, handler.NoParent, Output]) error {
    // Apply defaults with generated marker-aware setters.
    return nil
}

func (h *OrderLifecycle) Validate(ctx context.Context, row *Order,
    state handler.LifecycleContext[Order, handler.NoParent, Output]) error {
    if row.WindowStart != nil && row.WindowEnd != nil &&
        row.WindowStart.After(*row.WindowEnd) {
        return fmt.Errorf("start must not exceed end")
    }
    return nil
}
```

Each writable role that needs application hooks must explicitly declare its struct:

```sql
#import('hooks', 'example.com/shop/hooks')
SELECT orders.*, lifecycle_type(orders, 'hooks.OrderLifecycle')
FROM (SELECT o.* FROM ORDERS o) orders
```

`#import('hooks', 'example.com/shop/hooks')` is an explicit Go package import;
`hooks.OrderLifecycle` identifies an existing type in that package. Generation
validates its required Init/Validate signatures and any optional phase/finalizer
methods. Invalid declarations fail; there is no fallback lifecycle.

To request a new empty struct in the generated package, write
`lifecycle_type(orders, 'OrderLifecycle')` under that package's `#package`.
A declared import alias pointing to the same destination package also works.
High-level pure Go transcription creates its empty methods once in `lifecycle.go`;
each body initially contains only `return nil`. Existing files and authored types
are preserved. A missing type in a foreign package must be authored there: the
lifecycle filename setting cannot redirect generation into a foreign package.
An external default package remains authoritative for unqualified type names.

No declaration means no application lifecycle binding or scaffold. Ordinary writes
still execute framework validation and DML. Auxiliary leaf children cannot declare
mutation lifecycles. Declare child hooks independently with their actual typed parent;
when one entity participates under different parent types, explicitly choose
separate lifecycle structs for those contracts. Root state uses `NoParent`;
`SelfParent` identifies a recursive parent independently of the enclosing `Parent`.

Scaffolds remain outside the generated manifest. Regeneration validates the
current methods and preserves application edits; incompatible methods fail before
writes. `entity_hooks` is unsupported DQL and produces an explicit diagnostic.

`lifecycle_type` is accepted only for generated Go mutation writers. GET readers
and other lowering modes reject the declaration before generating files.

An auxiliary root with a wholly auxiliary body relation graph may explicitly
declare a component lifecycle. Its SQL graph
still generates the body, while `Init` and `Validate` receive the canonical Input
once per request, including a nil or empty body:

```go
func (*PreferenceLifecycle) Init(ctx context.Context, input *Input,
    state handler.LifecycleContext[Input, handler.NoParent, Output]) error
func (*PreferenceLifecycle) Validate(ctx context.Context, input *Input,
    state handler.LifecycleContext[Input, handler.NoParent, Output]) error
```

This role has no row Previous, Parent, Original or SelfParent. It receives the
canonical Output and an invocation-local bound hook. It performs no parent Current
read, sequence allocation, physical row validation or DML. Application code may
invoke a declared child through its existing scoped invoker; the child owns its
ordinary writer behavior and the invocation owner owns transaction completion.
Hook failures stop subsequent work and preserve Output. Optional
`Finalize(context.Context, *Input, *Output, handler.Outcome) error` observes
completion once. Row signatures, AfterSequence, AfterQueue and Recover are rejected
for this role, as are AfterValidateInput and AfterQueueInput. Mixed graphs retain
their existing entity lifecycle. Independent Current queries bind on Input and may
share SQL-derived local body rows without owning their relation, transient or Has
fields. Package-linked children retain their package-owned types and markers.

Reader request initialization belongs to the explicitly named `input_type`
(`OrdersInput.Init`), and response finalization belongs to the named `output_type`
(`OrdersOutput.Finalize`). Row `OnFetch` remains a separate read hook. Generate
reader and writer components separately; no hook registration list is required.

The hook object is invocation-scoped and reused across its phases. Validate must
not change business values, markers or Previous snapshots. Optional AfterSequence
and AfterQueue callbacks observe their corresponding phase; they are not another
unrestricted mutation pass.

## Inject services and publish messages

The bus field's `bind:"kind=mbus,required"` requests a configured invocation bus.
The host supplies the actual `handler.MessageBus` capability. A binding tag does
not connect to a broker or allow a client to replace the service implementation.
The same mechanism can supply configured input, logger and other scoped services.

Standalone applications can supply a trusted bus with
`standalone.Options{InvocationMessageBus: bus}` or configure named AWS publish
destinations in the root configuration or a `DependencyURL` document. The two
sources are mutually exclusive. An absent bus preserves missing-service behavior.
The host owns the bus lifecycle and protects the `mbus` capability from overrides.

```yaml
MessageBus:
  records:
    Region: us-east-1
    QueueURL: https://sqs.us-east-1.amazonaws.com/123456789012/records
  orders:
    Region: us-east-1
    QueueURL: https://sqs.us-east-1.amazonaws.com/123456789012/orders.fifo
  exports:
    Region: us-west-2
    TopicARN: arn:aws:sns:us-west-2:123456789012:exports
  local:
    Region: us-east-1
    TopicARN: arn:aws:sns:us-east-1:123456789012:test
    Endpoint: http://127.0.0.1:4566
    BodyEncoding: base64
```

Each key names a destination. Set exactly one `QueueURL` or `TopicARN` and its
`Region`. Use `Endpoint` to override the AWS service endpoint for that destination.
The SDK obtains credentials from the host. The server builds its lookup table at
startup, sharing clients by service, region, and endpoint. Restart the host after
changing destination configuration. Keep the selection of logical names in
trusted handler code.

A writer that always publishes to one queue can require the destination during
binding, before mutation. For example, use a field with
`bind:"kind=mbus,in=orders,required"` and type `handler.MessageBus`.
Call `bus.Message("", payload, options...)` on that bound service to use the
selected queue. Binding fails for an absent alias. The bound service rejects
messages addressed to a different destination. The unqualified `kind=mbus`
binding still resolves the full bus. Host implementations can opt into named
binding by implementing `Destination(string) (mbus.Service, bool)`.

Use `mbus.WithSubject` for SNS and `mbus.WithAttribute` for String, Number,
or Binary attributes. Pass binary attributes as raw bytes. The SDK handles wire
encoding. For FIFO, pass `mbus.WithAttribute("datly.messageGroupId", group)`
and, when supplying a deduplication ID,
`mbus.WithAttribute("datly.messageDeduplicationId", id)`. Datly consumes these
two options as AWS transport fields. Omit the ID only with a destination
configured for content-based deduplication.

By default strings and UTF-8 bytes are plain message text. A valid
`json.RawMessage` keeps its original JSON bytes and other typed values are
marshaled as JSON. To transport arbitrary bytes, configure `BodyEncoding: base64`,
pass a nonempty `[]byte`, and have the consumer decode standard base64 once.
The returned message ID confirms broker acceptance. Worker completion requires
separate confirmation.

The root typed hook can implement the outcome finalizer:

```go
func (h *OrderLifecycle) Finalize(ctx context.Context, input *Input,
    output *Output, outcome handler.Outcome) error {
    if !outcome.CommitConfirmed() {
        return nil
    }
    payload := buildOrderEvent(input) // Use final reconciled IDs.
    _, err := h.Bus.Push(ctx, h.Bus.Message("orders.changed", payload))
    return err
}
```

This is `handler/mutation.Finalizer[Input,Output]`. Record business event intent
during the earlier phases and form the final payload after IDs/links are stable.
Do not publish commit-dependent messages from Validate or AfterQueue. A bus
failure after commit cannot roll back that commit; after-commit publication alone
is not an atomic outbox or exactly-once delivery mechanism.

## Control errors

Use input declaration metadata for binding failures, and return errors from
business callbacks for operation failures. A typed public body can be returned
with `response.Error`:

```go
return &response.Error{
    Code: 422,
    Payload: Problem{Code: "invalid_window", Message: "start must not exceed end"},
    Cause: err,
}
```

Import `github.com/viant/xdatly/response`; Problem and err are application values.
Keep internal diagnostics in Cause and deliberately public fields in Payload.
Framework validation runs before custom validation in the generated policy.
Final produced-value validation runs after reconciliation and before Queue.
A phase error stops later phases; a flush error produces an unsuccessful outcome.
Do not turn an error into success solely by setting an HTTP response code.

## Shape custom output

Output is separate from the input and writable graph. DQL output declarations
and `output_type` select its contract. A writer can return changed rows, an
acknowledgement envelope, a summary or another authored shape. The handler and
applicable finalizer populate that contract; Has markers remain internal.

For application-produced final bytes, return a supported `response.Response`,
such as `response.NewBuffered(response.WithBytes(...), response.WithHeader(...))`.
The HTTP adapter writes that body directly instead of marshaling the buffer into
JSON. Describe media type/status/headers/schema/examples explicitly for API docs.
See [errors and custom output](errors-and-output.md) for complete response examples.

## Understand finalizer selection

Finalizers are selected contracts, not a list that always runs for every result.
The different output `Finalize` signatures are alternatives on a Go type;
`FinalizeMCP` is a separately named capability:

| Contract | Position and responsibility |
| --- | --- |
| Runtime `OutcomeFinalizer` / generated mutation Finalize | Observes the resolved data outcome; replaces ordinary output finalizers for that handler |
| Output `Finalize(ctx, InjectorLookup)` | Conditional child-component work before completion; children share the root unit of work |
| Output `Finalize(ctx, err)` | Error-aware, before completion; preserves the operation error and can prevent an owned commit |
| Output `Finalize(ctx)` | Success-only, after owned completion; not additionally called when an error/injector-aware output contract was selected |
| Output `FinalizeMCP(ctx, mcp.Context)` | Applicable MCP success hook in the ordinary output lifecycle |
| Definition `FinalizeFailure` | Handles failure when a generated Program is unavailable; input/output may be nil |

A successful canonical reader's error-aware output hook may compose conditional
components through its injected Xdatly `ComponentInvoker` while its shared scope
has no writer owner. Those children borrow the same scope; writer work first
introduced by this hook drains only when the root finishes. A hook failure rolls
that work back. A later preparation failure propagates from root completion
without invoking the output hook a second time.

If binding or execution has already enrolled a writer owner, protected
preparation and terminal error observation retain their existing order. An
error-aware writer output hook is not a composition callback. Use the existing
injector-aware output contract for conditional work before that boundary.
Retained invokers cannot start new work after root completion, whether passed
the original context or a background context.

An explicitly invoked canonical reader can return an ordinary error that its
caller handles, while the entire shared scope still has no writer owner. The
error and typed response remain visible to the caller; handling it does not
require resetting an execution status. Once a writer owner is enrolled, child
failures remain fatal to shared completion even when application code catches
them. Binding-group failures, protected guard failures, cancellation and panic
retain their existing failure semantics.

A typed custom contract can explicitly implement the existing runtime
`handler.OutcomeFinalizer`. `custom.New` and `custom.Factory` preserve that
opt-in; ordinary custom contracts keep their existing output lifecycle. The
callback receives the invocation, typed result and resolved `handler.Outcome`
once after the owning root completes. Nested callbacks wait for the caller's
outcome, so compensation observes a later parent failure. Check
`outcome.CommitConfirmed()` before publishing success. Handle a nil result on
early input failure, and return only new callback errors rather than repeating
`outcome.Error`. A callback failure after commit does not undo that commit.
This opt-in replaces ordinary output finalizers for that handler; use the
error-aware output contract when a precommit veto is required.

```mermaid
sequenceDiagram
    participant Handler
    participant Runtime
    participant Data as Data owner
    participant Finalizer as Selected finalizer
    Handler-->>Runtime: Result and operation error
    alt Outcome-aware handler
        Runtime->>Data: Resolve transaction outcome
        Data-->>Runtime: Outcome
        Runtime->>Finalizer: Program Finalize / FinalizeFailure
    else Ordinary output lifecycle
        opt Selected injector-aware or error-aware finalizer
            Runtime->>Finalizer: Finalize before completion
            Finalizer-->>Runtime: Result or error
        end
        Runtime->>Data: Resolve owned / caller-pending completion
        Data-->>Runtime: Outcome
        opt Successful output and applicable success hook
            Runtime->>Finalizer: Success / MCP finalization
        end
    end
```

An injector can resolve a specific component and bind its result conditionally.
Do not retain its binder beyond the Finalize call or launch unawaited work with
it. Its child DML participates in the root outcome. Nested success callbacks wait
for their parent outcome rather than announcing success at a child seal.

## Sequence IDs and reconcile foreign keys

See [numeric ID reservations](sequencing.md) for supported dialects, SQLite
concurrency, native allocator storage and caller transaction ownership.

Stable identities are allocated before Queue. Pending supplied identities must
be visible to allocation so generated IDs do not collide with the request.
AfterSequence observes allocated IDs. Diffing follows the frozen mutation decision
and resolved identity; original request values and presence remain immutable.
Reconciliation repairs the exact parent-child links before final validation/DML.

A new INSERT child can receive its declared foreign-key parts from an authorized
existing UPDATE parent or from an INSERT parent whose key is ready before Queue.
That key propagation does not permit reparenting an existing child. A completed
child identity remains INSERT even if it collides with a database row; the write
fails rather than switching to UPDATE.

When Current matches a child under a different parent, native input validation
can report ordinary field or business violations before the retained scope
error. Such a graph never reaches sequencing or mutation queueing. Initialization
and validation run inside the existing managed read-only boundary, so attempted
DML, allocation, flushes and mutating child calls remain fatal even if a hook
discards their errors. Initialization may therefore run on a graph that will be
rejected; hooks must not rely on structural rejection to prevent arbitrary Go or
external side effects. The boundary protects managed capabilities, not arbitrary
code. Clearing or moving the child during initialization does not clear the
captured scope failure. Direct adapters without an invocation-owned boundary
continue to reject the graph before running these diagnostic callbacks.

Deferring a database reference check for a parent row that does not yet exist is
a separate case: it requires the exact captured parent INSERT, unchanged topology,
parent-before-child order and native matching of the actual SQL-bound values.
Supplied null/zero remains supplied; a hook cannot erase that original intent.
Final Go/NULL/UNIQUE/reference validation runs with no remaining field deferral.

Composite identities compare the complete tuple. Native metadata support is not
universal constraint discovery; authored UNIQUE/reference constraints remain
important when a driver cannot report them. Do not infer the absence of a database
constraint from missing discovery metadata.

### Select a sequencing strategy

Omit the setting to use the native default: original MySQL transient transaction,
PostgreSQL 10+ exact nextval values, or SQLite native reservation. To select it
explicitly, use `#setting($_ = $sequence_strategy('transient'))` or
`#setting($_ = $sequence_strategy('reservation'))`. The latter is a provisioned,
optional table allocator on MySQL. Transcription rejects other values, including
`maxid`; the setting is not an instruction to replace a failing native mechanism.

The root database unit owns the strategy; children inherit it and explicit
conflicts fail. Original MySQL requires an allocator connection and can wait on
caller-held locks. Its transient source INSERTs execute defaults/triggers even
though transactional rows roll back. See [strategy defaults and constraints](sequencing.md).

## Transactions and async execution

Data combines buffered DML, sequencing and flush capabilities. A locally owned
transaction is completed by its owner. Flushing into a supplied transaction does
not transfer commit ownership. Caller-pending, failure and unknown completion
must not be reported as confirmed commits.

### Buffered SQLX merge

Native DML also provides the optional `runtime/handler.MergeDML` capability.
Resolve the invocation DML capability and assert this interface before calling
`Merge(table, rows, config, &result, options...)`. It queues SQLX's existing
dialect-specific merge executor with the supplied configuration and options.
The result destination receives the original SQLX `MergeResult` when draining
executes the operation; the invocation owner retains commit and rollback.
A successful merge result alone does not establish a confirmed commit.

SQLX fetches destination rows through the database outside the supplied
transaction. Native DML therefore rejects an already executed, uncommitted
journal prefix with `dml.ErrMergeUncommittedPrefix`. Use a separately owned
component transaction when the original workflow requires an independent merge
commit boundary. The database pool must also accommodate SQLX's destination
fetch and any configured transient allocator alongside the owner transaction.
Do not supply `moption.WithTransaction`; native DML supplies its own transaction.
Merge metrics retain the target table and use operation type `MERGE`.

### Composition shares the completion owner

A component invoked through the scoped component invoker participates in the
parent's Data scope. Work for the same known database unit uses its buffered
DML and transaction owner; separate database units retain separate completion
evidence. Buffered composition is the default: omit `component_call_policy` for this behavior.
Omitted child policies inherit the parent; declare `component_call_policy('imperative')`
only when child calls must drain a prefix before returning. A nested component seal is not a root flush or a commit. The root
completes participating units and then delivers their registered outcome
callbacks. A successful child return or `AfterQueue` callback therefore cannot
establish that its writes committed.

Buffered composition across several native, locally owned database transactions
preserves component call order when executing queued work, without flushing
between child calls. Transactions complete in their creation order. This does
not make several databases atomic: a later commit failure can follow an earlier
successful commit. Mixed caller-owned transactions, custom database owners and
previously drained work are rejected in this protected multi-owner path. Keep
application batch work in its intended lifecycle phase; ordered execution does
not move a per-record event to the end of a request. See the
[buffered composition contract](../runtime/handler/engine/buffered_composition.md)
for admission and failure boundaries.

Queue appends work; Flush executes buffered statements. On failure, native
completion discards pending work and rolls back locally owned transactions,
including statements already flushed within that transaction. On success, the
owner flushes and completes its owned transaction. With a supplied transaction,
completion remains caller-pending: the caller still owns commit or rollback.
Multiple database units do not imply a distributed atomic transaction; inspect
the full Outcome for partial or uncertain completion. Publish commit-dependent
messages only when the applicable outcome confirms commit.

Application lifecycle methods normally leave draining to the invocation owner.
If custom orchestration explicitly uses Flush, it still does not gain commit
ownership, and a successful Flush alone is not commit evidence. A root flush or
commit failure suppresses the provisional successful output. The original
operation error and truthful completion evidence remain available to failure
finalization; finalization cannot undo a confirmed commit.

Async execution persists a job and replays through the same component/binding
owners. It does not create a second writer engine or authorize serialized claims.
Reader dry-run query preparation is not a general mutation side-effect sandbox.
See [async jobs](async.md) for replay and completion boundaries.

## Regenerate and test

Re-transcribe after schema or projection changes, inspect the generated diff and
rebuild/link the component. Keep create-once application hooks and protected
edits. Regeneration updates proven generated fields, including pointer/value
changes and dropped projection columns, without silently overwriting authored code.

Test the behavior the API promises:

- Sparse updates preserve omitted fields and distinguish null/zero/false.
- Partial invariants obtain only known Previous values and reject invalid groups.
- Mixed insert/update parents and children receive complete IDs and links.
- The auxiliary table receives no DML.
- Validation, AfterQueue and flush failures prevent confirmed success.
- Caller-pending work does not publish commit-dependent messages.
- Regeneration preserves application hook edits and the correct selected product.
- HTTP/MCP output, errors, authorization and custom response bodies match their contracts.

The implementation references are the [canonical engine](../runtime/handler/engine/engine.go),
[mutation adapter](../runtime/handler/mutation/adapter.go),
[generated program](../transcribe/handler/golang/mutation_program.go) and
[generated write-hook tests](../transcribe/write_hooks_parity_test.go).
Check [release status](status.md) for open integration gates; a grammar parse or
successful build alone does not establish every runtime behavior.

## Explicit deletion and token validation

Generated PATCH and PUT writers accept two optional outer annotations. Names
belong to the application; neither annotation creates a field implicitly.

```sql
#package('example.com/shop/orders/write')
#setting($_ = $input_type('OrdersInput'))
#setting($_ = $output_type('OrdersOutput'))
#setting($_ = $case_format('lc'))
#define($_ = $Data<[]*Order>(output/body))
#setting($_ = $route('/orders', 'PATCH'))
#setting($_ = $connector('main'))
SELECT orders.*, items.*,
       type(orders, 'Order'), type(items, 'Item'),
       lifecycle_type(items, 'ChildLifecycle'),
       concurrency_token(orders.VERSION),
       CAST(items.should_delete AS bool),
       delete_marker(items.should_delete)
FROM (SELECT o.* FROM ORDERS o) orders
LEFT JOIN (SELECT i.*, '' AS should_delete FROM ITEMS i) items
    ON items.ORDER_ID = orders.ID
```

Generate from the source package in an existing project:

```sh
datly transcribe patch -dir "$PROJECT" \
  -schema -connector main -driver sqlite3 -dsn "$PROJECT/orders.db" \
  example.com/shop/orders/source
```

Keep the existing authorization filters in the inner SQL. Generated Previous
reads preserve them. `delete_marker` designates a logical boolean pseudo field;
outer CAST supplies its Go type when the inner expression has another type.
It stays in the request and Original snapshot, and is excluded from physical
INSERT/UPDATE mappings and generated Previous projections. An application-owned
linked row must declare its logical field with `sqlx:"-"` and a Has marker.

For example, with the names above:

```json
{"data":[{"id":1,"version":0,"items":[
  {"id":11,"shouldDelete":true},
  {"id":12,"name":"updated"},
  {"name":"new"}
]}]}
```

Only the supplied row 11 is a deletion request. Every identity part must be
supplied, and the complete tuple must match an authorized Previous row under
that captured parent. Missing, unknown, out-of-scope, or incomplete composite
identities fail before sequencing; initialization cannot supply missing delete
identity parts. Zero identity parts retain their normal Has-based meaning.
An omitted row, omitted collection, empty collection, or false flag never
requests deletion. Other supplied rows retain the normal insert/update policy.

The child lifecycle receives `LifecycleContext[Item, Order, Output]`:
`state.Parent` is typed, `state.Previous` is the matched child, `state.Output`
is the shared response, and `item.ShouldDelete` is available to business
validation. Delete payloads may contain only identity and flag; framework
INSERT/UPDATE required/reference checks do not require business fields on them.
`Validate` remains read-only. Deleting a parent does not generate child actions.
Explicitly marked descendants queue before their marked ancestors; a supplied
unflagged child below a marked parent fails. Database constraints still apply.
All actions use the invocation's buffered DML and existing transaction owner;
a supplied transaction remains caller-owned.

`concurrency_token` provides validation and atomic compare-and-swap for updates
and explicitly marked deletes.
Its first check runs in
the validation phase, before framework constraints and application Validate
callbacks. It compares the captured, client-supplied expected token with the
loaded authorized Previous token. Missing Has presence, a null token, missing
Previous evidence, or a mismatch returns `*handler.Conflict` (status 409) before
sequencing or queuing mutations. Inserts do not perform this token check;
unversioned deletes continue to use their ordinary identity policy.

String tokens compare exactly; numeric tokens compare in their canonical Go numeric type. `time.Time` tokens
compare instants with `Time.Equal`, including equal instants expressed in
different time zones. Presence is independent of the value: a supplied numeric
zero is an expected token; an omitted numeric zero is missing.

The expected token is captured before input/entity initialization. Init may
explicitly prepare the next working token using a setter; that does not change
the captured expected value. Token advancement is an application or database
concern. The framework never increments or rewrites a version automatically.

Another writer may change the row after Previous is loaded. A buffered UPDATE
or versioned DELETE therefore includes the validated, database-decoded Previous token in its SQL
WHERE clause as well as the complete primary key. That token was checked
against the captured client expectation first, including equal instants in
different time zones. Exactly one affected row is required; zero rows
returns a typed conflict and rolls back the invocation transaction. This is
atomic at mutation execution, without a vendor lock or an automatic token
increment. The application lifecycle or database must advance an update token
on success; if it leaves the token unchanged, a later update can still match it.
Versioned updates and deletes require the optional `handler.MatchedDML`
capability and fail closed if it is unavailable. The ordinary `handler.DML`
interface remains source-compatible. Neither mutation proceeds after only a
stale pre-read comparison.

Regenerate through the same high-level command and preserve create-once lifecycle
edits. Verify mixed mutations, identity-only deletes, omissions/false flags,
parent/composite scope, token presence and instant equality, validation order,
rollback/caller-owned transactions, and regeneration in the generated package.


## Whole-input validation and phase observation

A physical root lifecycle can independently opt into aggregate validation and
phase observation. Declare the lifecycle with the existing `lifecycle_type`
annotation and transcribe normally. These methods belong in authored Go, not
in generated files. Existing row validation remains the default.

To collect schema and business violations in one response, implement the exact
root input/output signature (using your component's generated types):

```go
func (hooks *OrderLifecycle) ValidateInput(
    ctx context.Context, input *OrdersInput, output *OrdersOutput,
    report handler.ValidationReport,
) error {
    // Inspect the input and append business violations with report.Add(...).
    // Return an error only for an operational failure.
    return nil
}
```

Here `handler` is `github.com/viant/xdatly/handler`. The callback runs once per
input, including an empty collection, after initialization and initial native
schema validation. Ordinary schema violations do not suppress it;
`SchemaViolations()` returns detached string evidence and `SchemaFailed()`
reports the initial schema result. `Add(handler.Violation{...})` appends business
violations in call order. The combined result prevents allocation and writes.
Operational validator failures stop before this callback. Cancellation, returned
errors and panics retain the normal invocation error/transaction handling.
Final native validation of produced values remains mandatory after sequencing.

Aggregate validation is supported only on a physical root. A graph cannot mix
it with row `Validate` methods, including child validators. Do not retain the
report or access it concurrently, and keep business data fixed after validation.

For logging at actual request boundaries, the root lifecycle may also implement:

```go
func (hooks *OrderLifecycle) ObservePhase(ctx context.Context, event handler.PhaseEvent) {
    // Use the configured context logger and the application's logging policy.
}
```

Events identify invocation, binding, input initialization, execution, record
initialization, initial validation, allocation and queue phases. Only phases
actually entered emit events. Whole-input initialization, validation and queue
can occur with zero rows; allocation requires work. Begin events have no result;
end events distinguish success, violations, failure, cancellation and panic.
Invocation IDs distinguish requests, and attempts distinguish native replay.
Terminal callbacks receive a context without cancellation so diagnostics can
complete. Queue completion does not establish commit: `Outcome` remains the
transaction authority, including caller-owned pending transactions.

Before binding, only the trusted context logger is available; do not assume
input, claims or Current data are ready. Callbacks must not mutate business state,
control outcomes or retain invocation objects. Observer and observer-factory
panics are contained with bounded diagnostics; logger panics during that reporting
are contained too. Error causes are private diagnostics and must follow the
application's existing redaction policy. Observation is optional and does not
change the default lifecycle or error policy.

See [root structural validation and queue observation](session-lifecycle.md) for
the opt-in root null policy and per-item queue-attempt observer, including
identity-only update evidence and transaction completion boundaries.

### Conditional root updates with direct children

A physical INSERT/UPDATE root lifecycle can implement the existing
`WriteEligible(ctx, row, state, action) (bool, error)` callback. Returning false
suppresses that root's physical write and per-row `AfterQueue`, while preserving
its request/response record and native validation. The callback is observational:
it cannot mutate the body, presence, Previous, output or associations, or invoke
managed mutation capabilities.

A root with linked direct writable leaf children may suppress only a matched
existing UPDATE. Child actions remain queued independently. Every parent field
used by a child relation must have loaded Previous evidence and an unchanged
persisted value. Missing evidence or an attempted excluded INSERT fails, even
when the request's child collections are empty. Root deletion, child eligibility
hooks and deeper writable structures remain unsupported. Existing leaf-only
eligibility behavior is unchanged. This does not provide late graph rewriting,
identity replacement or an alternative allocation policy.

## Native source queue contracts

Ordinary writers retain their existing queue behavior. A physical collection can
opt into `queue_contract(rows, 'source-slice')` in its DQL projection. This policy
supports POST and insert-only PATCH actions: a physical UPDATE or DELETE is
rejected before writer-started transaction work and allocation. These action
checks do not run for an empty graph, and do not prohibit a caller or prebinding
service from already owning a transaction. It queues consecutive INSERTs for the
same captured role and parent as one typed slice through native DML. Different
parents and intervening actions retain separate queue boundaries, including when
they target the same table. This policy does not change graph traversal or
allocation order.

The journal copies the slice backing storage and retains each row pointer.
Mapped values, presence and captured holder identities are guarded through
completion; `AfterQueue` cannot mutate them. Hooks run per row after the grouped
admission. A hook failure stops further hooks/admissions and leaves rollback to
the invocation's existing transaction owner. SourceSlice does not flush or commit
between groups. Per-row `QueueAttemptObserver` is currently incompatible with
this grouped policy and is rejected before work starts.

`queue_contract(rows, 'source-row')` remains available for INSERT/DELETE actions.
It queues shallow row images separately, preserving its existing pointer and
presence semantics. Neither queue policy authorizes arbitrary actions, changes
the allocator, or replaces a finite reconciliation plan.


### Checking associated values without writing them

For an associated value that the component checks but does not insert or update,
use the existing protected `FrameworkValidatorKey` with action-neutral options:

```go
off := false
checked, err := validator.Validate(ctx, association, handler.ValidationOptions{
    CheckOnly: true,
    Fields: selectedFields,
    CheckUnique: &off,
    Shallow: true,
    Location: "Data[0].Associations[0]",
})
```

`selectedFields` supplies canonical Go field names from the bound presence
marker. An empty, non-nil set checks no fields. This mode runs selected Go,
not-null and reference checks through the invocation's existing connection and
transaction. It does not assert that the value is a new or existing mutation.
Uniqueness must be explicitly disabled; `Action`, `Previous`, `PreviousFields`,
`HonorPresence`, `DeferredFields` and `SatisfiedReferences` are forbidden.
Use one typed entity per call; batches reject `CheckOnly`.

Validation sees rows already executed in the active transaction. Queued DML is
still buffered and is not database-visible: these checks never flush it or
complete the transaction. Actual inserts and updates retain their regular
validation policies, including matched Current/read provenance and complete
final validation. This mode must not replace mutation validation.

### Application read indexes

A writer normally prepares its application read indexes before running its lifecycle. A writer whose lifecycle manages its own lookups can declare `#setting($_ = $lazy_read_indexes())`. The first call to `ReadIndexes(ctx)` prepares and validates the indexes. Explicit `PrepareReadIndexes(ctx)` refreshes the request-local snapshot. Authorized previous-row capture still runs before the write.
