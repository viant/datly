---
name: datly-custom-component
description: Compose Datly object graphs (data graphs) through typed reader/writer invocation in custom Go components, with scoped capabilities, validation and controlled HTTP/MCP responses.
---

# Datly Custom Components

Build a component whose application-owned handler orchestrates behavior that is not simply a generated reader or writer. Preserve the same typed contract and scoped services.

## Compose the object graph (data graph)

Object graph and data graph mean the same logical graph here, including its
typed root/relations and declared sources, connectors, predicates and loading.
Invoke bounded generated readers and writers with exact typed inputs. Keep
persistence SQL in their DQL views or adjacent source assets; do not add
application `sql.DB`/`sql.Tx` Query/Exec calls,
transaction wrappers, broad reads with Go filtering, or a component call per row.
Use native relations/predicates/selectors within each aggregate and reserve custom
code for business orchestration and non-database behavior. Read
[release graph details](references/product/llm/datly-reader/references/object-graphs.md)
when choosing component boundaries and lifecycle composition.

## Graph semantics and diagnosis

Outer DQL JOIN/LEFT JOIN/CROSS JOIN spelling describes graph connections, not
cross-view database join execution. Relation keys and one-to-many/one-to-one
cardinality determine attachment. SQL inside each view has ordinary SQL semantics.
Do not rewrite graph syntax to repair a metadata-supplier error.

Before proposing framework changes, trace DQL → compiled graph → generated shape
→ runtime consumer and reproduce the failure with unchanged source. Follow
[the native-first diagnosis](https://github.com/viant/datly/blob/main/llm/datly-native-first/SKILL.md#establish-the-cause-before-proposing-a-fix)
and [regeneration evidence](https://github.com/viant/datly/blob/main/llm/datly-authoring/references/v1-gotchas.md#regeneration-evidence).
Keep MCP-only changes in authored tags and exposure metadata; preserve REST names,
values, relation cardinality and persistence ownership.

## Audience and contract

This skill is for application developers, not Datly framework contributors. Explain DQL, Go shapes, tags, base types, interfaces, and behavior in application terms. Do not require knowledge of internal compilers, collectors, registries, or source directories.

The references describe the **required Datly 1.0 authoring contract**, including features under development. Those features remain part of the requested design. A capability missing from the connected build is an implementation gap, not permission to drop a requirement, invent syntax, or silently choose another architecture. Compile/validate against the connected developer server and report a missing capability precisely.

**Generation availability for requested graph generation.** The v1 CLI exposes `datly transcribe get|patch|post|put` with Go output by default. Use the matching CLI first; inspect connected developer MCP targets when using a server.
Check the installed capability before generation. If operation-based `transcribe` with pure Go output is
missing, return the DQL and application hook contract and report that gap. Do not
substitute `translate`, lower-level transcription, or manual writer plumbing.

Configured standalone/custom builds can expose report-enabled groupable readers
and opt-in cube composition from selected linked packages. Preserve source auth,
explicit SQL aliases and every warmed grouping dimension when reusing cube caches;
see [reports](references/product/datly/doc/reports.md) for declared configuration and authorization requirements.

## Preserve the database during migration

A migration to Datly must preserve the existing database schema. Never propose a counter table, sequence ledger, reservation store, new column or other DDL as a migration prerequisite. Preserve MySQL's existing native auto-increment and the version-matched SQLX default transient allocation behavior; never replace internal auto-increment with external sequence storage.

Scoped non-identity numbering is a separate capability. Its optional ledger is not a migration default or a substitute for native identity allocation. When the existing schema and transient mechanism cannot express the requested scope, report that specific framework gap and preserve the current behavior. Do not silently add storage or DDL. A separately requested new allocator design must be evaluated as a separate change.

## Read what the task needs

- For caller-dependent schemas, view/domain/composite `Contract(ctx, binder)` hooks,
  nested delegation, policy-name caching, `SkipChildren()`, and POST/PATCH MCP
  exposure, read [dynamic contracts](references/product/datly/doc/dynamic-contract.md)
  and its [codec boundaries](references/product/datly/doc/dynamic-contract-boundaries.md).
  Use the same contract for discovery and invocation; keep linked storage and
  presence markers intact. Confirm the selected build includes these APIs.

- For Go field renames, outer projection versus inner SQL aliases, SQLX/JSON
  naming, CAST/nullability and regeneration, read the
  [v1 shaping contract](references/product/datly/doc/shaping-contract.md).

- For legacy components that perform database access, read
  [legacy-to-v1-migration.md](references/product/datly/doc/legacy-to-v1-migration.md) before choosing a
  custom component. Under a generated-only migration policy, database access
  stays in transcribed readers/writers and custom code only composes them or
  handles non-database behavior.

- For YAML/JSON instance constants (`-const` / `ConstURL`), typed defaults, DB-only identifier rendering and source preservation, read [constants and substitutions](references/constants-and-substitutions.md).

- For project init/build and deployment, read [project-build.md](references/project-build.md). Custom builds discover/link internally; no mandatory user init/Register/import list.
- Start with [concepts.md](references/concepts.md) for terminology, philosophy, base types, and authoring choices.
- Read [developer-mcp.md](references/developer-mcp.md) before using a developer MCP server. Its operations are conceptual capabilities, not assumed tool names.
- Use [dql-grammar.md](references/dql-grammar.md) and [dql.ebnf](references/dql.ebnf) for DQL, directives, options, declarative SQL graphs, CAST, and tag customization.
- Use [tags-and-interfaces.md](references/tags-and-interfaces.md) for Go shapes, binding tags, SQL mapping, predicates, validation, and public APIs.
- For JWT-based authorization, use the [explicit input and predicate pattern](references/tags-and-interfaces.md#jwt-input-and-authorization-predicates); preserve original certificate/public-key verification and do not inject ambient claims.
- For a typed remote authorization context, read the [auth-context contract](references/product/datly/doc/auth-context.md). Keep verification, dependency binding, outbound headers and SQL predicates explicit; confirm generic provider API availability before naming its syntax.
- Read [custom-contract.md](references/custom-contract.md) for this component's behavior and decisions.
- Adapt [custom-examples.md](references/custom-examples.md); examples are patterns, not authorization to access a live database.
- For direct bytes, conditional finalizers, YAML docs, static/MCP resources and operational services, read [output-and-operations.md](references/output-and-operations.md). Separate current APIs from pending authoring/integration contracts.
- Use [acceptance.md](references/acceptance.md) to verify observable application behavior. Framework maintenance is outside this skill.

## Application-only scalar fields


Use `internal_transient(view.column)` for the exact combination `sqlx:"-" diff:"-" internal:"true" json:"-"`. It retains the generated scalar and presence marker while excluding SQL mapping, diffs and JSON. Keep public logical fields public; use `sqlx:"-"` alone when only persistence should be excluded. Place this annotation on the outer projection and retain separate CAST or validation declarations when needed.

## Directive formatting


Separate directive groups with one blank line: `#package`, consecutive `#import` declarations, consecutive `#setting`/`#settings` declarations, then `#define` parameters. Keep related declarations together and leave a blank line before the SQL graph. Preserve executable SQL and template expressions while formatting. Follow the original SQL-derived omission defaults instead of repeating `omitempty` on each column or adding a setting to reproduce an inferred default. Keep genuine wire exceptions and validation tags. Global `case_format` supplies ordinary names. Verify omission, explicit zero/null presence, and source response parity after regeneration; a missing inferred default is a framework gap to resolve, not a reason to inflate DQL.

## Simplify projections

Start with `view.*` for ordinary fields. Add outer declarations only for genuine shape or behavior configuration: type/holder names, actual type conversions, required/optional overrides, codecs, validation, relations or lifecycle policy. Do not enumerate columns beside a wildcard or repeat inferred types through CAST, WithColumnType or per-column JSON tags.

```sql
SELECT c.*, type(c,'Conversation'), optional(c.summary)
FROM conversation c
```

Infer column types, defaults, keys and FK annotations from the authoritative source schema. Keep generated constraints instead of restating them in DQL. Use `required(view.column)` or `optional(view.column)` only when the desired scalar/pointer differs from inference; these do not change database constraints or reject legitimate zero values. CAST is for a real type difference, such as integer width, decoded bytes or a structured value. A standalone DQL CAST is shape metadata; an SQL-aliased CAST is executable SQL.

Visibility metadata targets fields or views already in the graph. It does not require adding an explicit column or another `view.*` to the outer projection solely to hide it. Keep structural relation declarations when needed. Use global `case_format('lc')`; author JSON names only for real wire exceptions and tags only for actual visibility/omission policy.

Keep necessary aggregates, computed expressions and intentionally restricted projections inside named source SQL; use the source wildcard outside. Never broaden the original public shape through a wildcard. Verify names, types, nullability, presence, selectors, serialization and actual database behavior after native regeneration. If the connected build requires redundant declarations or projections, report that capability gap with a minimal compact contract instead of inflating the DQL to conceal it.

## Authoring workflow

- Decide whether a standard reader or generated writer already expresses the task. Use custom orchestration when the user chooses it or application behavior requires it; do not silently substitute it for a requested generated policy.
- Declare input/output Go shapes and a named handler factory. Bind request values and dependencies through tags and the developer MCP server's supported registration workflow.
- Implement the public Contract[I,O] interface or an equivalent supported function adapter. Keep orchestration and business hooks in application-owned files.
- Request narrow capabilities (Validator, DML, Sequencer, logger, message bus, component binding) or the Data aggregate. Do not assume a raw DB/transaction or an ambient global session.
- Run framework/schema/database checks with complete versus sparse mode before custom business validation. Preserve typed violations and explicit public error payloads.
- Compose other components through supported scoped binding/invocation, preserving canonical input and shared transaction ownership. Private dependencies do not need public endpoints.
- For a dependency in another Go module, link its component package into the host binary and invoke its exact package-scoped identity with a typed input. Keep its SQL and reader graph in the dependency; do not copy them into an external view or start a second runtime. See [custom-contract.md](references/custom-contract.md#component-dependencies).
- For hook messaging or async work, use the injected-service and original-job-schema requirements in [custom-contract.md](references/custom-contract.md); dry-run reads do not prove mutation side-effect isolation.
- If writing, explicitly follow the appropriate identity/presence/transaction safety contract; custom code is not implicitly protected by every generated writer phase.
- Verify the actual orchestration with SQLite and HTTP/native MCP tests, including errors, cancellation, pending transactions, and side effects.

## Focused lifecycle methods

Keep application lifecycle callbacks small and readable: each callback should show
its phase's business-rule order through calls to named private helpers. Split
distinct rules (authorization, normalization, validation, identity/link handling,
queue preparation or completion) into focused helpers in the existing phase files.
Apply this structure to existing large callbacks in the affected component as
well as new hooks; a wrapper alone does not improve the underlying method. Do
not expand a component change into unrelated lifecycle refactors.

Refactor within the current package and file layout. Preserve exported APIs,
callback signatures and order, sparse markers, identity authority, error/violation
order and payloads, and the native DML/transaction owner. Keep generated code
under canonical regeneration. Retire a no-op lifecycle declaration only after
proving native behavior and public Go callers remain compatible; preserve an
exported method when it is part of the source API. Retain hooks that implement an
actual business rule.

Add extensive unit tests for the affected component at its actual input/entity
callback or custom-handler boundaries, with scoped public-service fakes as needed;
helper-only tests are insufficient. Reuse the original business expectations and fixtures. Follow the
[lifecycle unit-test coverage](references/acceptance.md#lifecycle-unit-tests)
for applicable phases, then retain canonical generation, native execution with
hydrated runtime inputs, and the selected original Endly cases as separate gates.
Run the component and directly affected dependency tests; broaden only when the
change requires it or the user requests a wider suite.

## Non-obvious rules

- DQL plus Go-shape metadata is the component contract. HTTP method alone does not decide handler policy.
- Outer direct-column aliases in a named view graph rename Go fields and retain
  original SQLX mappings. Aliases inside view SQL remain vendor result aliases.
  Verify actual compiled SQL; do not inject outer field renames into it.
- Use full Go module/package identity and declared import aliases; never create a local empty substitute for an unresolved type.
- Has/presence bookkeeping is internal. Keep it out of client JSON, MCP schemas, examples of request bodies, and public error payloads.
- Internal physical columns still participate in SQL. A logical pseudo field that is not persisted is a different concept.
- Regenerate shapes from the current DQL and retain separate authored handlers/hooks. Direct edits inside generated files are overwritten and are the editor's responsibility.
- Use ordinary SQLX mapping and the framework's scoped services through their public surfaces; never advise a parallel raw-map row pipeline.
- Separate authoring-time developer MCP operations from runtime business MCP tools. Discover actual tool schemas; never invent a server URL, method, connector, or installed capability.

## Deliver

Return the component's purpose, public input/output contract, DQL/Go files, hook responsibilities, exposure choice, validation/error behavior, tests run, and any unresolved capability. Do not claim production registration or database mutation unless it actually occurred and was authorized.

## Graph naming

Use separate reader/writer DQL with required `#package`. Declare `input_type`,
`output_type` and outer `type(view,'Entity')` names; inner SQL aliases remain local.
Every complete reader example also declares a named, typed `(output/view)`
holder, with global `case_format('lc')` for lowerCamel output names. The holder's
row type must match the root `type(...)`; output type naming alone does not bind rows.
For public serialization renames, prefer `format:"name=CustomerName"` with global casing;
nonempty `json` names are exact overrides. With `lc`, the format name becomes `customerName`; the runtime encoder and
its wire schema use the same compiled naming policy.
Label small syntax/inner-SQL fragments and link a complete contract. Preserve
selectors, conditions, authorization, query resources, derived outputs and metadata.
Auxiliary `(TABLE)` sources are nonmutating, and outer `AND 1=1` marks a to-one
relation while retaining real equality links. See the grammar for CAST authority
over source-preserved SQL/CTEs and literal defaults.

## Filename controls

Use prefix-free default filenames with no `_gen` suffix. Application lifecycle
edits belong in create-once `lifecycle.go`; generated support remains separate.
Use explicit `$file_prefix('orders_')` only when requested or needed for chosen
same-package destinations. Exact per-file overrides win and are never prefixed.
Read [filename roles and override syntax](references/dql-grammar.md#generated-filenames-and-destinations)
for support files, split destinations, collision rules and safe regeneration.

## Application and runtime boundary

Application components, inputs and lifecycle hooks depend on Xdatly public interfaces; Datly supplies their implementations. Use `handler.ComponentInvoker` from `github.com/viant/xdatly/handler`; prefer the explicit lifecycle arguments described below for prerequisite and dependent work. Use `handler.WithInput` for an explicitly marked reader seed. A trusted typed `ComponentRequest.Input` is a bound input for readers and writers; it is not a raw request to bind again. Preserve generated presence markers. Reader selector side inputs remain separate; pass selector overrides through the existing invocation option instead of adding fields to the business Input. Provider overlays and completion callbacks retain the caller's canonical binding, authorization, shared buffered writes and transaction owner. Use Xdatly contracts for DML, sequencing, validation, differ, logger and mutation reporting. Do not instantiate Datly runtime implementations inside business hooks or expose runtime-only invocation controls in application contracts. Datly bootstrap/registration adapters may depend on Datly. The older Datly invocation interface remains supported for existing consumers; new application examples use Xdatly.

For binding reviews, check application DI fields and imports against Xdatly contracts, including `handler.MutationReporter` and `differ.Differ`. Preserve binding kinds and scoped behavior; regenerate generated Inputs/setters from DQL rather than replacing their Go imports by hand. Treat Datly-specific request options as runtime-adapter controls, not public Xdatly request fields.

## Generated Go compatibility

Minimize generated shape changes. Preserve existing exported type names, field
names and types, pointer/value semantics, setters, package paths and file
destinations unless the authoritative source contract requires a change. Do not
introduce naming, alias, wrapper or field-type churn as incidental cleanup.
Capture the current generated API before transcription, regenerate only affected
components and their genuine dependencies, and review the API diff separately
from tag/resource changes. Use existing DQL/native generation controls to retain
compatible shapes; never hand-edit generated Go. Check existing DQL controls,
public APIs and source-backed examples before proposing a framework change.
Compile affected consuming packages and relevant reverse dependents without
temporary overlays before integration, and retain relevant legacy consumer
compilation when changing an SDK binding interface. Record any necessary
incompatibility explicitly before publication; a successful generator package
check alone does not prove downstream compilation.

## Lifecycle composition

Prefer `Init(ctx context.Context, invoker handler.ComponentInvoker) error` for
input prerequisites and `Finalize(ctx context.Context, invoker handler.ComponentInvoker) error`
for output composition. These implement separate `handler.InvokerInitializer`
and `handler.InvokerFinalizer` interfaces; new input/output scaffolds use them.
Avoid adding an invoker field to Input solely for lifecycle calls. Existing plain
hooks, error/lookup finalizers and input injection remain supported; do not
rewrite existing hooks just to match the new scaffold. When migrating, remove a
field only after checking all its callers. Invoker-aware Finalize runs before
transaction completion, unlike plain success Finalize; keep commit-dependent
publication in outcome finalization. Await calls and never retain the supplied
invoker after its callback. See [contracts and lifecycle interfaces](references/tags-and-interfaces.md).
