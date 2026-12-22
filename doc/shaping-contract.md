# Datly v1 shaping contract

DQL defines generated shapes. Explicitly linked Go contracts define application
shapes. Go identifiers, vendor SQL result columns, physical DML columns, and JSON
names are separate identities; preserve the mapping between them.

## Generated Go tag literals

Generated struct tags use Go raw backtick literals whenever the tag bytes can be
represented safely. A tag containing a literal backtick, such as a BigQuery
`` `project.dataset.table` `` reference, uses an escaped double-quoted Go literal.
Control characters that cannot round-trip through a raw literal use the same
fallback. This changes source spelling only: reflected tag values, SQL identifiers,
JSON names, field types and presence semantics stay unchanged.

## Outer field rename versus inner SQL alias

The outer projection of a named view graph is component configuration. A direct
column alias there renames the generated Go field and keeps the original view
output in its SQLX tag. It does not introduce that alias into vendor SQL.

Syntax fragment; add the component's package, route, typed output holder and
connector declarations before transcription:

```sql
SELECT record.ID, record.NAME AS DISPLAY_NAME
FROM (SELECT ID, NAME FROM RECORDS) record
```

The generated field is equivalent to:

```go
DisplayName string `sqlx:"NAME"`
```

The exact type/nullability comes from the selected Go contract, outer CAST or
schema discovery. The executable projection selects `record.NAME`. Its SQLX
mapping is `NAME`, rather than `DISPLAY_NAME` or `NAME|DISPLAY_NAME`.

An alias **inside the view SQL** is a database result alias and remains intact:

```sql
SELECT record.STORED_LABEL AS DisplayName
FROM (SELECT NAME AS STORED_LABEL FROM RECORDS) record
```

Here the vendor result column is `STORED_LABEL`, and the outer field rename maps
`DisplayName` to that result column. Native source lineage and SQLX alternatives
continue to handle physical DML names when a real SQL alias requires them.
An ordinary SQL query without a surrounding named-view configuration projection
retains its own SQL aliases.

Renamed identity/join fields retain original vendor column mappings. Relation
predicates and writer Current/Previous queries use actual SQL result/source
columns; typed matching, setters and presence use the Go fields. A field rename
must not remove primary-key metadata, broaden row scope or change relation keys.

Writer Current projections follow explicit inner SQL aliases through named-view
wildcard wrappers. For example, a query exposing `pod_id` is read and filtered
through `pod_id`, even when its underlying physical column is `id` and its Go
field is `PodId`. Composite lookup helpers retain each SQL output name separately;
two tables exposing different aliases of `id` must not collapse to one key. Alias
resolution belongs to the compiled plan and does not inspect runtime row values.

## Public naming and types

- Outer direct-column `AS` renames a generated Go field.
- `format:"name=DisplayName"` controls public serialization naming. Global
  `case_format('lc')` then produces `displayName`; it does not change SQL columns.
- A nonempty `json` name is an exact public-name override.
- Generated writer/body fields leave inferred JSON names empty so native
  `case_format` controls presentation. Authored names and omission options remain
  authoritative; this does not make nonnullable fields optional. Ordinary readers,
  generated outputs and client input contracts retain their existing inference.
  Direct `encoding/json` uses Go names for empty-name tags, so applications that
  persist generated rows or implement custom marshalers must check saved-data
  compatibility when regenerating. Native case formatting does not rewrite bytes
  owned by a custom marshaler.
- SQL-nullable scalars in native writer shapes and SQL-derived generated
  handler-factory body graphs infer `omitempty`. Independent Current/read views
  retain their own policy. Explicit JSON tags override this default; nonnullable
  scalar zeroes and nonnil pointers holding zero remain present. Factory body
  shaping does not enable automatic persistence.
- Standalone outer `CAST(view.column AS GoType)` supplies Go type authority.
  A database SQL CAST inside the view keeps its SQL meaning.
- `T`, `*T`, slices and maps retain their Go semantics. NULL differs from a
  non-null zero. Writer Has markers distinguish omission from supplied values
  and remain internal to the generated contract.
- `internal:"true"` hides a physical field from public output without making it
  transient. A logical non-DML field requires its explicit mapping policy.

## Regeneration and application customization

Generate through the v1 `datly transcribe get|post|put|patch` CLI or matching API.
Regeneration replaces generated files from current DQL/Go metadata, including
field names, type/nullability, tags, relations, presence and helper support.
Direct generated-file edits are overwritten and are the editor's responsibility.

Keep business logic and additional application fields in separate hook files or
explicitly linked Go contracts. Create-once lifecycle scaffolds and those linked
contracts remain application-owned. Changes to DQL fields can require updates to
application code that uses them. No `.datly-gen.json`, ownership flag or replacement
tracking sidecar is required.

A qualified `output_type` links an existing application-owned contract. When
that qualified name declares a generated destination, regeneration retains its
generated ownership from the type catalog. Discovering its emitted Go source
does not convert it into a linked contract or remove its generated definition.

A qualified, typed output holder selects an existing Go row graph unless its
exact local type is explicitly declared by SQL on the root output view and
has no authored Go type authority. That explicit SQL declaration can generate
the row on the first transcription and regenerate it as the schema evolves.
Qualification alone does not grant generated ownership. Existing linked and
borrowed references, authored Go types, and artifact protection remain authoritative.
Generated components retain their named `reflect.TypeFor` discovery anchors.

To select an existing Go row graph:

```sql
#import('rows', 'example.com/app/records')
#set($_ = $Data<[]*rows.Record>(output/view))
#set($_ = $Meta<*rows.Meta>(output/derived) /* SELECT COUNT(1) AS count FROM records */)
```

The response envelope and inputs can still be generated. The selected row types,
their nested relations, fields, tags and methods remain Go-owned. Transcription
retains their local SQL resource assets without requiring database discovery;
this proves Go shape authority, not current database schema compatibility. An
unqualified output row name continues to declare a generated shape. Select each
existing derived row explicitly too when it shares a source file with linked rows.

Linked Go row relations declared with `on` and `sql:"uri=..."` retain their SQL
files, including nested relations loaded through an independent `Current` view.
Transcription bundles those files automatically; no duplicate DQL relation is
needed. Keep each relative file beside the package that declares its containing
row, within the same project module. The row's Go tags and file bytes remain
unchanged. A missing local file or conflicting destination fails generation.
Namespace-qualified references retain their namespace; foreign namespace files
must be supplied separately. Unqualified files from another module and relation
assets inherited through Go aliases or named wrappers are outside this support.

### Qualified generated factory contracts

A local factory can use package-qualified names for SQL-generated contracts:

```sql
#package('example.com/app/records')

#import('records','example.com/app/records')

#setting($_ = $handler_factory('records.NewSave','Save'))
#setting($_ = $input_type('records.Input'))
#setting($_ = $output_type('records.Output'))

#define($_ = $Data<[]*records.Record>(body/data).Optional())

SELECT r.*, type(r,'records.Record') FROM records r
```

Aliases and full import-path qualifications resolve to the same package identity.
A qualification does not itself select Go ownership. The factory destination owns
new contracts and this SQL body graph; existing authored types and aliases remain
protected from replacement. Previously generated files can be regenerated only
under their existing component and configured file ownership. External authored
factory contracts retain their source-backed behavior.

The generated body must directly use a pointer or a slice of pointers to the SQL-owned root row;
codecs and alternate body-output types cannot replace that contract. Authored DQL
retains its qualification while internal generation uses local Go identifiers.
The generated component retains the native `reflect.TypeFor` anchor and typed
factory construction capability; no application registry is required.

An independent Current read can explicitly select that same generated body row:

```sql
#define($_ = $Current<[]*records.Record>(view/Current) /* SELECT r.* FROM records r WHERE r.ID = $ID */)
```

The body SQL owns the row, relations, methods and presence marker. Current keeps
its own SQL, filters and read identity; it neither emits another row declaration
nor expands the public body. Loaded Current rows have no request presence until
application setters mark it. A composing writer can pass the same row pointers
without converting them into a second DTO. Current columns must map to compatible
SQLX fields in the body; incompatible types, foreign package identities, conflicting
destinations and ambiguous mappings fail generation. Unknown physical types may
be provisional during discovery but cannot pass final generation unchecked.

Validate the generated shape **and the actual compiled vendor SQL**, then execute
it through the native reader/writer with realistic fixtures. A manually invented
aliased SQL query is not evidence of how the outer DQL configuration is lowered.

### Conditional SQL during static projection validation

Reader sources may use `#if`, `#elseif` and `#else` for structural alternatives,
including an optional `UNION ALL` branch. No-database projection validation
checks one representative SQL statement without invoking conditions, input
methods, or serializers. Unknown conditions select their first branch and a
predicate loop contributes one sample item. The representative must satisfy its
projection annotations. Authors must maintain compatible output columns across
runtime branches and can use bound discovery for a different source shape.
The authored source and embedded resources are retained for execution.

Analysis uses the SQL lexer for protected strings/comments and the Velty parser
for conditional syntax. Representative discovery is bounded to 32 nesting
levels and does not enumerate the cross-product of independent conditions.
Dedicated checks that establish common physical table or ordered runtime
identity still use bounded alternatives. Ordinary runtime template evaluation
uses the authored conditions and request values.

See `transcribe/column/testdata/conditional_union.sql` and
`TestConditionalUnionSQLite` for bound SQLite discovery and execution with and
without the archive branch, including duplicate-row and parameter preservation.
