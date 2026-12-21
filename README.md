# Datly 1.0

[![Go Reference](https://pkg.go.dev/badge/github.com/viant/datly.svg)](https://pkg.go.dev/github.com/viant/datly)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Go 1.25.8](https://img.shields.io/badge/Go-1.25.8-00ADD8.svg)](go.mod)
[![Platform v1](https://img.shields.io/badge/Platform-v1-blue.svg)](RELEASING.md)

**High-performance data APIs, graphs and workflows.**

Datly platform v1 is developed on [`main`](https://github.com/viant/datly/tree/main).
For legacy v0, see [`master`](https://github.com/viant/datly/tree/master) or pin
[`v0.40.0`](https://github.com/viant/datly/releases/tag/v0.40.0).
See the [migration guide](doc/legacy-to-v1-migration.md) and [release policy](RELEASING.md).

**Keep database schemas, generated code and API contracts aligned.** Datly's
schema-aware transcription turns DQL and database metadata into typed Go shapes,
resources and component contracts. Regenerate as projections and schemas evolve:
carry type/nullability changes forward, remove generator-owned fields no longer
projected, and preserve authored hooks and protected edits.

**One model, caller-specific API contracts.** Adapt field visibility, requiredness,
pricing choices and JSON representations to the caller and operation. Dynamic
contracts apply the selected policy to MCP/OpenAPI discovery and configured JSON
encoding/decoding, while your application keeps its linked Go types.
[Explore dynamic contracts](doc/dynamic-contract.md).

Datly is a programmable data application platform that connects databases,
business logic and delivery. Compose typed data graphs across databases,
orchestrate reads and mutations with scoped dependency injection, and expose
the same application contracts through HTTP APIs and MCP tools for AI agents.

Build rich relational views, transactional workflows and composable analytical
cubes. Extend their behavior with Go handlers, row-reading hooks,
typed mutation hooks and lifecycle finalizers. Inputs, authorization predicates,
validation and invocation capabilities flow through a shared execution model.

Datly's execution path combines compiled metadata, typed row processing and
native SQLX readers with configurable caching, dedicated cache warmup and
asynchronous jobs. Native timing records and optional OpenTelemetry export help
you measure the workloads you actually run.

From a single endpoint to a data-driven service spanning multiple databases,
Datly brings query execution, dependency injection, business workflows, analytics
and API delivery into one programmable platform.

**Start here:** [Programming model: DAO/service → components](doc/programming-model.md) · [DQL and grammar](doc/dql.md) · [Reader/writer hook flows](doc/hooks.md) · [Generated mutators](doc/generated-mutator.md) · [Dynamic contracts](doc/dynamic-contract.md) · [Errors and output](doc/errors-and-output.md) · [Transcription](doc/authoring.md) · [Security and internal calls](doc/security.md) · [All guides](doc/README.md)

## Dynamic contracts: adapt the API to the caller

Expose a different public contract for each role or operation without maintaining
separate DTOs, schema builders and JSON adapters. A `Contract` hook binds the state
needed for its decision—such as verified claims or an auth-context component—and
returns field-level adjustments. The selected contract drives both what clients
discover and how the configured codecs handle their JSON.

| Use case | Result |
| --- | --- |
| Keep commission private for a role | The effective schema and JSON response omit the property; effective JSON input ignores it |
| Offer role-specific pricing models | Publish the selected enum choices while preserving their stored codes |
| Accept readable names, retain numeric storage | Decode `{"pricingModel":"usage"}` into Go integer `10`; independently choose literal or ordinal response JSON |
| Describe sparse PATCH input | Make non-key fields optional while retaining authored primary-key requirements |

The hook can live on an input, output, domain/view type or nested composite.
Contracts compose through slices, maps and embeddings; enclosing policies have
final authority. Application storage stays linked, unchanged subtrees retain their
identity, and named variants reuse immutable metadata and separate codec plans.
Authorization decisions still run for each invocation.

This keeps field exposure, API discovery and JSON representation aligned. Business
authorization, record access and writer validation remain with their native owners.

[Feature and focused use cases](doc/dynamic-contract.md) ·
[Separate enum input/output examples](doc/dynamic-contract.md#use-case-accept-enum-input) ·
[Sparse PATCH and primary keys](doc/contract-operation.md) ·
[Field methods and resulting schemas](doc/contract-field-examples.md)

## From DAO/service layers to generated components

A conventional application coordinates controllers, services, DAOs, SQL and DTOs.
Datly makes the data contract and execution plan explicit, then generates the
selected component artifacts while keeping business behavior in Go and
scoped services.

**Conventional application**

```mermaid
sequenceDiagram
    participant API as HTTP controller
    participant Service as Application service
    participant DAO as DAO / repository
    participant DB as Database
    API->>Service: Map request and invoke business logic
    Service->>DAO: Request data or persist changes
    DAO->>DB: Execute SQL
    DB-->>DAO: Rows / write result
    DAO-->>Service: Map domain objects
    Service-->>API: Assemble response
```

**Datly component**

```mermaid
sequenceDiagram
    participant API as HTTP / MCP
    participant Component as Generated component
    participant Lifecycle as Application lifecycle
    participant DB as Configured databases
    Note over Component: Generated from DQL plus schema and/or Go types
    API->>Component: Bind typed input and scoped dependencies
    Component->>Lifecycle: Invoke callbacks for the selected operation
    Lifecycle-->>Component: Application behavior / validation
    Component->>DB: Execute the declared data graph
    DB-->>Component: Typed results / write outcome
    Component-->>API: Finalize and deliver output
```

The Datly diagram summarizes responsibilities; the reader and writer guides below
show the exact callback order for each operation.

| Concern | Conventional DAO/service application | Datly component model |
| --- | --- | --- |
| Data contract | SQL, DTOs and request mapping maintained across layers | DQL/schema/type authority drives typed generation and regeneration |
| Reads | DAO mapping plus service-side relationship assembly | Declared views, typed data graphs and per-view query controls |
| Writes | Application-managed comparison and persistence orchestration | Explicit generated mutation policy or custom Go orchestration |
| Business behavior | Services and callbacks | Reusable services, scoped DI and typed hooks at defined phases |
| Database changes | Manually reconcile query and DTO changes | Re-transcribe, inspect protected generated diffs, rebuild and publish |
| Delivery | Controller-specific endpoint integration | Shared component contract exposed through HTTP and MCP |
| Caller-specific representation | Separate DTOs, schema variants and serializer rules | Composable policies align caller-specific schemas with JSON encoding/decoding |

**Reader and writer generation are separate choices.** Datly does not automatically
put both into one generated struct. Share domain contracts where appropriate and
author each component for its own operation.

[Explore the programming model](doc/programming-model.md) ·
[Read the DQL grammar](doc/dql.md) ·
[See reader and writer execution flows](doc/hooks.md) ·
[Understand generated mutators and Has markers](doc/generated-mutator.md)

### Atomic writes, deletes, and invariants

Native writers queue inserts, updates, and explicitly requested deletes in the
invocation's shared transaction. Composed child writes retain the same transaction
owner; a failure rolls back a framework-owned transaction rather than committing
a partial graph. Caller-supplied transactions remain caller-owned. Omitting a child or
collection does not request deletion: use an explicit `delete_marker` and the
authorized Previous row's identity.

For optimistic concurrency, opt into `concurrency_token`. Updates and versioned
deletes compare the expected token with Previous, then include the token and
complete primary key in the mutation's SQL predicate. Exactly one row must match;
a stale token produces a typed conflict (HTTP 409). Application hooks or the
database must advance the token—Datly does not increment it automatically.

Use `invariant(view.column, 'GroupName')` when a sparse update must validate related
fields together, such as a start/end date pair. Known Previous values fill omitted
members for validation without marking them as client-supplied. Invariants do not
replace business validation, database constraints, or concurrency checks.

See [native mutation policies and concurrency tokens](doc/mutations.md#explicit-deletion-and-token-validation)
and [invariant backfill](doc/mutations.md#backfill-invariant-groups) for declarations
and execution details. These features are opt-in; migrating a writer does not
automatically enable version checks or invariant groups.

Use it to:

- **Turn database queries into useful API responses.** Return typed records,
  assembled child collections, and separate counts or bounds without writing a
  DAO and transport adapter for each endpoint.
- **Expose analytical views with controlled flexibility.** Declare dimensions,
  measures, filters and selection rules; compose bounded cube queries for
  comparisons such as current versus previous spend.
- **Keep write behavior explicit.** Combine sparse input, original identities,
  validation, sequencing, hooks and buffered DML in generated policies or custom
  handlers.
- **Reuse application contracts across HTTP and MCP.** Select public packages,
  keep dependencies private, and describe the same input/output types in API
  metadata.
- **Make operational choices deliberately.** Use native SQLX read caching,
  separately configured warmup queries, durable async services and native
  execution capture, with optional OpenTelemetry export.

**Release preparation on the local `v1` branch.** This checkout uses the canonical
`github.com/viant/datly` module and published `github.com/viant/xdatly` SDK
`v1.0.1-0.20261011023101-d5ce35689c9c`, with pinned native dependencies.
No Datly 1.0 release tag or published CLI version is claimed. The Go Reference
badge links to the public module index; it may show an earlier published version.
[Status](doc/status.md) records integrated behavior and remaining release gates,
including separate DQL destination and native dependency integration.

## Try a typed API locally

This SQLite demo builds a custom application with a reader, a writer, input
initialization and output finalization. `datly build` discovers components and
links their types and factories internally. Authors do not maintain registration
or import lists.

Prerequisites: this `v1` checkout, Go 1.25.8, a C compiler for SQLite, Python 3
and curl. Dependencies use the exact published versions in [go.mod](go.mod).
Run from `datly`:

```sh
export GOWORK=off
export GOTOOLCHAIN=go1.25.8
export DATLY_DEMO_DIR="$(python3 doc/examples/prepare-demo.py)"
go run ./cmd/datly init -dir "$DATLY_DEMO_DIR"
go -C "$DATLY_DEMO_DIR" list -mod=mod -deps ./... > /dev/null
go run ./cmd/datly build -dir "$DATLY_DEMO_DIR" -o bin/records
"$DATLY_DEMO_DIR/bin/records" run -conf "$DATLY_DEMO_DIR/config.json"
```

The [setup script](doc/examples/prepare-demo.py) copies the checked-in project
fixture to a new disposable directory, preserves exact dependency requirements
and maps the unpublished Datly main module to this checkout. Its `v0.0.0` main-module
requirement is a local-only placeholder paired with an explicit replacement,
not a downloadable version. The `go list` step resolves the application build
graph; Go may raise that placeholder to satisfy dependency requirements while
the explicit replacement continues to select this checkout. Configuration selects a package pattern for route
exposure; component discovery and linking remain build-owned.

Leave the server running. In another terminal:

```sh
curl --fail-with-body http://127.0.0.1:8080/records/1
curl --fail-with-body -H 'Content-Type: application/json' \
  -d '{"data":{"id":2,"name":"second"}}' http://127.0.0.1:8080/records
curl --fail-with-body http://127.0.0.1:8080/records/2
curl --fail-with-body http://127.0.0.1:8080/v1/api/meta/openapi
```

GET returns `rows` containing the seeded record and then the inserted record.
POST returns the record under `data` and `finalized: true`. Stop with Ctrl-C;
the printed demo directory retains the source, configuration and database.
The demo is an unauthenticated loopback application. Add your
[declared authorization policy](doc/security.md) before exposing business data.

Keep the source and resources available while running this executable: custom
builds are source-backed. Embedding selected assets does not make the entire
application a relocatable, source-free deployment. [Quickstart details](doc/quickstart.md)
and [project builds](doc/project-build.md) explain authoring and deployment.

The source baseline's integration acceptance covers real TCP reader/mutation
endpoints and add/remove package rebuilds for the custom-build fixture. Release
validation must repeat these paths against the selected published dependencies.

## Choose how to author

| Approach | Best fit | Start here |
| --- | --- | --- |
| Go shapes and tags | Existing domain types and compiled application hooks | [Readers](doc/readers.md), [custom handlers](doc/custom-handlers.md) |
| DQL with imported Go types | SQL-centered authoring with reusable named contracts | [Source and generation](doc/authoring.md) |
| DQL with generated shapes and Go handlers | A declared query or write graph that should produce typed artifacts | [Generation](doc/authoring.md), [mutations](doc/mutations.md) |
| Embedded application manager | Application-owned service wiring and atomic reload | [Architecture](doc/architecture.md), [configuration](doc/configuration.md) |

A complete DQL reader explicitly declares its package, input/output type names,
a named typed `output/view` holder and the root row `type(...)`. The holder
binds the root result to the response field; global `case_format('lc')` gives
the envelope and nested fields lowerCamel names. Naming an output type alone
does not define that shape. See the
[complete Records reader](doc/authoring.md#a-small-dql-reader) and
[Orders reader with JSON output](doc/programming-model.md#dql-describes-the-data-operation).

A component has typed input/output contracts and registered behavior. A view is
one query-shaped dataset; relations connect datasets. A DerivedView computes
another output from a parent query, while SelfReference describes an entity
tree. [Learn the model](doc/architecture.md).

## Guides

| Build an API | Operate and integrate |
| --- | --- |
| [Quickstart](doc/quickstart.md) | [Configuration and linked CLI](doc/configuration.md) |
| [DQL, types, Go generation and regeneration](doc/authoring.md) | [AFS/Aerospike caching and warmup](doc/cache-and-warmup.md) |
| [Readers, relations, projections and hooks](doc/readers.md) | [Async jobs, storage events and completion](doc/async.md) |
| [Cubes, reports and composition](doc/reports.md) | [Native observability and optional OTel](doc/observability.md) |
| [Mutations, validation, IDs and foreign keys](doc/mutations.md) | [HTTP and MCP](doc/protocols.md) |
| [JWT inputs and authorization predicates](doc/security.md) | [OpenAPI and documentation resources](doc/api-documentation.md) |
| [Custom handlers, bytes and finalizers](doc/custom-handlers.md) | [Static content](doc/static-content.md) |
| [Feature-to-skill coverage checklist](doc/feature-skill-coverage.md) | [Implementation status](doc/status.md) |

The [documentation index](doc/README.md) includes reading paths. The
[status and evidence guide](doc/status.md) explains what each example proves
and which requested features still need implementation or integration.

## Develop with Datly

The [authoring skills](doc/authoring-skills.md) provide focused reader, writer
and custom-component workflows, with grammar, examples and acceptance references.
They describe both current behavior and requested contracts; pending capabilities
must be checked against the connected build.

Public authoring contracts belong to the matching `xdatly` SDK. Datly reuses
Bindly for binding, `viant/x` for canonical type mechanics, and SQLX for typed
reads, native caches and database primitives. Original Datly is the behavior and
service-boundary reference; the 1.0 implementation separates immutable metadata
from invocation state. [Architecture and ownership](doc/architecture.md) explains
these boundaries.

For contribution scope and quality rules, read [CONTRIBUTING.md](CONTRIBUTING.md).
Review and release evidence is maintained separately from these product guides.

## Optional discovery exclusions

Place a `.goignore` beside your module's `go.mod` to exclude paths from authoring
discovery before directories are traversed. Without this file, discovery is unchanged.

```text
# Paths are relative to this module root.
e2e/logs
reviews
```

Each entry is a literal file or directory path; directories exclude their descendants.
Blank lines and full-line `#` comments are allowed. Globs and negation are not
supported. Absolute paths and paths escaping the module are rejected. Each workspace
module uses its own file. This affects Datly discovery through `viant/x`, not Go's
compiler or dependency loading: do not exclude sources you intend to transcribe.

## License and notices

Datly is licensed under the [Apache License 2.0](LICENSE). Preserve [NOTICE](NOTICE)
and the attribution files described in [third-party notices](THIRD_PARTY_NOTICES.md)
when redistributing source, binaries or generated authoring bundles. The separate
xdatly SDK and native dependencies retain their own licenses.

## Credits and Acknowledgements

**Library Authors:**

- Kamil Larysz
- Adrian Witas
