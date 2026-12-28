package column

import (
	"context"
	"database/sql"
	"fmt"
	"github.com/viant/datly/constant"
	"github.com/viant/datly/internal/sqlanalysis"
	"github.com/viant/tagly/tags"
	"io/fs"
	"reflect"
	"strconv"
	"strings"

	"github.com/viant/datly/exec"
	"github.com/viant/datly/internal/txread"
	"github.com/viant/datly/spec"
	dsql "github.com/viant/datly/sql"
	sqlbuilder "github.com/viant/datly/sql/builder"
	sqltemplate "github.com/viant/datly/sql/template"
	"github.com/viant/datly/typecatalog"
	"github.com/viant/sqlparser"
	"github.com/viant/sqlparser/expr"
	"github.com/viant/sqlparser/node"
	"github.com/viant/sqlparser/query"
	sqltext "github.com/viant/sqlparser/source"
	"github.com/viant/sqlx"
	"github.com/viant/sqlx/io"
	"github.com/viant/sqlx/io/config"
	"github.com/viant/sqlx/metadata/info"
	"github.com/viant/sqlx/metadata/sink"
)

// DBResolver resolves one configured connector for compile-time discovery.
type DBResolver interface {
	ResolveDB(context.Context, string) (*sql.DB, error)
}

// Connections is a static connector set suitable for command composition and
// tests. Production composition may supply its own DBResolver.
type Connections map[string]*sql.DB

func (c Connections) ResolveDB(_ context.Context, name string) (*sql.DB, error) {
	db := c[strings.TrimSpace(name)]
	if db == nil {
		return nil, fmt.Errorf("transcribe column: connector %q was not found", name)
	}
	return db, nil
}

// Refiner enriches canonical views with SQLX-discovered scalar columns.
type Refiner struct {
	resolver DBResolver
}

// TemplateInput is the compile-time contract used to evaluate parameterized
// SQL before SQLX column discovery. It contains no request or runtime session.
type TemplateInput struct {
	Const             *constant.Values
	Value             reflect.Value
	Variables         []sqltemplate.Variable
	ParameterResolver sqlx.ParameterResolver
	Predicate         exec.PredicateEvaluator
}

type expandedQuery struct {
	SQL  string
	Args []any
}

func New(resolver DBResolver) *Refiner {
	return &Refiner{resolver: resolver}
}

func (r *Refiner) Refine(ctx context.Context, component *spec.Component, resources fs.FS, input *TemplateInput) error {
	compilation := r.BeginCompilation()
	if err := compilation.RefineRoot(ctx, component, resources, input); err != nil {
		return err
	}
	return compilation.RefineViews(ctx, component, resources, input)
}

// RefineRoot discovers a root relation tree with fresh metadata state. Use
// BeginCompilation to share metadata with a subsequent RefineViews call.
func (r *Refiner) RefineRoot(ctx context.Context, component *spec.Component, resources fs.FS, input *TemplateInput) error {
	return r.BeginCompilation().RefineRoot(ctx, component, resources, input)
}

// RefineViews discovers independent views with fresh metadata state.
func (r *Refiner) RefineViews(ctx context.Context, component *spec.Component, resources fs.FS, input *TemplateInput) error {
	return r.BeginCompilation().RefineViews(ctx, component, resources, input)
}

// RefineRoot discovers the root relation tree before generated input contracts
// are rebuilt for parameterized independent views.
func (r *Compilation) RefineRoot(ctx context.Context, component *spec.Component, resources fs.FS, input *TemplateInput) error {
	if r == nil || r.refiner == nil || r.refiner.resolver == nil {
		return fmt.Errorf("transcribe column: DB resolver is required")
	}
	if component == nil {
		return fmt.Errorf("transcribe column: component is required")
	}
	connector := ""
	if component.Settings != nil {
		connector = strings.TrimSpace(component.Settings.DefaultConnector)
	}
	staged := TemplateInput{}
	if input != nil {
		staged = *input
	}
	var err error
	staged.Const, err = staged.Const.For(component)
	if err != nil {
		return err
	}
	if !staged.Value.IsValid() && !staged.Const.Empty() {
		staged.Value = reflect.ValueOf(struct{}{})
	}
	input = &staged
	if err := r.captureIdentifierOrigins(component, resources, input); err != nil {
		return err
	}
	visited := map[*spec.View]bool{}
	return r.refineView(ctx, component, component.RootView, connector, resources, input, nil, nil, visited)
}

// RefineViews discovers independent view trees against the rebuilt typed input.
func (r *Compilation) RefineViews(ctx context.Context, component *spec.Component, resources fs.FS, input *TemplateInput) error {
	if r == nil || r.refiner == nil || r.refiner.resolver == nil {
		return fmt.Errorf("transcribe column: DB resolver is required")
	}
	if component == nil {
		return fmt.Errorf("transcribe column: component is required")
	}
	connector := ""
	if component.Settings != nil {
		connector = strings.TrimSpace(component.Settings.DefaultConnector)
	}
	staged := TemplateInput{}
	if input != nil {
		staged = *input
	}
	var err error
	staged.Const, err = staged.Const.For(component)
	if err != nil {
		return err
	}
	if !staged.Value.IsValid() && !staged.Const.Empty() {
		staged.Value = reflect.ValueOf(struct{}{})
	}
	input = &staged
	if err := r.captureIdentifierOrigins(component, resources, input); err != nil {
		return err
	}
	visited := map[*spec.View]bool{}
	for _, view := range component.Views {
		if err := r.refineView(ctx, component, view, connector, resources, input, nil, nil, visited); err != nil {
			return err
		}
	}
	return nil
}

func (r *Compilation) refineView(ctx context.Context, component *spec.Component, view *spec.View, inheritedConnector string, resources fs.FS, input *TemplateInput, parent *expandedQuery, parentAliases []string, visited map[*spec.View]bool) error {
	if view == nil || visited[view] {
		return nil
	}
	visited[view] = true
	connector := inheritedConnector
	if view.Source != nil && view.Source.Bindings != nil && strings.TrimSpace(view.Source.Bindings.Connector) != "" {
		connector = strings.TrimSpace(view.Source.Bindings.Connector)
	}
	var query *expandedQuery
	if view.Source != nil {
		var err error
		query, err = r.discover(ctx, view, connector, resources, input, parent, parentAliases)
		if err != nil {
			componentName := firstValue(component.Name, component.Key.Name)
			if connector != "" {
				return fmt.Errorf("transcribe column: component %q, view %q, connector %q: %w", componentName, view.CanonicalName(), connector, err)
			}
			return fmt.Errorf("transcribe column: component %q, view %q: %w", componentName, view.CanonicalName(), err)
		}
	}
	aliases := templateAliases(view)
	if view == component.RootView {
		aliases = appendAlias(aliases, component.Name)
	}
	for _, relation := range view.Relations {
		if relation == nil {
			continue
		}
		if err := r.refineView(ctx, component, relation.View, connector, resources, input, query, aliases, visited); err != nil {
			return err
		}
	}
	return nil
}

func (r *Compilation) discover(ctx context.Context, view *spec.View, connector string, resources fs.FS, input *TemplateInput, parent *expandedQuery, parentAliases []string) (*expandedQuery, error) {
	if err := validateColumns("canonical", view.Columns); err != nil {
		return nil, err
	}
	source := view.Source.Clone()
	if input != nil {
		resources = input.Const.Resources(resources)
	}
	if err := dsql.ResolveSource(view.Name, source, resources); err != nil {
		return nil, err
	}
	authoredSource := source.Clone()
	dynamicTable := r.identifiers[view].dynamic
	if strings.TrimSpace(source.SQL) == "" && strings.TrimSpace(source.Table) == "" {
		return &expandedQuery{}, nil
	}
	if strings.TrimSpace(connector) == "" {
		return nil, fmt.Errorf("connector is required")
	}
	if input != nil {
		validationSQL, validationErr := schemaDiscoverySQL(source.SQL)
		if validationErr != nil {
			return nil, validationErr
		}
		names := append([]string(nil), parentAliases...)
		for _, variable := range input.Variables {
			names = append(names, variable.Name)
		}
		renderer := sqltemplate.ConstantRenderer{Values: input.Const, Variables: names}
		if err := renderer.Validate(validationSQL); err != nil {
			return nil, err
		}
		if err := renderer.Validate("SELECT * FROM " + source.Table); err != nil {
			return nil, err
		}
	}
	db, err := r.refiner.resolver.ResolveDB(ctx, connector)
	if err != nil {
		return nil, err
	}
	if db == nil {
		return nil, fmt.Errorf("connector %q returned a nil DB", connector)
	}
	tx, err := exec.InvocationTransaction(ctx, db)
	if err != nil {
		return nil, err
	}
	release, err := txread.Acquire(ctx, tx)
	if err != nil {
		return nil, err
	}
	defer release()
	product, err := r.metadata.product(ctx, db)
	if err != nil {
		return nil, err
	}
	txOptions, err := discoveryTransactionOptions(ctx, db)
	if err != nil {
		return nil, err
	}
	dialect, err := config.Dialect(ctx, db, append(txOptions, product)...)
	if err != nil {
		return nil, fmt.Errorf("resolve SQL dialect: %w", err)
	}
	if input != nil {
		source.Table, err = (sqltemplate.ConstantRenderer{Values: input.Const, Product: product.Name}).Identifier(source.Table)
		if err != nil {
			return nil, err
		}
	}
	evaluationSource := source.Clone()
	evaluationSource.SQL, err = schemaDiscoverySQL(evaluationSource.SQL)
	if err != nil {
		return nil, err
	}
	evaluated, err := evaluateSource(ctx, evaluationSource, dialect, input, parent, parentAliases)
	if err != nil {
		return nil, fmt.Errorf("evaluate schema-discovery source: %w", err)
	}
	source.SQL = evaluated.SQL
	source.SQL, err = schemaDiscoverySQL(source.SQL)
	if err != nil {
		return nil, err
	}
	// Resource expansion can reveal a parenthesized physical FROM source that
	// was opaque when the outer graph was parsed. Preserve that explicit
	// read-only authority before lineage inference inspects joined columns.
	if strings.TrimSpace(source.Table) == "" {
		if table := explicitAuxiliarySource(evaluated.SQL); table != "" {
			source.Table = table
			authored, err := authoredDiscoveryTable(authoredSource, input, true)
			if err != nil {
				return nil, err
			}
			if !dynamicTable {
				view.Source.Table, view.Source.TableInferred = authored, true
			}
			view.Auxiliary = true
		}
	}
	if strings.TrimSpace(source.Table) == "" {
		if table := directSourceTable(evaluated.SQL); table != "" {
			source.Table = table
			// Resource-backed and inline SQL have identical table authority once
			// the evaluated query proves one direct physical source. Persist that
			// fact for writer planning; readers do not depend on it.
			// Keep the authored identifier when expansion revealed an instance
			// constant. The evaluated table is only the discovery DB target.
			authoredTable, err := authoredDiscoveryTable(authoredSource, input, false)
			if err != nil {
				return nil, err
			}
			if !dynamicTable {
				view.Source.Table, view.Source.TableInferred = authoredTable, true
			}
		}
	}
	// Metadata reads follow the table actually selected by the evaluated query.
	// This also handles existing $Unsafe table constants without reversing or
	// overwriting their authored SQL or canonical table metadata.
	if source.Table != "" {
		if parsed, parseErr := sqlparser.ParseQuery(evaluated.SQL); parseErr == nil && parsed != nil && len(parsed.WithSelects) == 0 && parsed.Union == nil {
			if table, _, tableErr := sqlparser.SourceTable(parsed.From.X); tableErr == nil && table != "" {
				source.Table = table
			}
		}
	}
	var constraints map[string]tableConstraint
	// SQLX metadata takes the decoded table name, while executable SQL keeps
	// its identifier delimiters. Let SQLParser distinguish one quoted name
	// from a qualified path instead of passing quotes as part of the name.
	if parts, parseErr := sqlparser.TableIdentifierParts(source.Table); parseErr == nil && len(parts) == 1 {
		source.Table = parts[0]
	}
	if table := strings.TrimSpace(source.Table); !dynamicTable && table != "" && !strings.Contains(table, "$") {
		constraints, err = r.metadata.loadTableConstraints(ctx, db, table)
		if err != nil {
			return nil, err
		}
		beforeIdentity := authoredSource.SQL
		if !strings.Contains(authoredSource.SQL, "${predicate.") {
			if err := retainNamedIdentity(view, authoredSource, constraints); err != nil {
				return nil, fmt.Errorf("retain named identity: %w", err)
			}
		}
		if authoredSource.SQL != beforeIdentity {
			// Identity augmentation owns authored SQL. Re-evaluate its changed copy;
			// never feed expanded SQL back into the source-persistence owner.
			recheckSource := authoredSource.Clone()
			recheckSource.SQL, err = schemaDiscoverySQL(recheckSource.SQL)
			if err != nil {
				return nil, err
			}
			evaluated, err = evaluateSource(ctx, recheckSource, dialect, input, parent, parentAliases)
			if err != nil {
				return nil, fmt.Errorf("re-evaluate named identity source: %w", err)
			}
			source.SQL = evaluated.SQL
		}
	}
	query, err := discoveryQuery(source)
	if err != nil {
		return nil, fmt.Errorf("build schema-discovery query: %w", err)
	}
	if strings.TrimSpace(query) == "" {
		return evaluated, nil
	}
	discoveryView := *view
	discoveryView.Columns = append(append([]*spec.Column(nil), view.Columns...), r.hidden[view]...)
	resultView := sqlResultView(&discoveryView)
	// Excluded maps need no SQL result, but a projected placeholder must still
	// merge into its authored field instead of creating a second inferred one.
	identities, err := resolveResultSources(discoveryView.Columns, source)
	if err != nil {
		return nil, err
	}
	detected, err := r.refiner.detectColumnsWithSources(ctx, db, resultView, identities, query, evaluated.Args...)
	if err != nil {
		return nil, newDiscoveryError(view.CanonicalName(), query, err)
	}
	columns, err := canonicalColumns(detected, view.Groupable != nil && *view.Groupable)
	if err != nil {
		return nil, err
	}
	if view.Groupable != nil && *view.Groupable {
		applyDiscoveredProjectionRoles(columns, evaluated.SQL)
	}
	projected := make([]string, 0, len(columns))
	for _, column := range columns {
		projected = append(projected, column.Name)
	}
	if err := validateResultAnnotations(resultView, projected, identities); err != nil {
		return nil, err
	}
	if err := identities.validateResults(resultView.Columns, projected); err != nil {
		return nil, err
	}
	// Discovery uses the resolved authoredSource, including embedded resources,
	// for metadata only. Preserve original SQL, embed references and predicates
	// even when the local parser cannot enumerate a wildcard's outputs.
	// Persisting a projection quoted with the discovery connector's dialect
	// would make portable resources depend on the schema fixture. Runtime
	// selector lowering uses the actual execution dialect instead.
	hiddenResults := map[string]bool{}
	for _, column := range r.hidden[view] {
		hiddenResults[normalizedName(identities[column])] = true
	}
	public := columns[:0]
	for _, column := range columns {
		if !hiddenResults[normalizedName(column.Name)] {
			public = append(public, column)
		}
	}
	view.Columns = mergeColumnsWithSources(view.Columns, public, identities)
	if table := strings.TrimSpace(source.Table); !dynamicTable && table != "" && !strings.Contains(table, "$") {
		lineage, err := directProjectionLineage(source)
		if err != nil {
			return nil, fmt.Errorf("resolve table projection lineage: %w", err)
		}
		constraints, err = r.preserveConstraintTargets(view, constraints, lineage, product.Name)
		if err != nil {
			return nil, err
		}
		applyTableConstraints(view.Columns, constraints, lineage, view.Source.Table)
	}
	return evaluated, nil
}

// schemaDiscoverySQL prepares a private metadata copy by removing unresolved
// predicate expansions and runtime pagination markers before evaluation and
// lineage inference. The original view source retains authored SQL.
func schemaDiscoverySQL(SQL string) (string, error) {
	const prefix = "${predicate."
	// Prepare a private metadata copy before evaluation and lineage inference.
	// Runtime pagination has no window during discovery; authored SQL is retained.
	result, err := sqlbuilder.NewBuilder().ProjectionSource(SQL)
	if err != nil {
		return "", err
	}
	result = sqltext.Token("$PAGINATION").ReplaceAll(result, "")
	for {
		start := strings.Index(result, prefix)
		if start < 0 {
			return sqlanalysis.DiscoveryPredicates(result)
		}
		end := strings.IndexByte(result[start+len(prefix):], '}')
		if end < 0 {
			return "", fmt.Errorf("unterminated predicate expression in schema discovery SQL")
		}
		end += start + len(prefix)
		result = result[:start] + result[end+1:]
	}
}

// explicitAuxiliarySource follows only the primary FROM chain. Joined tables
// and converging UNION lineage cannot declare an auxiliary owner.
func explicitAuxiliarySource(SQL string) string {
	for {
		parsed, err := parseProjectionAnalysis(strings.TrimSpace(SQL))
		if err != nil || parsed == nil || parsed.Union != nil || len(parsed.WithSelects) != 0 {
			return ""
		}
		if table, auxiliary, err := sqlparser.SourceTable(parsed.From.X); err != nil || table != "" {
			if err == nil && auxiliary {
				return table
			}
			return ""
		}
		var nested string
		switch source := parsed.From.X.(type) {
		case *query.Select:
			nested = sqlparser.Stringify(source)
		case *expr.Raw:
			nested = source.Raw
		case *expr.Parenthesis:
			nested = source.Raw
		default:
			return ""
		}
		nested = strings.TrimSpace(nested)
		if len(nested) >= 2 && nested[0] == '(' && nested[len(nested)-1] == ')' {
			nested = strings.TrimSpace(nested[1 : len(nested)-1])
		}
		if nested == "" || nested == strings.TrimSpace(SQL) {
			return ""
		}
		SQL = nested
	}
}

func directSourceTable(SQL string) string {
	parsed, err := parseProjectionAnalysis(strings.TrimSpace(SQL))
	if err != nil {
		return ""
	}
	return directSourceTableFromQuery(parsed)
}

func directSourceTableFromQuery(parsed *query.Select) string {
	if parsed == nil {
		return ""
	}
	// A set operation, including one nested inside a derived source, does not
	// establish one explicit physical table. Lineage can legitimately converge
	// on the same table across branches, but that is insufficient writer or
	// metadata-lookup authority.
	hasUnion := false
	var visit func(node.Node) bool
	visit = func(current node.Node) bool {
		// Tuple expressions are native node lists. Older Traverse versions
		// delegate them to the visitor but cannot descend into the container.
		if children, ok := current.([]node.Node); ok {
			for _, child := range children {
				sqlparser.Traverse(child, visit)
			}
			return false
		}
		// Traverse's legacy Raw handling visits text rather than its parsed
		// source. Keep derived SELECTs in the same conservative UNION guard.
		if raw, ok := current.(*expr.Raw); ok {
			if raw.X != nil {
				sqlparser.Traverse(raw.X, visit)
			}
			return false
		}
		if selection, ok := current.(*query.Select); ok && selection.Union != nil {
			hasUnion = true
			return false
		}
		return true
	}
	sqlparser.Traverse(parsed, visit)
	if hasUnion {
		return ""
	}
	lineage := sqlparser.Lineage{Query: parsed}
	if table := strings.TrimSpace(lineage.RootTable()); table != "" {
		return table
	}
	// A derived source has no direct root, but the parser can still prove that
	// every exposed direct column originates from one physical table.
	table := ""
	for _, origin := range lineage.Columns() {
		candidate := strings.TrimSpace(origin.Table)
		if candidate == "" {
			continue
		}
		if table != "" && !strings.EqualFold(table, candidate) {
			return ""
		}
		table = candidate
	}
	if table != "" {
		return table
	}
	// TableName follows the primary FROM through derived tables. Check the
	// same lexical path: an embedded query can introduce a CTE below the
	// outer SELECT, while an unrelated JOIN cannot shadow its source.
	candidate := strings.TrimSpace(sqlparser.TableName(parsed))
	for scope := parsed; scope != nil && candidate != ""; {
		for _, with := range scope.WithSelects {
			if with != nil && strings.EqualFold(strings.TrimSpace(with.Alias), candidate) {
				return ""
			}
		}
		source := scope.From.X
		switch nested := source.(type) {
		case *expr.Raw:
			source = nested.X
		case *expr.Parenthesis:
			source = nested.X
		}
		scope, _ = source.(*query.Select)
	}
	return candidate
}

func evaluateSource(ctx context.Context, source *spec.ViewSource, dialect *info.Dialect, input *TemplateInput, parent *expandedQuery, parentAliases []string) (*expandedQuery, error) {
	if source == nil {
		return &expandedQuery{}, nil
	}
	sqlText := strings.TrimSpace(source.SQL)
	if sqlText == "" && strings.TrimSpace(source.Table) != "" {
		sqlText = "SELECT * FROM " + strings.TrimSpace(source.Table)
	}
	if sqlText == "" {
		return &expandedQuery{}, nil
	}
	var (
		value     reflect.Value
		variables []sqltemplate.Variable
		resolver  sqlx.ParameterResolver
		predicate exec.PredicateEvaluator
	)
	if input != nil {
		value = input.Value
		variables = input.Variables
		resolver = input.ParameterResolver
		predicate = input.Predicate
	}
	var inputType reflect.Type
	if value.IsValid() {
		inputType = value.Type()
	}
	for inputType != nil && inputType.Kind() == reflect.Pointer {
		inputType = inputType.Elem()
	}
	program, err := (sqltemplate.Compiler{
		Const: func() *constant.Values {
			if input != nil {
				return input.Const
			}
			return nil
		}(),
		Source: sqlText, InputType: inputType, Variables: variables,
		NonWindowAliases: parentAliases, Predicate: predicate,
	}).Compile()
	if err != nil {
		return nil, err
	}
	positional := []any(nil)
	if program != nil {
		if !value.IsValid() {
			return nil, fmt.Errorf("SQL template requires a compile-time input contract")
		}
		// Discovery needs representative paging values, not the runtime's
		// zero-value (unbounded) selector. Summary expressions may divide by
		// $View.Limit even when the metadata query returns no rows.
		viewInput := sqltemplate.ViewInput{Dialect: dialect, ExcludeParent: true, Limit: 1, Page: 1}
		if parent != nil {
			viewInput.NonWindowSQL = parent.SQL
			viewInput.NonWindowArgs = append([]any(nil), parent.Args...)
		}
		result, err := program.Evaluate(ctx, sqltemplate.Invocation{Input: value, View: viewInput})
		if err != nil {
			return nil, err
		}
		sqlText = result.SQL
		positional = result.Args
	}
	binder := sqlx.NewParameterBinder(resolver, positional...)
	boundSQL, args, err := binder.Bind(sqlText)
	if err != nil {
		return nil, fmt.Errorf("bind discovery SQL: %w", err)
	}
	if err = binder.Complete(); err != nil {
		return nil, fmt.Errorf("bind discovery SQL: %w", err)
	}
	return &expandedQuery{SQL: boundSQL, Args: args}, nil
}

func templateAliases(view *spec.View) []string {
	if view == nil {
		return nil
	}
	result := appendAlias(nil, view.Name)
	return appendAlias(result, view.Key.Name)
}

func appendAlias(aliases []string, candidate string) []string {
	candidate = strings.TrimSpace(candidate)
	if candidate == "" {
		return aliases
	}
	for _, alias := range aliases {
		if alias == candidate {
			return aliases
		}
	}
	return append(aliases, candidate)
}

func canonicalColumns(source []*sink.Column, groupable bool) ([]*spec.Column, error) {
	result := make([]*spec.Column, 0, len(source))
	for _, item := range source {
		if item == nil {
			continue
		}
		name := strings.TrimSpace(item.Name)
		if name == "" {
			return nil, fmt.Errorf("discovered column name is required")
		}
		columnType := io.NormalizeColumnType(item.ScanType(), discoveredScalarType(item.Type))
		typeRef, nullable := canonicalType(columnType, item.IsNullable())
		columnGroupable := groupable
		result = append(result, &spec.Column{
			Name: name, Source: name, DatabaseType: strings.TrimSpace(item.Type),
			Type: typeRef, Nullable: nullable, Groupable: &columnGroupable,
		})
	}
	if err := validateColumns("discovered", result); err != nil {
		return nil, err
	}
	return result, nil
}

func canonicalType(source reflect.Type, nullable bool) (spec.TypeRef, bool) {
	for source != nil && source.Kind() == reflect.Ptr {
		nullable = true
		source = source.Elem()
	}
	if source == nil || source.Kind() == reflect.Interface {
		return spec.TypeRef{Name: "any"}, nullable
	}
	if source.Name() != "" {
		return spec.TypeRef{Package: source.PkgPath(), Name: source.Name()}, nullable
	}
	return spec.TypeRef{Name: source.String()}, nullable
}

func mergeColumns(base, discovered []*spec.Column) []*spec.Column {
	// Callers without SQL provenance can only use Source (or a truly sourceless
	// Name). Production discovery supplies its resolved vendor identity plan.
	identities := make(resultSourceIdentity, len(base))
	for _, column := range base {
		if column == nil {
			continue
		}
		identities[column] = column.Source
		if strings.TrimSpace(column.Source) == "" && !column.NameInferred {
			identities[column] = column.Name
		}
	}
	return mergeColumnsWithSources(base, discovered, identities)
}

func mergeColumnsWithSources(base, discovered []*spec.Column, identities resultSourceIdentity) []*spec.Column {
	if len(base) == 0 {
		return discovered
	}
	byName := map[string]*spec.Column{}
	for _, column := range discovered {
		if column != nil {
			byName[strings.ToLower(strings.TrimSpace(column.Name))] = column
		}
	}
	result := make([]*spec.Column, 0, len(base)+len(discovered))
	deferred := map[string]*spec.Column{}
	for _, column := range base {
		if column == nil {
			continue
		}
		cloned := column.Clone()
		// DQL tag roles are authored metadata, not connector-discovered defaults.
		// An explicit canonical flag takes precedence when both are present.
		if cloned.Groupable == nil {
			if tag := tags.NewTags(strings.ReplaceAll(strings.TrimSpace(cloned.Tag), `\"`, `"`)).Lookup("groupable"); tag != nil {
				value := strings.TrimSpace(string(tag.Values))
				if strings.EqualFold(value, "true") || strings.EqualFold(value, "false") {
					groupable := strings.EqualFold(value, "true")
					cloned.Groupable = &groupable
				}
			}
		}
		key := normalizedName(identities[column])
		fresh := byName[key]
		if fresh != nil {
			cloned.Source = firstValue(cloned.Source, fresh.Source)
			cloned.DatabaseType = firstValue(fresh.DatabaseType, cloned.DatabaseType)
			if cloned.Type.IsZero() {
				cloned.Type = fresh.Type
			}
			cloned.Nullable = fresh.Nullable
			cloned.NotNull = fresh.NotNull
			if cloned.Groupable == nil && fresh.Groupable != nil {
				value := *fresh.Groupable
				cloned.Groupable = &value
			}
			cloned.PrimaryKey = cloned.PrimaryKey || fresh.PrimaryKey
			cloned.AutoIncrement = cloned.AutoIncrement || fresh.AutoIncrement
			cloned.Unique = cloned.Unique || fresh.Unique
			if cloned.Default == nil && fresh.Default != nil {
				value := *fresh.Default
				cloned.Default = &value
			}
			delete(byName, key)
		}
		if cloned.AnnotationOnly && fresh != nil {
			// An annotation creates metadata, not an explicit projection position.
			cloned.AnnotationOnly = false
			deferred[key] = cloned
			continue
		}
		result = append(result, cloned)
	}
	for _, column := range discovered {
		if column == nil {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(column.Name))
		if annotation := deferred[key]; annotation != nil {
			result = append(result, annotation)
			delete(deferred, key)
			continue
		}
		if byName[key] == nil {
			continue
		}
		result = append(result, column)
		delete(byName, key)
	}
	return result
}

func validateColumns(origin string, columns []*spec.Column) error {
	seenNames := map[string][]*spec.Column{}
	seenFields := map[string]string{}
	for _, column := range columns {
		if column == nil {
			continue
		}
		name := strings.TrimSpace(column.Name)
		if name == "" {
			return fmt.Errorf("%s column name is required", origin)
		}
		key := strings.ToLower(name)
		for _, previous := range seenNames[key] {
			// Linked row names are exact Go identifiers. Distinct original fields
			// may differ only in case when their SQL result mappings are distinct.
			// Authored SQL aliases retain case-insensitive uniqueness.
			if !column.NameInferred || !previous.NameInferred || previous.Name == name ||
				normalizedName(column.Source) == "" || normalizedName(previous.Source) == "" ||
				normalizedName(column.Source) == normalizedName(previous.Source) {
				return fmt.Errorf("%s columns %q and %q are ambiguous", origin, previous.Name, name)
			}
		}
		seenNames[key] = append(seenNames[key], column)
		fieldName := typecatalog.FieldName(name)
		if column.NameInferred {
			fieldName = typecatalog.ExportedFieldName(name)
		}
		if fieldName == "" {
			return fmt.Errorf("%s column %q has no canonical Go field name", origin, name)
		}
		if previous := seenFields[fieldName]; previous != "" {
			return fmt.Errorf("%s columns %q and %q map to Go field %q", origin, previous, name, fieldName)
		}
		seenFields[fieldName] = name
	}
	return nil
}

func firstValue(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

// Fresh discovery defaults follow evaluated SQL, without typed view fallback.
// Opaque SQL or ambiguous/unmatched identities retain canonicalColumns defaults.
func applyDiscoveredProjectionRoles(columns []*spec.Column, sql string) {
	fields, err := (dsql.CacheProjection{SQL: sql}).Fields()
	if err != nil {
		return
	}
	roles, counts := map[string]bool{}, map[string]int{}
	for _, field := range fields {
		key := normalizedName(field.Name)
		counts[key]++
		if field.MeasureKey != "" {
			roles[key] = false
		} else if field.DimensionKey != "" {
			roles[key] = true
		}
	}
	results := map[string]int{}
	for _, column := range columns {
		if column != nil {
			results[normalizedName(column.Name)]++
		}
	}
	for _, column := range columns {
		if column == nil {
			continue
		}
		key := normalizedName(column.Name)
		if role, ok := roles[key]; ok && counts[key] == 1 && results[key] == 1 {
			column.Groupable = &role
		}
	}
}

// Some drivers retain declared character lengths even when ScanType is absent
// for an empty result. Keep the full declaration in DatabaseType; normalize only
// recognized scalar character declarations for Go type inference.
func discoveredScalarType(declaration string) string {
	base, size, found := strings.Cut(strings.TrimSpace(declaration), "(")
	if !found || !strings.HasSuffix(size, ")") {
		return declaration
	}
	base = strings.ToUpper(strings.TrimSpace(base))
	switch base {
	case "VARCHAR", "CHAR", "NVARCHAR", "NCHAR":
	default:
		return declaration
	}
	length, err := strconv.Atoi(strings.TrimSpace(strings.TrimSuffix(size, ")")))
	if err != nil || length <= 0 {
		return declaration
	}
	return base
}
