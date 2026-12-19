package reader

import (
	"context"
	"errors"
	"fmt"
	"github.com/viant/datly/internal/predicatereplay"
	"github.com/viant/datly/internal/readfailure"
	"github.com/viant/xdatly/handler/runtimecache"
	xreader "github.com/viant/xdatly/reader"
	"reflect"
	"strings"
	"unsafe"

	"github.com/viant/datly/data"
	dexec "github.com/viant/datly/exec"
	"github.com/viant/datly/internal/selectorerror"
	"github.com/viant/datly/observability"
	"github.com/viant/datly/spec"
	dsql "github.com/viant/datly/sql"
	rsql "github.com/viant/datly/sql/builder"
	rcollector "github.com/viant/datly/sql/reader/collector"
	sqlxio "github.com/viant/sqlx/io"
	sqlxread "github.com/viant/sqlx/io/read"
	"github.com/viant/sqlx/io/read/cache"
	xhandler "github.com/viant/xdatly/handler"
	xstate "github.com/viant/xdatly/state"
)

// Service is the rebuilt reader capability. It restores a reader-owned
// execution center rather than pushing read behavior back into the root runtime
// facade.
type Service struct {
	relationFetchConcurrency int
	recorder                 *observability.Recorder
}

type Option func(*Service)

func WithRelationFetchConcurrency(concurrency int) Option {
	return func(service *Service) {
		service.relationFetchConcurrency = concurrency
	}
}

func NewService(options ...Option) *Service {
	service := &Service{relationFetchConcurrency: defaultRelationFetchConcurrency, recorder: observability.NewRecorder(nil)}
	for _, option := range options {
		if option != nil {
			option(service)
		}
	}
	return service
}

// Read executes a compiled reader request with input already prepared by the
// unified handler engine. Binding and transport concerns stay outside SQL.
func (s *Service) Read(ctx context.Context, session *Session, input any, binder xhandler.Binder) (_ any, err error) {
	ctx = predicatereplay.Without(ctx)
	if session != nil {
		session.Projection = nil
		session.outputSlots = nil
		session.selectorFailure = nil
		session.selectorOwned = false
		session.staticSelection = nil
		session.staticFields = nil
		session.responseFields = nil
	}
	if err := session.Init(); err != nil {
		return nil, err
	}
	if err := session.configureRelationSelection(ctx); err != nil {
		return nil, err
	}
	session.initMetrics(s.recorder)
	session.recorder.Pending(session.pendingScope, 1)
	defer session.recorder.Pending(session.pendingScope, -1)
	session.rootRead = session.beginView(ctx, session.Artifact.Root.View)
	defer session.rootRead.finish(&err)
	value := reflect.ValueOf(input)
	if !value.IsValid() || value.Kind() != reflect.Ptr || value.IsNil() || value.Elem().Type() != session.InputType {
		return nil, fmt.Errorf("reader bound input must be *%s, got %T", session.InputType, input)
	}
	selectors, err := resolveInvocationSelectors(ctx, session, value, binder)
	if err != nil {
		return nil, err
	}
	if err = session.prepareRelationWindows(ctx, selectors); err != nil {
		return nil, err
	}
	actual, err := s.readBound(ctx, session, value, binder, selectors)
	var unknown *dsql.UnknownProjectionColumnError
	if err != session.selectorFailure && errors.As(err, &unknown) {
		name := unknown.RequestedColumn
		if name == "" {
			name = unknown.Column
		}
		err = invalidSelectorFieldCause(name, "unknown field in the declared source projection", err)
	}
	if err == nil {
		err = session.outputAccessors.writeMetrics(actual, session.Metrics)
	}
	if err == nil && !session.DryRun {
		err = session.outputAccessors.writeSuccess(actual)
	}
	if err == nil && !session.DryRun && dexec.WantsOutputSelection(ctx) {
		filter, selectionErr := session.selectedOutput(selectors)
		if selectionErr != nil {
			return nil, selectionErr
		}
		dexec.PublishOutputSelection(ctx, actual, filter)
	}
	return actual, err
}

func (s *Service) readBound(ctx context.Context, session *Session, input reflect.Value, binder xhandler.Binder, selectors invocationSelectors) (_ any, err error) {
	root := session.Artifact.Root
	// A nonzero-sized local token prevents inherited or nested invocations from
	// consuming this root's selection or key-render authorization.
	owner := new(struct{ marker byte })
	cacheIdentity := runtimecache.Identity{Component: session.Component, Root: root, Input: input.Interface()}
	var indexes []runtimecache.Index
	cacheEnabled := root.View.Cache != nil && session.ReadCaches[root.View] != nil
	if cacheEnabled {
		warmups, warmupErr := root.View.Cache.EffectiveWarmups()
		if warmupErr != nil {
			return nil, warmupErr
		}
		for _, warmup := range warmups {
			if warmup != nil && strings.TrimSpace(warmup.IndexColumn) != "" {
				parameter := warmup.IndexParameter
				if parameter == "" {
					parameter = warmup.IndexColumn
				}
				indexes = append(indexes, runtimecache.Index{Column: strings.TrimSpace(warmup.IndexColumn), Parameter: parameter})
			}
		}
	}
	ctx, err = runtimecache.InstallActual(ctx, owner, cacheIdentity, indexes)
	if err != nil {
		return nil, err
	}
	defer runtimecache.Close(ctx, owner)
	read := session.rootRead
	rootSelector := selectors.forView(root.View)
	rootConnection, err := viewConnection(ctx, session, root)
	if err != nil {
		return nil, err
	}
	lockRows, err := session.rowLock(root.View)
	if err != nil {
		return nil, err
	}
	rootBuilderOptions := []rsql.BuilderOption{
		rsql.WithBuilderForUpdate(lockRows),
		rsql.WithBuilderComponent(session.Component),
		rsql.WithBuilderView(root.View), rsql.WithBuilderSelectorPresentation(session.selectorPresentation[root.View]),
		rsql.WithBuilderCriteriaCompiler(root.Criteria),
		rsql.WithBuilderSelector(rootSelector),
		rsql.WithBuilderProjection(viewProjection(root.View, rootSelector, session.fieldSelection.forView(root.View))),
		rsql.WithBuilderResponseFields(session.responseFields[root.View]),
		rsql.WithBuilderInput(input.Elem()),
		rsql.WithBuilderParameterResolver(session.Parameters),
		rsql.WithBuilderTemplate(root.Template),
		rsql.WithBuilderBinder(binder),
		rsql.WithBuilderDialect(rootConnection.Dialect), rsql.WithBuilderTransactionActive(rootConnection.Tx != nil),
	}
	if session.staticSelection != nil {
		rootBuilderOptions = append(rootBuilderOptions, rsql.WithBuilderProjection(session.staticFields), rsql.WithBuilderStaticProjection(session.staticSelection, session.Artifact.staticTemplate))
	}
	buildContext := ctx
	var emptyReplay *predicatereplay.State
	if session.emptyLookup.eligible(ctx, input, rootSelector, root) {
		buildContext, emptyReplay = predicatereplay.Capture(ctx)
	}
	query, err := rsql.NewBuilder().Build(buildContext, rootBuilderOptions...)
	if err != nil {
		// Only this Build's direct native projection failure can use the
		// declared root selector. Callback/child/SQL/hook errors lack that origin.
		if marker, ok := err.(*selectorerror.Projection); ok && marker != nil && marker.View == root.View && marker.Cause != nil {
			if owned := session.selectorError(root.View, marker.Cause, session.selectorOwned); owned != nil {
				return nil, owned
			}
		}
		return nil, err
	}
	if session.DryRun {
		if root.Partitioner != nil {
			return nil, fmt.Errorf("reader dry-run does not support partitioned roots")
		}
		return &xreader.ParameterizedQuery{Query: query.SQL, Args: append([]any(nil), query.Args...)}, nil
	}
	// Establish one database session before the primary query. Cached and
	// streaming roots keep their existing execution path.
	var releaseRoot func()
	if !cacheEnabled && !lockRows && session.consumer == nil && !session.CacheOnly &&
		emptyReplay.HasAuthorization() && session.emptyLookup.usedIdentity(ctx, emptyReplay) {
		releaseRoot = pinPhysicalMissRoot(ctx, session, &rootConnection, input)
		if releaseRoot != nil {
			defer releaseRoot()
		}
	}
	var snapshot *runtimecache.Snapshot
	if cacheEnabled && rootConnection.Tx == nil {
		snapshot, err = runtimecache.Seal(ctx, owner, cacheIdentity)
		if err != nil {
			return nil, err
		}
	}
	if err := (rootCacheMatcher{session: session, input: input, binder: binder, selectors: selectors, query: query, owner: owner, cacheIdentity: cacheIdentity, snapshot: snapshot}).apply(ctx, rootConnection); err != nil {
		return nil, err
	}
	if session.OutputType == nil {
		return nil, nil
	}
	outputType := session.OutputType
	if !session.Artifact.DirectOutput && outputType.Kind() == reflect.Ptr {
		outputType = outputType.Elem()
	}
	if session.consumer != nil {
		actual, rows, err := s.consumeRoot(ctx, session, rootConnection, query, outputType, session.Artifact.DirectOutput)
		if err != nil {
			return nil, err
		}
		if rows == 0 && emptyReplay.HasAuthorization() && session.emptyLookup.usedIdentity(ctx, emptyReplay) {
			return nil, s.classifyEmpty(ctx, session, rootConnection, rootBuilderOptions, rootSelector, emptyReplay, input)
		}
		read.done(rows, nil)
		return actual, nil
	}
	actual, rootCollector, rootField, rootDest, err := s.readRoot(ctx, session, rootConnection, query, rootBuilderOptions, session.Artifact.OutputViewField, outputType, session.Artifact.DirectOutput, releaseRoot)
	if err != nil && releaseRoot != nil && rootConnection.Tx != nil && ctx.Err() == nil {
		// SQLX does not reconnect active transactions. Release our optional
		// snapshot before giving a native connection failure its pool retry.
		policy := (readRetry{source: session.SQL, connector: root.Connector}).policy()
		if readfailure.IsDirectRecoverable(err, viewName(root.View), policy.Recoverable) {
			releaseRoot()
			actual, rootCollector, rootField, rootDest, err = s.readRoot(ctx, session, rootConnection, query, rootBuilderOptions, session.Artifact.OutputViewField, outputType, session.Artifact.DirectOutput, nil)
		}
	}
	if err != nil {
		return nil, err
	}
	rows := 0
	if rootCollector != nil {
		rows = rootCollector.Len()
	}
	if rows == 0 && rootCollector != nil && emptyReplay.HasAuthorization() && session.emptyLookup.usedIdentity(ctx, emptyReplay) {
		return nil, s.classifyEmpty(ctx, session, rootConnection, rootBuilderOptions, rootSelector, emptyReplay, input)
	}
	if releaseRoot != nil {
		releaseRoot()
	}
	read.done(rows, nil)
	relationScheduler := newRelationScheduler(ctx, s.relationConcurrency())
	defer relationScheduler.Close()
	if err := s.bindRelationsScheduled(relationScheduler, session, input, binder, selectors, rootCollector); err != nil {
		return nil, err
	}
	if !session.Artifact.DirectOutput {
		if err := s.bindOutputRelations(ctx, session, input, binder, selectors, actual, root.Relations); err != nil {
			return nil, err
		}
	}
	if rootCollector != nil {
		if err := rootCollector.MergeData(); err != nil {
			return nil, err
		}
		if err := rootCollector.AssembleTrees(); err != nil {
			return nil, err
		}
		if err := rootCollector.RunOnRelationWithWindows(ctx, session.relationWindows); err != nil {
			return nil, err
		}
		if session.Artifact.DirectOutput {
			converted, err := convertCollectorResult(rootDest.Elem(), session.OutputType)
			if err != nil {
				return nil, err
			}
			actual = converted.Interface()
		} else if rootField.IsValid() && rootField.CanSet() {
			converted, err := convertCollectorResult(rootDest.Elem(), rootField.Type())
			if err != nil {
				return nil, err
			}
			rootField.Set(converted)
		}
	}
	session.Data = actual
	if err = session.completeProjection(rootCollector); err != nil {
		return nil, err
	}
	return actual, nil
}

func (s *Service) readRoot(ctx context.Context, session *Session, connection dsql.Connection, query *cache.ParmetrizedQuery, builderOptions []rsql.BuilderOption, viewField string, outputType reflect.Type, direct bool, releaseRoot func()) (any, *rcollector.Collector, reflect.Value, reflect.Value, error) {
	var output reflect.Value
	if !direct {
		output = reflect.New(outputType)
	}
	if viewField == "" && !direct {
		return output.Interface(), nil, reflect.Value{}, reflect.Value{}, nil
	}
	rootField := reflect.Value{}
	if !direct {
		rootField = output.Elem().FieldByName(viewField)
		if !rootField.IsValid() || !rootField.CanAddr() {
			return nil, nil, reflect.Value{}, reflect.Value{}, nil
		}
	}
	root := session.Artifact.Root
	view := root.View
	compiledView := root.Collector
	if compiledView == nil || compiledView.Schema.SliceType() == nil {
		return nil, nil, reflect.Value{}, reflect.Value{}, fmt.Errorf("root collector view is not compiled")
	}
	rootDest := reflect.New(compiledView.Schema.SliceType())
	rootDest.Elem().Set(reflect.MakeSlice(compiledView.Schema.SliceType(), 0, 0))
	rootCollector := rcollector.NewCollector(compiledView, rootDest.Interface(), false)
	session.rootRead.collector = rootCollector
	if session.CollectProjection {
		if err := rootCollector.EnableProvenance(); err != nil {
			return nil, nil, reflect.Value{}, reflect.Value{}, err
		}
	}
	if root.Partitioner != nil {
		if err := (partitionRead{service: s, session: session, plan: root, db: connection.DB, options: builderOptions, collector: rootCollector, read: session.rootRead}).run(ctx); err != nil {
			return nil, nil, reflect.Value{}, reflect.Value{}, err
		}
		rootCollector.Fetched()
		return reflectOutput(output), rootCollector, rootField, rootDest, nil
	}
	options := newReaderOptions(session, view, connection.Tx)
	if releaseRoot != nil {
		// A reconnect cannot move an owned snapshot to another connection.
		// Preserve the source marker for the outer ordinary pool fallback.
		options.retry = sqlxread.RetryPolicy{}
	}
	scan := options.rows(rootCollector.NewItem(), unmappedResolver(rootCollector), query)
	visitor := newRowHookVisitor(ctx, view, rootCollector, rootCollector.Visitor(ctx))
	visitor.decoder = scan.decoder
	visitor.evidence = scan.evidence
	if err := scan.query(ctx, rowQuery{collector: rootCollector, db: connection.DB, tx: connection.Tx, query: query, visit: visitor.Visit, read: session.rootRead, id: rootCollector.Id, dialect: connection.Dialect, releaseAfterRootRows: releaseRoot}); err != nil {
		return nil, nil, reflect.Value{}, reflect.Value{}, err
	}
	rootCollector.Fetched()
	return reflectOutput(output), rootCollector, rootField, rootDest, nil
}

func reflectOutput(output reflect.Value) any {
	if !output.IsValid() {
		return nil
	}
	return output.Interface()
}

func (s *Service) bindRelations(ctx context.Context, session *Session, input reflect.Value, binder xhandler.Binder, selectors invocationSelectors, collector *rcollector.Collector) error {
	scheduler := newRelationScheduler(ctx, s.relationConcurrency())
	defer scheduler.Close()
	return s.bindRelationsScheduled(scheduler, session, input, binder, selectors, collector)
}

func (s *Service) bindRelationsScheduled(scheduler *relationScheduler, session *Session, input reflect.Value, binder xhandler.Binder, selectors invocationSelectors, collector *rcollector.Collector) error {
	return scheduler.run(s.relationWork(session, input, binder, selectors, collector, session.relationDependencies))
}

func (s *Service) relationWork(session *Session, input reflect.Value, binder xhandler.Binder, selectors invocationSelectors, collector *rcollector.Collector, dependencies *relationDependencies) relationWorkGroup {
	if collector == nil {
		return relationWorkGroup{}
	}
	children := session.relationCollectors(collector, selectorStatelet(collector.View(), selectors.forView(collector.View()), session.fieldSelection.forView(collector.View())))
	batch := relationWorkGroup{work: make([]relationWork, 0, len(children))}
	var selected map[string]int
	if dependencies != nil && len(dependencies.after) != 0 {
		selected = make(map[string]int, len(children))
	}
	for i, child := range children {
		var childDependencies *relationDependencies
		if dependencies != nil {
			holder := child.Relation().Holder
			childDependencies = dependencies.children[holder]
			if selected != nil {
				selected[holder] = i
			}
		}
		pending := false
		batch.work = append(batch.work, relationWork{
			run: func(ctx context.Context) (err error) {
				childView := child.View()
				childPlan := session.Artifact.ViewPlanFor(childView)
				if childPlan == nil {
					return fmt.Errorf("reader view plan is not compiled for relation view %s", viewName(childView))
				}
				placeholders, compositeValues, columns := child.ParentPlaceholders()
				if childView.Spec.Source != nil && (childView.Spec.Source.SQL != "" || childView.Spec.Source.Table != "") && !emptyRelationParents(columns, placeholders, compositeValues) {
					pending = true
					session.recorder.Pending(session.pendingScope, 1)
					read := session.beginView(ctx, childView)
					read.collector = child
					defer read.finish(&err)
					connection, err := viewConnection(ctx, session, childPlan)
					if err != nil {
						return err
					}
					reader := relationRead{
						service: s, ctx: ctx, session: session, input: input, binder: binder,
						selector: selectors, child: child, plan: childPlan, connection: connection, read: read,
					}
					if err := reader.Read(placeholders, compositeValues, columns); err != nil {
						return err
					}
					read.done(child.Len(), nil)
				}
				child.BootstrapFromParentHolder()
				child.Fetched()
				return nil
			},
			children: func() relationWorkGroup {
				return s.relationWork(session, input, binder, selectors, child, childDependencies)
			},
			complete: func(context.Context) error { return child.RebindToParent() },
			finish: func(error) {
				defer child.Unlock()
				if pending {
					session.recorder.Pending(session.pendingScope, -1)
				}
			},
			skip: child.Unlock,
		})
	}
	if selected != nil {
		for i, child := range children {
			for _, prerequisite := range dependencies.after[child.Relation().Holder] {
				if index, ok := selected[prerequisite]; ok {
					batch.edges = append(batch.edges, relationEdge{dependent: i, prerequisite: index})
				}
			}
		}
	}
	return batch
}

func (s *Service) relationConcurrency() int {
	if s == nil || s.relationFetchConcurrency <= 0 {
		return defaultRelationFetchConcurrency
	}
	return s.relationFetchConcurrency
}

func viewConnection(ctx context.Context, session *Session, plan *ViewPlan) (dsql.Connection, error) {
	if session == nil || session.SQL == nil {
		return dsql.Connection{}, fmt.Errorf("reader SQL component is required")
	}
	if plan == nil || plan.View == nil {
		return dsql.Connection{}, fmt.Errorf("reader view plan is required")
	}
	finishResolve := observability.StartToolTiming(ctx, observability.ToolTimingConnectorResolve)
	connection, err := session.SQL.Resolve(ctx, plan.Connector)
	finishResolve()
	if err != nil {
		return dsql.Connection{}, fmt.Errorf("resolve view %s connector %s: %w", viewName(plan.View), plan.Connector, err)
	}
	if connection.Tx != nil && plan.Partitioner != nil {
		return dsql.Connection{}, fmt.Errorf("transactional reader does not support partitioned view %s", viewName(plan.View))
	}
	if connection.Tx != nil && session.CacheOnly {
		return dsql.Connection{}, fmt.Errorf("transactional reader cannot use cache-only mode for view %s", viewName(plan.View))
	}
	return connection, nil
}

func viewName(view *data.View) string {
	if view == nil || strings.TrimSpace(view.Spec.Name) == "" {
		return "<root>"
	}
	return view.Spec.Name
}

func toAnySlice[T any](input []T) []any {
	if len(input) == 0 {
		return nil
	}
	result := make([]any, len(input))
	for i, item := range input {
		result[i] = item
	}
	return result
}

func emptyRelationParents(columns []string, placeholders []interface{}, compositeValues [][]interface{}) bool {
	if len(columns) == 0 {
		return false
	}
	if len(columns) > 1 {
		return len(compositeValues) == 0
	}
	return len(placeholders) == 0
}

func unmappedResolver(collector *rcollector.Collector) sqlxio.Resolve {
	return func(column sqlxio.Column) func(pointer unsafe.Pointer) interface{} {
		if collector == nil {
			return nil
		}
		return collector.Resolve(unmappedColumn{column: column})
	}
}

type unmappedColumn struct {
	column sqlxio.Column
}

func (u unmappedColumn) Name() string {
	return u.column.Name()
}

func (u unmappedColumn) ScanType() reflect.Type {
	return u.column.ScanType()
}

func (u unmappedColumn) Nullable() (bool, bool) { return u.column.Nullable() }

func selectorStatelet(view *data.View, selector *xstate.Selector, mode ...spec.FieldSelectionMode) *rcollector.Statelet {
	selection := readProjectionSelection(view, selector, mode...)
	if len(selection) == 0 {
		return nil
	}
	return &rcollector.Statelet{Columns: selection}
}

func readProjectionSelection(view *data.View, selector *xstate.Selector, mode ...spec.FieldSelectionMode) []string {
	if selector != nil && effectiveFieldSelection(view, mode...) == spec.FieldSelectionOutputOnly {
		return projectionSelection(&xstate.Selector{Columns: selector.Columns})
	}
	return projectionSelection(selector)
}

func viewProjection(view *data.View, selector *xstate.Selector, mode ...spec.FieldSelectionMode) []string {
	if view == nil {
		return nil
	}
	selection := readProjectionSelection(view, selector, mode...)
	if len(selection) == 0 {
		return nil
	}
	relationSelected := map[*data.Relation]bool{}
	for _, item := range selection {
		for _, relation := range view.Relations {
			if relation != nil && strings.EqualFold(strings.TrimSpace(item), strings.TrimSpace(relation.Holder)) {
				relationSelected[relation] = true
			}
		}
	}
	seen := map[string]bool{}
	var result []string
	appendName := func(name string) {
		name = strings.TrimSpace(name)
		if name == "" || seen[name] {
			return
		}
		seen[name] = true
		result = append(result, name)
	}
	for _, item := range selection {
		if relationHolderSelected(view.Relations, item) || outputOnlySelectorField(view, item) != nil {
			continue
		}
		appendName(item)
	}
	for _, relation := range view.Relations {
		if relation == nil || !relationSelected[relation] {
			continue
		}
		for _, link := range relation.On {
			if link == nil {
				continue
			}
			appendName(link.OutputColumn())
		}
	}
	return result
}

func relationProjection(view *data.View, selector *xstate.Selector, relation *data.Relation, mode ...spec.FieldSelectionMode) []string {
	result := viewProjection(view, selector, mode...)
	if len(result) == 0 || relation == nil || relation.Of == nil {
		return result
	}
	appendName := func(name string) {
		name = strings.TrimSpace(name)
		if name == "" {
			return
		}
		for _, existing := range result {
			if strings.EqualFold(strings.TrimSpace(existing), name) {
				return
			}
		}
		result = append(result, name)
	}
	for _, link := range relation.Of.On {
		if link != nil {
			appendName(link.OutputColumn())
		}
	}
	return result
}

func relationHolderSelected(relations []*data.Relation, item string) bool {
	for _, relation := range relations {
		if relation != nil && strings.EqualFold(strings.TrimSpace(item), strings.TrimSpace(relation.Holder)) {
			return true
		}
	}
	return false
}

func projectionSelection(selector *xstate.Selector) []string {
	if selector == nil {
		return nil
	}
	seen := map[string]bool{}
	result := make([]string, 0, len(selector.Columns)+len(selector.Fields))
	for _, item := range append(append([]string(nil), selector.Columns...), selector.Fields...) {
		item = strings.TrimSpace(item)
		key := strings.ToLower(item)
		if key == "" || seen[key] {
			continue
		}
		seen[key] = true
		result = append(result, item)
	}
	return result
}

func convertCollectorResult(source reflect.Value, targetType reflect.Type) (reflect.Value, error) {
	if !source.IsValid() {
		return reflect.Zero(targetType), nil
	}
	if source.Type().AssignableTo(targetType) {
		return source, nil
	}
	if source.Kind() != reflect.Slice {
		return reflect.Value{}, fmt.Errorf("reader result %s cannot populate %s", source.Type(), targetType)
	}
	if targetType.Kind() != reflect.Slice {
		return convertCollectorSingle(source, targetType)
	}
	return convertCollectorSlice(source, targetType), nil
}

func convertCollectorSingle(source reflect.Value, targetType reflect.Type) (reflect.Value, error) {
	switch source.Len() {
	case 0:
		return reflect.Zero(targetType), nil
	case 1:
		if converted, ok := convertCollectorItem(source.Index(0), targetType); ok {
			return converted, nil
		}
		return reflect.Value{}, fmt.Errorf("reader row %s cannot populate %s", source.Index(0).Type(), targetType)
	default:
		return reflect.Value{}, fmt.Errorf("reader returned %d rows for one %s value", source.Len(), targetType)
	}
}

func convertCollectorSlice(source reflect.Value, targetType reflect.Type) reflect.Value {
	if !source.IsValid() {
		return reflect.Zero(targetType)
	}
	if source.Type().AssignableTo(targetType) {
		return source
	}
	if source.Kind() != reflect.Slice || targetType.Kind() != reflect.Slice {
		return reflect.Value{}
	}
	result := reflect.MakeSlice(targetType, 0, source.Len())
	elemType := targetType.Elem()
	for i := 0; i < source.Len(); i++ {
		if converted, ok := convertCollectorItem(source.Index(i), elemType); ok {
			result = reflect.Append(result, converted)
		}
	}
	return result
}

func convertCollectorItem(item reflect.Value, targetType reflect.Type) (reflect.Value, bool) {
	if item.Type().AssignableTo(targetType) {
		return item, true
	}
	if item.Type().ConvertibleTo(targetType) {
		return item.Convert(targetType), true
	}
	if targetType.Kind() == reflect.Ptr {
		targetElem := targetType.Elem()
		if item.Kind() == reflect.Ptr && !item.IsNil() {
			item = item.Elem()
		}
		if item.Type().AssignableTo(targetElem) {
			pointer := reflect.New(targetElem)
			pointer.Elem().Set(item)
			return pointer, true
		}
		if item.Type().ConvertibleTo(targetElem) {
			pointer := reflect.New(targetElem)
			pointer.Elem().Set(item.Convert(targetElem))
			return pointer, true
		}
	}
	if item.Kind() == reflect.Ptr && !item.IsNil() {
		item = item.Elem()
		if item.Type().AssignableTo(targetType) {
			return item, true
		}
		if item.Type().ConvertibleTo(targetType) {
			return item.Convert(targetType), true
		}
	}
	return reflect.Value{}, false
}

func effectiveFieldSelection(view *data.View, mode ...spec.FieldSelectionMode) spec.FieldSelectionMode {
	// Groupable Fields own query dimensions and therefore row grain. Preserve
	// their authored policy; an invocation presentation cannot replace it.
	if len(mode) > 0 && mode[0] != "" && (view == nil || !view.IsGroupable()) {
		return mode[0]
	}
	if view != nil && view.Spec.Selector != nil {
		return view.Spec.Selector.FieldSelection
	}
	return ""
}
