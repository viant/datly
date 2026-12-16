package reader

import (
	"context"
	"fmt"
	"reflect"

	"github.com/viant/bigquery"
	dexec "github.com/viant/datly/exec"
	"github.com/viant/datly/internal/predicatereplay"
	"github.com/viant/datly/spec"
	"github.com/viant/datly/sql/builder"
	"github.com/viant/sqlx/io/read/cache"
	xhandler "github.com/viant/xdatly/handler"
	xreader "github.com/viant/xdatly/reader"
	xstate "github.com/viant/xdatly/state"
)

// Warmup prepares queries through the same reader owners as normal reads and
// populates the exact native SQLX cache assigned to each prepared view.
func (e *Execution) Warmup(ctx context.Context, invocation dexec.ReaderWarmupInvocation) (int, error) {
	if e == nil {
		return 0, fmt.Errorf("reader execution is required")
	}
	session := e.session()
	session.Parameters = invocation.Parameters
	if err := session.Init(); err != nil {
		return 0, err
	}
	session.initMetrics(e.service.recorder)
	view, err := session.Artifact.ViewIndex.Resolve(invocation.Request.View)
	if err != nil {
		return 0, err
	}
	plan := session.Artifact.ViewPlanFor(view)
	if plan == nil {
		return 0, fmt.Errorf("view %q has no reader plan", view.Spec.Name)
	}
	input := reflect.ValueOf(invocation.Input)
	if !input.IsValid() || input.Kind() != reflect.Pointer || input.IsNil() || input.Elem().Type() != session.InputType {
		return 0, fmt.Errorf("warmup input must be *%s", session.InputType)
	}
	// An explicit request executes exactly one warmup policy. Without one, every
	// effective view warmup runs in declaration order: singular first, then plural.
	var effective []*spec.CacheWarmupSettings
	if invocation.Request.Settings != nil {
		effective = []*spec.CacheWarmupSettings{invocation.Request.Settings}
	} else if view.Cache != nil {
		effective, err = view.Cache.EffectiveWarmups()
		if err != nil {
			return 0, err
		}
	}
	if len(effective) == 0 {
		return 0, fmt.Errorf("view %q has no warmup settings", view.Spec.Name)
	}
	selectors, err := resolveInvocationSelectors(ctx, session, input, invocation.Binder)
	if err != nil {
		return 0, err
	}
	warmup := warmupExecution{owner: e, session: session, input: input, binder: invocation.Binder, selectors: selectors}
	total := 0
	for _, settings := range effective {
		count, err := e.warmupWithSettings(ctx, session, warmup, plan, settings)
		total += count
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

func (e *Execution) warmupWithSettings(ctx context.Context, session *Session, warmup warmupExecution, plan *ViewPlan, settings *spec.CacheWarmupSettings) (int, error) {
	work, err := warmupWorkItems(plan, settings)
	if err != nil {
		return 0, err
	}
	// Validate the exact expanded policies before the first population. A
	// summary can select a different connector than its parent's warmup.
	for _, item := range work {
		if err := validateWarmupLimits(item.settings); err != nil {
			return 0, err
		}
		if item.plan.View.Spec.ExecutionOptions != nil {
			connection, err := session.SQL.Resolve(ctx, item.connector())
			if err != nil {
				return 0, err
			}
			if connection.Dialect != nil {
				if err := rejectHintedWarmup(item.plan.View, connection.Dialect.Name); err != nil {
					return 0, err
				}
			}
		}
		if session.ReadCaches[item.plan.View] == nil {
			return 0, fmt.Errorf("view %q has no native read cache", item.plan.View.Spec.Name)
		}
	}
	total := 0
	for _, item := range work {
		count, err := warmup.run(ctx, item.plan, item.derived, item.settings)
		total += count
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

type warmupWork struct {
	plan      *ViewPlan
	derived   *RelationPlan
	settings  *spec.CacheWarmupSettings
	origin    string
	policyRef string
}

func (w warmupWork) connector() string {
	if w.settings.Connector != "" {
		return w.settings.Connector
	}
	return w.plan.Connector
}

func validateWarmupLimits(settings *spec.CacheWarmupSettings) error {
	if settings == nil {
		return fmt.Errorf("warmup settings are required")
	}
	if settings.ResultFetchWorkers != nil && *settings.ResultFetchWorkers < 1 {
		return fmt.Errorf("warmup ResultFetchWorkers must be positive")
	}
	if settings.Limit != nil && *settings.Limit < 0 || settings.MaxCases != nil && *settings.MaxCases < 0 {
		return fmt.Errorf("warmup limits must be non-negative")
	}
	return nil
}

func warmupWorkItems(plan *ViewPlan, settings *spec.CacheWarmupSettings) ([]warmupWork, error) {
	if err := validateWarmupLimits(settings); err != nil {
		return nil, err
	}
	origin, policyRef := plan.View.Cache.WarmupPolicySource()
	work := []warmupWork{{plan: plan, settings: settings, origin: origin, policyRef: policyRef}}
	if !settings.IndexMeta {
		return work, nil
	}
	for _, relation := range plan.Relations {
		if !relation.Relation.IsOutput() {
			continue
		}
		policies, err := relation.Target.View.Cache.EffectiveWarmups()
		if err != nil {
			return nil, err
		}
		childOrigin, childRef := relation.Target.View.Cache.WarmupPolicySource()
		if len(policies) == 0 {
			policy := settings.Clone()
			policy.IndexMeta = false
			policy.IndexColumn = ""
			policy.FieldNames = nil
			policies = []*spec.CacheWarmupSettings{policy}
			childOrigin, childRef = origin, policyRef
		}
		for _, policy := range policies {
			work = append(work, warmupWork{plan: relation.Target, derived: relation, settings: policy, origin: childOrigin, policyRef: childRef})
		}
	}
	return work, nil
}

type warmupExecution struct {
	owner     *Execution
	session   *Session
	input     reflect.Value
	binder    xhandler.Binder
	selectors invocationSelectors
}

func (w *warmupExecution) run(ctx context.Context, plan *ViewPlan, derived *RelationPlan, settings *spec.CacheWarmupSettings) (int, error) {
	view := plan.View
	connector := plan.Connector
	if settings.Connector != "" {
		connector = settings.Connector
	}
	connection, err := w.session.SQL.Resolve(ctx, connector)
	if err != nil {
		return 0, err
	}
	if connection.Tx != nil {
		return 0, fmt.Errorf("transactional reader does not support cache warmup")
	}
	if connection.Dialect != nil {
		if err := rejectHintedWarmup(view, connection.Dialect.Name); err != nil {
			return 0, err
		}
	}
	selector := w.selectors.forView(view).Clone()
	if len(settings.FieldNames) > 0 {
		if selector == nil {
			selector = &xstate.Selector{}
		}
		selector.Fields = append([]string(nil), settings.FieldNames...)
	}
	var output *outputRelationExecution
	if derived != nil {
		root, err := w.owner.service.nonWindowQuery(ctx, w.session, w.input, w.binder, w.selectors)
		if err != nil {
			return 0, err
		}
		selectors := invocationSelectors{}
		for view, value := range w.selectors {
			selectors[view] = value
		}
		selectors[view] = selector
		output = &outputRelationExecution{service: w.owner.service, session: w.session, input: w.input, binder: w.binder, selectors: selectors, planned: derived, root: root, db: connection.DB}
	}
	var fill *predicatereplay.Fill
	if w.session.Artifact.hasWarmupBoundary {
		fill = predicatereplay.NewFill(settings.IndexColumn)
	}
	warm := func(ctx context.Context, partition *xreader.Partition) (_ int, err error) {
		observation := w.session.beginView(ctx, view)
		w.session.recorder.Pending(w.session.pendingScope, 1)
		defer w.session.recorder.Pending(w.session.pendingScope, -1)
		observation.metric.Type = "WARMUP"
		defer observation.finish(&err)
		build := func(ctx context.Context) (*cache.ParmetrizedQuery, error) {
			var query *cache.ParmetrizedQuery
			var err error
			if output != nil {
				query, err = output.query(ctx, partition)
			} else {
				query, err = builder.NewBuilder().CacheSQL(ctx,
					builder.WithBuilderComponent(w.session.Component), builder.WithBuilderView(view), builder.WithBuilderSelectorPresentation(w.session.selectorPresentation[view]), builder.WithBuilderCriteriaCompiler(plan.Criteria),
					builder.WithBuilderSelector(selector), builder.WithBuilderProjection(viewProjection(view, selector)),
					builder.WithBuilderInput(w.input.Elem()), builder.WithBuilderParameterResolver(w.session.Parameters),
					builder.WithBuilderTemplate(plan.Template), builder.WithBuilderBinder(w.binder), builder.WithBuilderDialect(connection.Dialect))
				if err == nil && partition != nil {
					query, err = builder.NewBuilder().ShapeBound(query, builder.WithBuilderView(view), builder.WithBuilderSelectorPresentation(w.session.selectorPresentation[view]), builder.WithBuilderExcludePagination(true), builder.WithBuilderPartition(&builder.PartitionInput{Table: partition.Table, Expression: partition.Expression, Args: partition.Args}))
				}
			}
			return query, err
		}
		renderCtx := ctx
		var captured *predicatereplay.State
		if fill != nil {
			renderCtx, captured = fill.Capture(ctx)
		}
		query, err := build(renderCtx)
		if err != nil {
			return 0, err
		}
		var population *dexec.WarmupBoundary
		var indexer dexec.PopulationIndexer
		if captured != nil && captured.Coverage() != nil {
			population = captured.Coverage()
			if settings.IndexColumn == "" || (settings.Limit != nil && *settings.Limit > 0) {
				return 0, fmt.Errorf("boundary warmup requires complete groups on a scalar index")
			}
			var ok bool
			if indexer, ok = w.session.ReadCaches[view].(dexec.PopulationIndexer); !ok {
				return 0, fmt.Errorf("boundary warmup: %w", cache.ErrLookupUnsupported)
			}
			identity, err := build(captured.Identity(ctx))
			if err != nil {
				return 0, err
			}
			query.IdentitySQL, query.IdentityArgs = identity.SQL, identity.Args
		}
		if settings.Limit != nil && *settings.Limit > 0 {
			limited, err := builder.NewBuilder().ShapeBound(query, builder.WithBuilderControls(&spec.ViewControls{Limit: settings.Limit}), builder.WithBuilderDialect(connection.Dialect))
			if err != nil {
				return 0, err
			}
			if settings.IndexColumn != "" {
				limited.IdentitySQL = query.SQL
				limited.IdentityArgs = query.Args
			}
			query = limited
		}
		if guard := queryGuardFor(ctx, w.session.Component); guard != nil {
			if err = guard(ctx, connection.DB, &xreader.ParameterizedQuery{Query: query.SQL, Args: append([]any(nil), query.Args...)}); err != nil {
				return 0, err
			}
		}
		execution := observation.execution(query, "", "")
		defer func() { observation.completeSQL(execution, nil, -1, err); observation.emitSQL(execution, nil) }()
		ctx = cache.WithCreationObserver(ctx, func(kind string, entries int) { w.session.recorder.Created(observation.scope, kind, entries) })
		if workers := settings.ResultFetchWorkers; workers != nil {
			ctx = bigquery.WithResultFetchWorkers(ctx, *workers)
		}
		if population != nil {
			return indexer.IndexByPopulation(ctx, connection.DB, settings.IndexColumn, query.SQL, query.Args, population.Keys, query)
		}
		return w.session.ReadCaches[view].IndexBy(ctx, connection.DB, settings.IndexColumn, query.SQL, query.Args, query)
	}
	if plan.Partitioner == nil {
		return warm(ctx, nil)
	}
	partitions, err := w.owner.service.resolvePartitions(ctx, plan, connection.DB)
	if err != nil {
		return 0, err
	}
	counts := make([]int, len(partitions.items))
	err = partitions.run(ctx, func(ctx context.Context, index int, partition xreader.Partition) error {
		count, err := warm(ctx, &partition)
		counts[index] = count
		return err
	})
	total := 0
	for _, count := range counts {
		total += count
	}
	return total, err
}
