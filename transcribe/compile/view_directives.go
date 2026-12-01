package compile

import (
	"fmt"
	"go/token"
	"strconv"
	"strings"

	"github.com/viant/datly/spec"
	"github.com/viant/datly/tag"
	"github.com/viant/datly/transcribe/dql"
	"github.com/viant/sqlparser"
	"github.com/viant/sqlparser/expr"
	"github.com/viant/sqlparser/node"
	"github.com/viant/sqlparser/query"
)

type viewDirective struct {
	name   string
	target string
	value  string
	values []string
	warmup *spec.CacheWarmupSettings
}

func extractViewDirectives(parsed *query.Select) ([]viewDirective, error) {
	if parsed == nil || len(parsed.List) == 0 {
		return nil, nil
	}
	if containsSQLCall(parsed, func(name string) bool { return name == "entity_hooks" }) {
		return nil, &Error{Code: CodeViewDirective, Cause: fmt.Errorf("entity_hooks is unsupported; declare lifecycle_type(view, 'package.Type')")}
	}
	filtered := make(query.List, 0, len(parsed.List))
	result := make([]viewDirective, 0)
	for _, item := range parsed.List {
		directive, recognized, err := parseViewDirective(item)
		if err != nil {
			return nil, err
		}
		if !recognized {
			filtered = append(filtered, item)
			continue
		}
		result = append(result, directive)
	}
	parsed.List = filtered
	if containsViewDirective(parsed) {
		return nil, &Error{Code: CodeViewDirective, Cause: fmt.Errorf("view directives must be standalone SELECT projection items")}
	}
	if len(result) == 0 {
		return nil, nil
	}
	if len(filtered) == 0 {
		return nil, &Error{Code: CodeViewDirective, Cause: fmt.Errorf("view directives cannot be the entire SELECT projection")}
	}
	return result, nil
}

func parseViewDirective(item *query.Item) (viewDirective, bool, error) {
	if item == nil || item.Expr == nil {
		return viewDirective{}, false, nil
	}
	call, ok := item.Expr.(*expr.Call)
	if !ok || call.X == nil {
		return viewDirective{}, false, nil
	}
	name := normalizeViewDirectiveName(sqlparser.Stringify(call.X))
	switch name {
	case spec.ViewControlMySQLConditionFanoutFilter:
	case spec.ViewControlNestedNullPolicy, spec.ViewControlRootNullPolicy, spec.ViewControlInsertValidationPresence, spec.ViewControlWriterIdentity, spec.ViewControlWriterActionPolicy, spec.ViewControlFiniteReconciliation, spec.ViewControlQueueContract, spec.ViewControlOnDeleteNotFound, spec.ViewControlMutationPredicate, spec.ViewControlOrderBy, spec.ViewControlSetLimit, spec.ViewControlUseConnector,
		spec.ViewControlUseCache, spec.ViewControlCacheWarmup,
		spec.ViewControlAllowNulls, spec.ViewControlGroupable, spec.ViewControlGrouping,
		spec.ViewControlAllowedOrder, spec.ViewControlCardinality, spec.ViewControlSelfRef,
		spec.ViewControlType, spec.ViewControlDest, spec.ViewControlBatchSize, spec.ViewControlBatchConcurrency,
		spec.ViewControlMatch, spec.ViewControlPartitioner, spec.ViewControlPublish, spec.ViewControlInMemory,
		spec.ViewControlConcurrency, spec.ViewControlEntityHooks,
		spec.ViewControlSelectorFields, spec.ViewControlSelectorOrderBy, spec.ViewControlSelectorCriteria,
		spec.ViewControlSelectorLimit, spec.ViewControlSelectorOffset, spec.ViewControlSelectorPage,
		spec.ViewControlSelectorDefaultOrder, spec.ViewControlSelectorOrderTieBreaker, spec.ViewControlSelectorDefaultLimit, spec.ViewControlSelectorNoLimit, spec.ViewControlSelectorRequireLimitForOffset,
		spec.ViewControlSelectorFilterable, spec.ViewControlSelectorNamespace, spec.ViewControlSelectorSQLMethods, spec.ViewControlSelectorFieldSelection, spec.ViewControlSelectorRelationWindow:
	default:
		return viewDirective{}, false, nil
	}
	if (name == spec.ViewControlNestedNullPolicy || name == spec.ViewControlRootNullPolicy || name == spec.ViewControlInsertValidationPresence || name == spec.ViewControlWriterIdentity || name == spec.ViewControlWriterActionPolicy || name == spec.ViewControlFiniteReconciliation || name == spec.ViewControlQueueContract || name == spec.ViewControlMutationPredicate || name == spec.ViewControlOnDeleteNotFound) && item.Alias != "" {
		return viewDirective{}, true, &Error{Code: CodeViewDirective, Cause: fmt.Errorf("%s must be a standalone annotation without an alias", name)}
	}
	minimum, maximum := 2, 2
	switch name {
	case spec.ViewControlCacheWarmup:
		maximum = len(call.Args)
	case spec.ViewControlAllowNulls, spec.ViewControlGroupable, spec.ViewControlGrouping, spec.ViewControlPublish, spec.ViewControlInMemory:
		minimum, maximum = 1, 1
	case spec.ViewControlSelfRef:
		minimum, maximum = 4, 4
	case spec.ViewControlPartitioner, spec.ViewControlType:
		minimum, maximum = 2, 3
	}
	if len(call.Args) < minimum || len(call.Args) > maximum {
		return viewDirective{}, true, &Error{Code: CodeViewDirective, Cause: fmt.Errorf("%s requires %d through %d arguments", name, minimum, maximum)}
	}
	target, ok := viewDirectiveTarget(call.Args[0])
	if !ok {
		return viewDirective{}, true, &Error{Code: CodeViewDirective, Cause: fmt.Errorf("%s target must be a SQL namespace identifier", name)}
	}
	directive := viewDirective{name: name, target: target}
	for index, argument := range call.Args[1:] {
		value, valid := viewDirectiveValue(name, index+1, argument)
		if !valid && !(name == spec.ViewControlCacheWarmup && len(call.Args) >= 3 && index == 0 && isEmptyWarmupIndex(argument)) {
			return viewDirective{}, true, &Error{Code: CodeViewDirective, Cause: fmt.Errorf("%s values must be literals", name)}
		}
		directive.values = append(directive.values, value)
	}
	if len(directive.values) > 0 {
		directive.value = directive.values[0]
	}
	if name == spec.ViewControlCacheWarmup && len(call.Args) >= 3 {
		args := make([]string, len(call.Args)-1)
		for i, arg := range call.Args[1:] {
			args[i] = sqlparser.Stringify(arg)
		}
		policy, err := dql.ParseCacheWarmupSettings(args)
		if err != nil {
			return viewDirective{}, true, &Error{Code: CodeViewDirective, Cause: err}
		}
		directive.warmup = policy
	}
	if target == "" || minimum > 1 && directive.value == "" && directive.warmup == nil {
		return viewDirective{}, true, &Error{Code: CodeViewDirective, Cause: fmt.Errorf("%s requires non-empty arguments", name)}
	}
	if name == spec.ViewControlSetLimit || name == spec.ViewControlMutationPredicate {
		limit, err := strconv.Atoi(directive.value)
		if err != nil || limit < 0 {
			return viewDirective{}, true, &Error{Code: CodeViewDirective, Cause: fmt.Errorf("%s value %q must be a non-negative integer", name, directive.value)}
		}
	}
	if name == spec.ViewControlInsertValidationPresence || selectorBooleanDirective(name) {
		if _, err := strconv.ParseBool(strings.ToLower(directive.value)); err != nil {
			return viewDirective{}, true, &Error{Code: CodeViewDirective, Cause: fmt.Errorf("%s value %q must be true or false", name, directive.value)}
		}
	}
	if name == spec.ViewControlSelectorDefaultLimit {
		value, err := strconv.Atoi(directive.value)
		if err != nil || value < 0 {
			return viewDirective{}, true, &Error{Code: CodeViewDirective, Cause: fmt.Errorf("selector_default_limit value %q must be a non-negative integer", directive.value)}
		}
	}
	if name == spec.ViewControlMySQLConditionFanoutFilter && directive.value != "false" {
		return viewDirective{}, true, &Error{Code: CodeViewDirective, Cause: fmt.Errorf("mysql_condition_fanout_filter currently supports only false")}
	}
	if name == spec.ViewControlSelectorFieldSelection {
		if err := spec.FieldSelectionMode(directive.value).Validate(); err != nil {
			return viewDirective{}, true, &Error{Code: CodeViewDirective, Cause: err}
		}
	}
	if name == spec.ViewControlSelectorSQLMethods {
		if _, err := tag.ParseSQLMethods(directive.value); err != nil {
			return viewDirective{}, true, &Error{Code: CodeViewDirective, Cause: err}
		}
	}
	if name == spec.ViewControlBatchSize || name == spec.ViewControlConcurrency || name == spec.ViewControlBatchConcurrency {
		value, err := strconv.Atoi(directive.value)
		if err != nil || value < 0 {
			return viewDirective{}, true, &Error{Code: CodeViewDirective, Cause: fmt.Errorf("%s value %q must be a non-negative integer", name, directive.value)}
		}
	}
	if name == spec.ViewControlPartitioner && len(directive.values) == 2 {
		value, err := strconv.Atoi(directive.values[1])
		if err != nil || value < 0 {
			return viewDirective{}, true, &Error{Code: CodeViewDirective, Cause: fmt.Errorf("set_partitioner concurrency %q must be a non-negative integer", directive.values[1])}
		}
	}
	if name == spec.ViewControlMatch {
		switch strings.ToLower(directive.value) {
		case string(spec.MatchReadAll), string(spec.MatchReadMatched), string(spec.MatchReadDerived):
			directive.value = strings.ToLower(directive.value)
		default:
			return viewDirective{}, true, &Error{Code: CodeViewDirective, Cause: fmt.Errorf("match_strategy value %q is unsupported", directive.value)}
		}
	}
	if name == spec.ViewControlCardinality {
		switch strings.ToLower(directive.value) {
		case "one":
			directive.value = string(spec.CardinalityOne)
		case "many":
			directive.value = string(spec.CardinalityMany)
		default:
			return viewDirective{}, true, &Error{Code: CodeViewDirective, Cause: fmt.Errorf("cardinality value %q must be One or Many", directive.value)}
		}
	}
	return directive, true, nil
}

func containsViewDirective(source node.Node) bool {
	return containsSQLCall(source, func(name string) bool {
		switch name {
		case spec.ViewControlNestedNullPolicy, spec.ViewControlRootNullPolicy, spec.ViewControlInsertValidationPresence, spec.ViewControlWriterIdentity, spec.ViewControlWriterActionPolicy, spec.ViewControlFiniteReconciliation, spec.ViewControlQueueContract, spec.ViewControlOnDeleteNotFound, spec.ViewControlMutationPredicate, spec.ViewControlOrderBy, spec.ViewControlSetLimit, spec.ViewControlUseConnector,
			spec.ViewControlMySQLConditionFanoutFilter,
			spec.ViewControlUseCache, spec.ViewControlCacheWarmup,
			spec.ViewControlAllowNulls, spec.ViewControlGroupable, spec.ViewControlGrouping,
			spec.ViewControlAllowedOrder, spec.ViewControlCardinality, spec.ViewControlSelfRef,
			spec.ViewControlType, spec.ViewControlDest, spec.ViewControlBatchSize, spec.ViewControlBatchConcurrency,
			spec.ViewControlMatch, spec.ViewControlPartitioner, spec.ViewControlPublish, spec.ViewControlInMemory,
			spec.ViewControlConcurrency, spec.ViewControlEntityHooks,
			spec.ViewControlSelectorFields, spec.ViewControlSelectorOrderBy, spec.ViewControlSelectorCriteria,
			spec.ViewControlSelectorLimit, spec.ViewControlSelectorOffset, spec.ViewControlSelectorPage,
			spec.ViewControlSelectorDefaultOrder, spec.ViewControlSelectorOrderTieBreaker, spec.ViewControlSelectorDefaultLimit, spec.ViewControlSelectorNoLimit, spec.ViewControlSelectorRequireLimitForOffset,
			spec.ViewControlSelectorFilterable, spec.ViewControlSelectorNamespace, spec.ViewControlSelectorSQLMethods, spec.ViewControlSelectorFieldSelection, spec.ViewControlSelectorRelationWindow:
			return true
		}
		return false
	})
}

func containsSQLCall(source node.Node, matches func(string) bool) bool {
	switch actual := source.(type) {
	case *query.Select:
		if containsSQLCall(actual.List, matches) || containsSQLCall(&actual.From, matches) {
			return true
		}
		for _, with := range actual.WithSelects {
			if with != nil && containsSQLCall(with.X, matches) {
				return true
			}
		}
		for _, join := range actual.Joins {
			if containsSQLCall(join, matches) {
				return true
			}
		}
		if actual.Qualify != nil && containsSQLCall(actual.Qualify, matches) {
			return true
		}
		for _, item := range actual.GroupBy {
			if containsSQLCall(item, matches) {
				return true
			}
		}
		if actual.Having != nil && containsSQLCall(actual.Having, matches) {
			return true
		}
		for _, item := range actual.OrderBy {
			if containsSQLCall(item, matches) {
				return true
			}
		}
		return actual.Union != nil && containsSQLCall(actual.Union.X, matches)
	case query.List:
		for _, item := range actual {
			if containsSQLCall(item, matches) {
				return true
			}
		}
	case []node.Node:
		for _, item := range actual {
			if containsSQLCall(item, matches) {
				return true
			}
		}
	case *query.Item:
		return containsSQLCall(actual.Expr, matches)
	case *query.From:
		return containsSQLCall(actual.X, matches)
	case *query.Join:
		return actual != nil && (containsSQLCall(actual.With, matches) || (actual.On != nil && containsSQLCall(actual.On, matches)))
	case *expr.Qualify:
		return containsSQLCall(actual.X, matches)
	case *expr.Call:
		if matches(normalizeViewDirectiveName(sqlparser.Stringify(actual.X))) {
			return true
		}
		if containsSQLCall(actual.X, matches) {
			return true
		}
		for _, argument := range actual.Args {
			if containsSQLCall(argument, matches) {
				return true
			}
		}
	case *expr.Binary:
		return containsSQLCall(actual.X, matches) || containsSQLCall(actual.Y, matches)
	case *expr.Unary:
		return containsSQLCall(actual.X, matches)
	case *expr.Switch:
		for _, branch := range actual.Cases {
			if branch != nil && (containsSQLCall(&branch.X, matches) || containsSQLCall(branch.Y, matches)) {
				return true
			}
		}
	case *expr.Parenthesis:
		return containsSQLCall(actual.X, matches)
	case *expr.Collate:
		return containsSQLCall(actual.X, matches)
	case *expr.Range:
		return containsSQLCall(actual.Min, matches) || containsSQLCall(actual.Max, matches)
	case *expr.Selector:
		return containsSQLCall(actual.X, matches)
	case *expr.Star:
		return containsSQLCall(actual.X, matches)
	case *expr.Raw:
		return containsSQLCall(actual.X, matches)
	}
	return false
}

func viewDirectiveTarget(source node.Node) (string, bool) {
	identifier, ok := source.(*expr.Ident)
	if !ok {
		return "", false
	}
	value := strings.TrimSpace(identifier.Name)
	return value, value != ""
}

func viewDirectiveValue(name string, argument int, source node.Node) (string, bool) {
	switch actual := source.(type) {
	case *expr.Literal:
		numeric := name == spec.ViewControlMutationPredicate || name == spec.ViewControlSetLimit || name == spec.ViewControlBatchSize || name == spec.ViewControlConcurrency || name == spec.ViewControlBatchConcurrency || name == spec.ViewControlSelectorDefaultLimit ||
			name == spec.ViewControlPartitioner && argument == 2
		if numeric && actual.Kind != "int" {
			return "", false
		}
		boolean := name == spec.ViewControlMySQLConditionFanoutFilter || name == spec.ViewControlInsertValidationPresence || selectorBooleanDirective(name)
		if boolean && actual.Kind != "bool" {
			return "", false
		}
		if !numeric && !boolean && actual.Kind != "string" {
			return "", false
		}
		value := normalizeViewDirectiveValue(actual.Value)
		return value, value != ""
	case *expr.Ident:
		switch name {
		case spec.ViewControlUseConnector, spec.ViewControlUseCache, spec.ViewControlCacheWarmup:
		case spec.ViewControlSelectorFields, spec.ViewControlSelectorOrderBy, spec.ViewControlSelectorCriteria,
			spec.ViewControlSelectorLimit, spec.ViewControlSelectorOffset, spec.ViewControlSelectorPage, spec.ViewControlSelectorNoLimit, spec.ViewControlSelectorRequireLimitForOffset,
			spec.ViewControlSelectorRelationWindow:
			if !strings.EqualFold(actual.Name, "true") && !strings.EqualFold(actual.Name, "false") {
				return "", false
			}
		default:
			return "", false
		}
		value := strings.TrimSpace(actual.Name)
		return value, value != ""
	default:
		return "", false
	}
}

func applyViewDirectives(root *spec.View, directives []viewDirective) error {
	seen := map[*spec.View]map[string]bool{}
	for _, directive := range directives {
		target := findDirectiveView(root, directive.target, map[*spec.View]bool{})
		if target == nil {
			return &Error{Code: CodeViewDirective, Cause: fmt.Errorf("%s target %q does not match a compiled view", directive.name, directive.target)}
		}
		if key := singletonViewDirectiveKey(directive.name); key != "" && directive.warmup == nil {
			if seen[target] == nil {
				seen[target] = map[string]bool{}
			}
			if seen[target][key] {
				return &Error{Code: CodeViewDirective, Cause: fmt.Errorf("%s target %q is declared more than once", directive.name, directive.target)}
			}
			seen[target][key] = true
			if (directive.name == spec.ViewControlSetLimit && seen[target][spec.ViewControlSelectorNoLimit]) ||
				(directive.name == spec.ViewControlSelectorNoLimit && seen[target][spec.ViewControlSetLimit]) {
				return &Error{Code: CodeViewDirective, Cause: fmt.Errorf("set_limit and selector_no_limit cannot both target %q", directive.target)}
			}
		}
		if target.Source == nil {
			target.Source = &spec.ViewSource{}
		}
		switch directive.name {
		case spec.ViewControlMySQLConditionFanoutFilter:
			value := false
			target.ExecutionOptions = &spec.ExecutionOptions{MySQL: &spec.MySQLExecutionOptions{ConditionFanoutFilter: &value}}
		case spec.ViewControlNestedNullPolicy:
			if target == root || target.Auxiliary || target.Cardinality == spec.CardinalityOne || directive.value != "initial-validation" {
				return &Error{Code: CodeViewDirective, Cause: fmt.Errorf("nested_null_policy requires a writable collection relation and initial-validation")}
			}
			target.NestedNullPolicy = directive.value
		case spec.ViewControlRootNullPolicy:
			if target != root || target.Auxiliary || directive.value != "initial-validation" {
				return &Error{Code: CodeViewDirective, Cause: fmt.Errorf("root_null_policy requires a writable root and initial-validation")}
			}
			target.RootNullPolicy = directive.value
		case spec.ViewControlInsertValidationPresence:
			target.InsertValidationPresence, _ = strconv.ParseBool(directive.value)
		case spec.ViewControlFiniteReconciliation:
			if target != root || target.Auxiliary || target.Reconciliation != nil {
				return &Error{Code: CodeViewDirective, Cause: fmt.Errorf("finite_reconciliation requires one physical root declaration")}
			}
			reconciliation, err := spec.ParseReconciliation(directive.value)
			if err != nil {
				return &Error{Code: CodeViewDirective, Cause: err}
			}
			target.Reconciliation = reconciliation
		case spec.ViewControlQueueContract:
			if (directive.value != "source-row" && directive.value != "source-slice") || target.Auxiliary {
				return &Error{Code: CodeViewDirective, Cause: fmt.Errorf("queue_contract requires source-row or source-slice on a physical role")}
			}
			target.QueueContract = directive.value
		case spec.ViewControlWriterActionPolicy:
			if (directive.value != "insert-delete" && directive.value != "update") || target.Auxiliary {
				return &Error{Code: CodeViewDirective, Cause: fmt.Errorf("writer_action_policy requires insert-delete or update on a physical role")}
			}
			target.WriterActionPolicy = directive.value
		case spec.ViewControlWriterIdentity:
			if directive.value != "assigned-update" {
				return &Error{Code: CodeViewDirective, Cause: fmt.Errorf("writer_identity must be assigned-update")}
			}
			target.WriterIdentityPolicy = directive.value
		case spec.ViewControlOnDeleteNotFound:
			if directive.value != "error" && directive.value != "ignore" {
				return &Error{Code: CodeViewDirective, Cause: fmt.Errorf("delete_not_found must be error or ignore")}
			}
			target.OnDeleteNotFound = directive.value
		case spec.ViewControlMutationPredicate:
			group, _ := strconv.Atoi(directive.value)
			target.MutationPredicateGroup = &group
		case spec.ViewControlInMemory:
			if findDirectiveRelation(root, target) == nil {
				return &Error{Code: CodeViewDirective, Cause: fmt.Errorf("in_memory target %q must be a related view", directive.target)}
			}
			target.InMemory = true
		case spec.ViewControlOrderBy:
			if target.Source.Controls == nil {
				target.Source.Controls = &spec.ViewControls{}
			}
			target.Source.Controls.OrderBy = directive.value
		case spec.ViewControlSetLimit:
			limit, _ := strconv.Atoi(directive.value)
			if limit == 0 {
				if target.Selector == nil {
					target.Selector = &spec.Selector{}
				}
				target.Selector.NoLimit = true
				if target.Source.Controls != nil {
					target.Source.Controls.Limit = nil
				}
				continue
			}
			if target.Source.Controls == nil {
				target.Source.Controls = &spec.ViewControls{}
			}
			if target.Selector != nil {
				target.Selector.NoLimit = false
			}
			target.Source.Controls.Limit = &limit
		case spec.ViewControlUseConnector:
			if target.Source.Bindings == nil {
				target.Source.Bindings = &spec.ViewBindings{}
			}
			target.Source.Bindings.Connector = directive.value
		case spec.ViewControlUseCache:
			if target.Source.Bindings == nil {
				target.Source.Bindings = &spec.ViewBindings{}
			}
			target.Source.Bindings.CacheName = directive.value
		case spec.ViewControlCacheWarmup:
			if target.Source.Bindings == nil {
				target.Source.Bindings = &spec.ViewBindings{}
			}
			if directive.warmup == nil {
				target.Source.Bindings.CacheWarmup = directive.value
			} else {
				settings := &spec.CacheSettings{}
				policies := target.Source.Bindings.InlineWarmups
				if len(policies) != 0 {
					settings.Warmup, settings.Warmups = policies[0], policies[1:]
				}
				if err := dql.AppendCacheWarmupSettings(settings, directive.warmup); err != nil {
					return &Error{Code: CodeViewDirective, Cause: err}
				}
				target.Source.Bindings.InlineWarmups = append([]*spec.CacheWarmupSettings{settings.Warmup}, settings.Warmups...)
			}
		case spec.ViewControlAllowNulls:
			value := true
			target.AllowNulls = &value
		case spec.ViewControlGroupable, spec.ViewControlGrouping:
			value := true
			target.Groupable = &value
		case spec.ViewControlAllowedOrder:
			if err := applyAllowedOrderBy(target, directive.value); err != nil {
				return &Error{Code: CodeViewDirective, Cause: err}
			}
		case spec.ViewControlCardinality:
			target.Cardinality = spec.Cardinality(directive.value)
			if relation := findDirectiveRelation(root, target); relation != nil {
				relation.Cardinality = target.Cardinality
			}
		case spec.ViewControlSelfRef:
			target.SelfReference = &spec.SelfReference{
				Holder: directive.values[0], Child: directive.values[1], Parent: directive.values[2],
			}
		case spec.ViewControlType:
			target.TypeName = directive.value
			if len(directive.values) == 2 {
				holder := directive.values[1]
				if !token.IsIdentifier(holder) || token.Lookup(holder).IsKeyword() {
					return &Error{Code: CodeViewDirective, Cause: fmt.Errorf("type holder %q must be a Go field identifier", holder)}
				}
				relation := findDirectiveRelation(root, target)
				if relation == nil {
					return &Error{Code: CodeViewDirective, Cause: fmt.Errorf("type holder applies only to a related view")}
				}
				relation.Holder = holder
			}
		case spec.ViewControlDest:
			target.Dest = directive.value
		case spec.ViewControlEntityHooks:
			if existing := strings.TrimSpace(target.EntityHooks); existing != "" && existing != directive.value {
				return &Error{Code: CodeViewDirective, Cause: fmt.Errorf("%s target %q conflicts with existing entity hooks reference %q", directive.name, directive.target, existing)}
			}
			target.EntityHooks = directive.value
		case spec.ViewControlBatchSize:
			target.BatchSize, _ = strconv.Atoi(directive.value)
		case spec.ViewControlBatchConcurrency:
			target.BatchConcurrency, _ = strconv.Atoi(directive.value)
		case spec.ViewControlPublish:
			target.PublishParent = true
		case spec.ViewControlConcurrency:
			target.RelationalConcurrency, _ = strconv.Atoi(directive.value)
		case spec.ViewControlPartitioner:
			target.Partitioning = &spec.Partitioning{Type: directive.value}
			if len(directive.values) == 2 {
				target.Partitioning.Concurrency, _ = strconv.Atoi(directive.values[1])
			}
		case spec.ViewControlMatch:
			relation := findDirectiveRelation(root, target)
			if relation == nil {
				return &Error{Code: CodeViewDirective, Cause: fmt.Errorf("match_strategy target %q must be a related view", directive.target)}
			}
			relation.MatchStrategy = spec.MatchStrategy(directive.value)
		case spec.ViewControlSelectorFields, spec.ViewControlSelectorOrderBy, spec.ViewControlSelectorCriteria,
			spec.ViewControlSelectorLimit, spec.ViewControlSelectorOffset, spec.ViewControlSelectorPage, spec.ViewControlSelectorNoLimit, spec.ViewControlSelectorRequireLimitForOffset,
			spec.ViewControlSelectorRelationWindow:
			if target.Selector == nil {
				target.Selector = &spec.Selector{}
			}
			value, _ := strconv.ParseBool(strings.ToLower(directive.value))
			var property spec.SelectorProperty
			switch directive.name {
			case spec.ViewControlSelectorFields:
				property = spec.SelectorPropertyFields
			case spec.ViewControlSelectorOrderBy:
				property = spec.SelectorPropertyOrderBy
			case spec.ViewControlSelectorCriteria:
				property = spec.SelectorPropertyCriteria
			case spec.ViewControlSelectorLimit:
				property = spec.SelectorPropertyLimit
			case spec.ViewControlSelectorOffset:
				property = spec.SelectorPropertyOffset
			case spec.ViewControlSelectorPage:
				property = spec.SelectorPropertyPage
			case spec.ViewControlSelectorNoLimit:
				target.Selector.NoLimit = value
			case spec.ViewControlSelectorRequireLimitForOffset:
				target.Selector.RequireLimitForOffset = value
			case spec.ViewControlSelectorRelationWindow:
				target.Selector.WindowAfterRelation = value
			}
			if property != "" {
				if err := target.Selector.SetPermission(property, value); err != nil {
					return err
				}
			}
		case spec.ViewControlSelectorDefaultOrder, spec.ViewControlSelectorOrderTieBreaker, spec.ViewControlSelectorFilterable,
			spec.ViewControlSelectorNamespace, spec.ViewControlSelectorSQLMethods, spec.ViewControlSelectorDefaultLimit, spec.ViewControlSelectorFieldSelection:
			if target.Selector == nil {
				target.Selector = &spec.Selector{}
			}
			switch directive.name {
			case spec.ViewControlSelectorFieldSelection:
				target.Selector.FieldSelection = spec.FieldSelectionMode(directive.value)
			case spec.ViewControlSelectorDefaultOrder:
				target.Selector.DefaultOrder = directive.value
			case spec.ViewControlSelectorOrderTieBreaker:
				tieBreaker, err := tag.ParseOrderTieBreaker(directive.value)
				if err != nil {
					return err
				}
				target.Selector.OrderTieBreaker = tieBreaker
			case spec.ViewControlSelectorFilterable:
				target.Selector.Filterable = splitFieldPaths(directive.value)
			case spec.ViewControlSelectorNamespace:
				target.Selector.Namespace = directive.value
			case spec.ViewControlSelectorDefaultLimit:
				target.Selector.DefaultLimit, _ = strconv.Atoi(directive.value)
			case spec.ViewControlSelectorSQLMethods:
				target.Selector.SQLMethods, _ = tag.ParseSQLMethods(directive.value)
			}
		}
	}
	return nil
}

func selectorBooleanDirective(name string) bool {
	switch name {
	case spec.ViewControlSelectorFields, spec.ViewControlSelectorOrderBy, spec.ViewControlSelectorCriteria,
		spec.ViewControlSelectorLimit, spec.ViewControlSelectorOffset, spec.ViewControlSelectorPage, spec.ViewControlSelectorNoLimit, spec.ViewControlSelectorRequireLimitForOffset,
		spec.ViewControlSelectorRelationWindow:
		return true
	default:
		return false
	}
}

func splitFieldPaths(value string) []spec.FieldPath {
	parts := strings.Split(value, ",")
	result := make([]spec.FieldPath, 0, len(parts))
	for _, part := range parts {
		if part = strings.TrimSpace(part); part != "" {
			result = append(result, spec.FieldPath(part))
		}
	}
	return result
}

func singletonViewDirectiveKey(name string) string {
	switch name {
	case spec.ViewControlAllowedOrder:
		return ""
	case spec.ViewControlGrouping:
		return spec.ViewControlGroupable
	default:
		return name
	}
}

func applyAllowedOrderBy(target *spec.View, value string) error {
	if target.Selector == nil {
		target.Selector = &spec.Selector{}
	}
	if err := target.EnableQuerySelector(spec.SelectorPropertyOrderBy); err != nil {
		return err
	}
	if target.Selector.OrderAliases == nil {
		target.Selector.OrderAliases = map[string]spec.FieldPath{}
	}
	for _, item := range strings.Split(value, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			return fmt.Errorf("allowed_order_by_columns contains an empty column")
		}
		alias, column := item, item
		if index := strings.Index(item, ":"); index >= 0 {
			alias = strings.TrimSpace(item[:index])
			column = strings.TrimSpace(item[index+1:])
		}
		if alias == "" || column == "" {
			return fmt.Errorf("allowed_order_by_columns entry %q requires alias and column", item)
		}
		if alias == column {
			if existing, ok := orderAlias(target.Selector.OrderAliases, alias); ok && !strings.EqualFold(string(existing), column) {
				return fmt.Errorf("allowed_order_by_columns alias %q is ambiguous", alias)
			}
			target.Selector.Orderable = appendUniqueFieldPath(target.Selector.Orderable, spec.FieldPath(column))
			continue
		}
		if containsFieldPath(target.Selector.Orderable, alias) {
			return fmt.Errorf("allowed_order_by_columns alias %q is ambiguous", alias)
		}
		if err := setOrderAlias(target.Selector.OrderAliases, alias, spec.FieldPath(column)); err != nil {
			return err
		}
		if index := strings.LastIndex(alias, "."); index >= 0 && index+1 < len(alias) {
			terminal := alias[index+1:]
			if containsFieldPath(target.Selector.Orderable, terminal) {
				return fmt.Errorf("allowed_order_by_columns alias %q is ambiguous", terminal)
			}
			if err := setOrderAlias(target.Selector.OrderAliases, terminal, spec.FieldPath(column)); err != nil {
				return err
			}
		}
	}
	return nil
}

func orderAlias(source map[string]spec.FieldPath, alias string) (spec.FieldPath, bool) {
	for key, value := range source {
		if strings.EqualFold(key, alias) {
			return value, true
		}
	}
	return "", false
}

func containsFieldPath(source []spec.FieldPath, candidate string) bool {
	for _, item := range source {
		if strings.EqualFold(string(item), candidate) {
			return true
		}
	}
	return false
}

func setOrderAlias(target map[string]spec.FieldPath, alias string, column spec.FieldPath) error {
	for existingAlias, existingColumn := range target {
		if !strings.EqualFold(existingAlias, alias) {
			continue
		}
		if strings.EqualFold(string(existingColumn), string(column)) {
			return nil
		}
		return fmt.Errorf("allowed_order_by_columns alias %q is ambiguous", alias)
	}
	target[alias] = column
	return nil
}

func appendUniqueFieldPath(target []spec.FieldPath, value spec.FieldPath) []spec.FieldPath {
	for _, item := range target {
		if strings.EqualFold(string(item), string(value)) {
			return target
		}
	}
	return append(target, value)
}

func findDirectiveRelation(root, target *spec.View) *spec.Relation {
	if root == nil || target == nil {
		return nil
	}
	for _, relation := range root.Relations {
		if relation == nil {
			continue
		}
		if relation.View == target {
			return relation
		}
		if found := findDirectiveRelation(relation.View, target); found != nil {
			return found
		}
	}
	return nil
}

func findDirectiveView(view *spec.View, target string, visited map[*spec.View]bool) *spec.View {
	if view == nil || visited[view] {
		return nil
	}
	visited[view] = true
	// DQL view-control targets are SQL namespaces. Metadata names are not a
	// fallback because they can collide with a different joined namespace.
	if strings.EqualFold(strings.TrimSpace(view.Namespace), target) {
		return view
	}
	for _, relation := range view.Relations {
		if relation == nil {
			continue
		}
		if found := findDirectiveView(relation.View, target, visited); found != nil {
			return found
		}
	}
	return nil
}

func normalizeViewDirectiveName(value string) string {
	return strings.ToLower(strings.Trim(strings.TrimSpace(value), "`\"'"))
}

func normalizeViewDirectiveValue(value string) string {
	value = strings.TrimSpace(value)
	if len(value) >= 2 {
		first, last := value[0], value[len(value)-1]
		if first == last && (first == '\'' || first == '"' || first == '`') {
			return strings.TrimSpace(value[1 : len(value)-1])
		}
	}
	return strings.Trim(value, "`\"")
}

func isEmptyWarmupIndex(source node.Node) bool {
	literal, ok := source.(*expr.Literal)
	return ok && literal.Kind == "string" && normalizeViewDirectiveValue(literal.Value) == ""
}
