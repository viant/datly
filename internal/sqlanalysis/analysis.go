package sqlanalysis

import (
	"fmt"
	"reflect"
	"strings"

	sqlmacro "github.com/viant/datly/sql/macro"
	"github.com/viant/parsly"
	"github.com/viant/sqlparser"
	"github.com/viant/sqlparser/expr"
	"github.com/viant/sqlparser/node"
	"github.com/viant/sqlparser/query"
	sqlsource "github.com/viant/sqlparser/source"
	veltyexpr "github.com/viant/velty/ast/expr"
	veltyparser "github.com/viant/velty/parser"
)

// InputValidator checks declared value operands without evaluating template code.
type InputValidator func(*veltyexpr.Select) (string, error)

// SQL returns an analysis-only copy. Predicate bodies never supply column or
// table authority, and no template code is executed here.
func SQL(source string, validate InputValidator) (string, error) {
	text, _, err := prepare(source, validate, false)
	return text, err
}

// DeclarationSQL gives declaration analysis the projection and source shape of
// runtime tuple predicates. The declaration compiler retains the authored SQL.
func DeclarationSQL(source string, templateExpressions sqlparser.Option) (string, error) {
	text, _, err := prepare(source, nil, true, templateExpressions)
	return text, err
}

// Parse retains the checked top-level AST, so consumers do not parse the same
// predicate-masked statement a second time after scope validation.
func Parse(source string, validate InputValidator) (string, *query.Select, error) {
	return parse(source, validate, false)
}

// Checked retains complete checked nested query ASTs for source-invariant
// projection consumers. It does not establish a particular projection's
// eligibility; the consumer must still prove a complete SELECT output contract.
func Checked(source string, validate InputValidator) (string, *query.Select, error) {
	return parse(source, validate, true)
}

func parse(source string, validate InputValidator, checkPlain bool) (string, *query.Select, error) {
	text, parsed, err := prepare(source, validate, false)
	if err != nil {
		return "", nil, err
	}
	if parsed == nil {
		parsed, err = sqlparser.ParseQuery(unwrapAnalysisSQL(text), sqlparser.WithStructuralValidation())
		if err == nil && checkPlain && parsed != nil {
			err = validateAnalysisPredicates(parsed, nil, nil)
		}
	}
	return text, parsed, err
}

func prepare(SQL string, validate InputValidator, allowCompositeIn bool, options ...sqlparser.Option) (string, *query.Select, error) {
	// Parent-key calls are relation predicates, not projection identity. Use
	// the canonical macro parser only in this detached analysis copy.
	var err error
	SQL, _, err = sqlmacro.StripParentKeyCalls(SQL)
	if err != nil {
		return "", nil, err
	}

	prefix := "__datly_analysis_predicate_"
	for strings.Contains(SQL, prefix) {
		prefix += "_"
	}
	markers := map[string]string{}
	values := map[string]string{}
	var result strings.Builder
	previous := 0
	hasTemplate := false
	input := []byte(SQL)
	scanner := sqlsource.NewCodeScanner(SQL, 0)
	for pos, ok := scanner.Next(); ok; pos, ok = scanner.Next() {
		if pos < previous || SQL[pos] != '$' {
			continue
		}
		hasTemplate = true
		if strings.HasPrefix(SQL[pos:], "$Unsafe.") {
			return "", nil, fmt.Errorf("unsupported dynamic SQL structure at byte %d: Unsafe SQL fragments have no static identity", pos)
		}
		if !strings.HasPrefix(SQL[pos:], "${") && !strings.HasPrefix(SQL[pos:], "$predicate.") && !strings.HasPrefix(SQL[pos:], "$criteria.") {
			continue
		}
		cursor := parsly.NewCursor("", input, 0)
		cursor.Pos = pos + 1
		selector, err := veltyparser.MatchSelector(cursor)
		if err != nil {
			return "", nil, fmt.Errorf("malformed SQL template at byte %d: %w", pos, err)
		}
		if method, ok := selector.X.(*veltyexpr.Select); selector.ID == "criteria" && ok {
			isPredicate := true
			var predicateErr error
			switch method.ID {
			case "In":
				predicateErr = validateCriteriaIn(method, validate)
			case "CompositeIn":
				isPredicate = allowCompositeIn
				if isPredicate {
					predicateErr = validateCompositeIn(method)
				}
			default:
				isPredicate = false
			}
			if predicateErr != nil {
				return "", nil, fmt.Errorf("static criteria.%s at byte %d: %w", method.ID, pos, predicateErr)
			}
			if isPredicate {
				// These calls emit SQL conditions. Their arguments contribute
				// no projection or table metadata.
				marker := fmt.Sprintf("%s%d", prefix, len(markers))
				markers[marker] = ""
				result.WriteString(SQL[previous:pos])
				result.WriteString(" (" + marker + " = 1) ")
				previous = cursor.Pos
				continue
			}
		}
		if selector.ID != "predicate" {
			var path string
			if selector.ID == "criteria" {
				// AppendBinding always emits a bound value, never SQL identity.
				// Inspect its call shape without evaluating the operand. The
				// existing AST value-position checks still constrain placement.
				bound, err := appendBindingCall(selector)
				if err != nil {
					return "", nil, fmt.Errorf("%w at byte %d", err, pos)
				}
				if !bound {
					return "", nil, fmt.Errorf("unsupported SQL criteria call at byte %d", pos)
				}
				path = "criteria.AppendBinding"
			} else {
				if validate == nil {
					return "", nil, fmt.Errorf("unsupported dynamic SQL structure at byte %d: input declaration context is unavailable", pos)
				}
				path, err = validate(selector)
				if err != nil {
					return "", nil, fmt.Errorf("static SQL input at byte %d: %w", pos, err)
				}
			}
			marker := fmt.Sprintf(":%svalue_%d", prefix, len(values))
			values[marker] = path
			result.WriteString(SQL[previous:pos])
			result.WriteString(marker)
			previous = cursor.Pos
			continue
		}
		keyword, err := predicateAnalysisKeyword(selector)
		if err != nil {
			return "", nil, fmt.Errorf("unsupported dynamic SQL structure at byte %d: %w", pos, err)
		}
		marker := fmt.Sprintf("%s%d", prefix, len(markers))
		markers[marker] = keyword
		result.WriteString(SQL[previous:pos])
		result.WriteString(" " + keyword + " (" + marker + " = 1) ")
		previous = cursor.Pos
	}
	if !hasTemplate {
		return SQL, nil, nil
	}
	result.WriteString(SQL[previous:])
	analysis := result.String()
	parsed, err := parsePreparedQuery(unwrapAnalysisSQL(analysis), options...)
	if err != nil {
		return "", nil, fmt.Errorf("parse static SQL with predicate clauses: %w", err)
	}
	if err := validateAnalysisPredicates(parsed, markers, values, options...); err != nil {
		return "", nil, err
	}
	return analysis, parsed, nil
}

func validateCriteriaIn(method *veltyexpr.Select, validate InputValidator) error {
	call, ok := method.X.(*veltyexpr.Call)
	if !ok || len(call.Args) != 2 || call.X != nil {
		return fmt.Errorf("requires two arguments and no chained access")
	}
	column, ok := call.Args[0].(*veltyexpr.Literal)
	if !ok || column.RType != reflect.TypeFor[string]() {
		return fmt.Errorf("column must be a static qualified identifier")
	}
	// Let the SQL parser recognize the authored operand, including native
	// function expressions. This statement is analysis-only; executable SQL
	// and its bound values remain untouched.
	parsed, err := sqlparser.ParseQuery("SELECT 1 WHERE "+column.Value+" IN (NULL)", sqlparser.WithStructuralValidation())
	if err != nil {
		return fmt.Errorf("invalid static criteria operand: %w", err)
	}
	if parsed.Qualify == nil || parsed.From.X != nil || len(parsed.Joins) != 0 || parsed.Union != nil || len(parsed.GroupBy) != 0 || parsed.Having != nil || parsed.QualifyClause != nil || len(parsed.OrderBy) != 0 || parsed.Limit != nil || parsed.Offset != nil {
		return fmt.Errorf("criteria operand must not change statement structure")
	}
	condition, ok := parsed.Qualify.X.(*expr.Binary)
	if !ok || !strings.EqualFold(condition.Normalize().Op, "IN") {
		return fmt.Errorf("criteria operand must be a single SQL value expression")
	}
	value, ok := call.Args[1].(*veltyexpr.Select)
	if !ok {
		return fmt.Errorf("values must be an input reference")
	}
	for current := value; current != nil; {
		if current.ID == "" {
			return fmt.Errorf("values must be an input reference")
		}
		if current.X == nil {
			break
		}
		next, ok := current.X.(*veltyexpr.Select)
		if !ok {
			return fmt.Errorf("values must not evaluate a function or index")
		}
		current = next
	}
	if validate != nil {
		_, err := validate(value)
		return err
	}
	return nil
}

func predicateAnalysisKeyword(selector *veltyexpr.Select) (string, error) {
	method, ok := selector.X.(*veltyexpr.Select)
	if !ok {
		return "", fmt.Errorf("predicate requires a recognized condition expression")
	}
	call, ok := method.X.(*veltyexpr.Call)
	if !ok {
		return "", fmt.Errorf("predicate method %s requires a call", method.ID)
	}
	if call.X == nil {
		switch method.ID {
		case "FilterGroup", "ExpandWith":
			if len(call.Args) == 2 {
				return "", nil
			}
		case "Expand":
			if len(call.Args) == 1 {
				return "", nil
			}
		}
	}
	if method.ID != "Builder" || len(call.Args) != 0 {
		return "", fmt.Errorf("unsupported predicate method %s", method.ID)
	}
	for call.X != nil {
		method, ok = call.X.(*veltyexpr.Select)
		if !ok {
			break
		}
		call, ok = method.X.(*veltyexpr.Call)
		if !ok {
			break
		}
		switch method.ID {
		case "Combine", "CombineAnd", "CombineOr":
			continue
		case "And", "Or":
			if len(call.Args) != 0 {
				return "", fmt.Errorf("predicate %s takes no arguments", method.ID)
			}
		case "Build":
			if len(call.Args) == 1 && call.X == nil {
				literal, ok := call.Args[0].(*veltyexpr.Literal)
				if ok && literal.RType == reflect.TypeFor[string]() {
					keyword := strings.ToUpper(strings.TrimSpace(literal.Value))
					switch keyword {
					case "", "WHERE", "HAVING", "AND", "OR":
						return keyword, nil
					}
				}
			}
			return "", fmt.Errorf("predicate Build requires a static WHERE, HAVING, AND, OR or empty keyword")
		default:
			return "", fmt.Errorf("unsupported predicate builder method %s", method.ID)
		}
	}
	return "", fmt.Errorf("predicate builder must end in Build")
}

func parsePreparedQuery(source string, options ...sqlparser.Option) (*query.Select, error) {
	return sqlparser.ParseQuery(source, append([]sqlparser.Option{sqlparser.WithStructuralValidation()}, options...)...)
}

func validateAnalysisPredicates(parsed *query.Select, markers map[string]string, values map[string]string, options ...sqlparser.Option) error {
	seen := map[string]bool{}
	seenValues := map[string]bool{}
	var conditions func(node.Node, string)
	conditions = func(value node.Node, clause string) {
		sqlparser.Traverse(value, func(n node.Node) bool {
			switch actual := n.(type) {
			case []node.Node:
				for _, child := range actual {
					conditions(child, clause)
				}
				return false
			case *expr.Binary:
				// Traverse stops a binary sibling when its left visitor returns
				// false. Visit both operands explicitly across CASE boundaries.
				conditions(actual.X, clause)
				conditions(actual.Y, clause)
				return false
			case *expr.Switch:
				// Only searched WHEN expressions are predicate conditions. A
				// simple CASE selector/values and all results remain operands.
				simple := len(actual.Cases) > 0 && actual.Cases[0] != nil && actual.Cases[0].Y == nil
				for _, branch := range actual.Cases {
					if branch == nil {
						continue
					}
					scope := "CASE"
					if !simple && branch.Y != nil {
						scope = "WHEN"
					}
					conditions(branch.X.X, scope)
					conditions(branch.Y, "CASE")
				}
				return false
			case *query.Select, *expr.Raw:
				// A subquery has its own clause boundaries.
				return false
			case *expr.Ident:
				if keyword, ok := markers[actual.Name]; ok && (clause == "WHERE" || clause == "HAVING" || clause == "ON" || clause == "WHEN") && (keyword != "WHERE" && keyword != "HAVING" || keyword == clause) {
					seen[actual.Name] = true
				}
			case *expr.Placeholder:
				if _, ok := values[actual.Name]; ok {
					seenValues[actual.Name] = true
				}
			}
			return true
		})
	}
	var walk func(node.Node, int) error
	walk = func(value node.Node, depth int) error {
		if depth > 32 {
			return fmt.Errorf("static SQL projection is recursive")
		}
		var walkErr error
		sqlparser.Traverse(value, func(n node.Node) bool {
			if walkErr != nil {
				return false
			}
			switch actual := n.(type) {
			case *query.Select:
				if walkErr = validateAnalysisSource(actual.From.X); walkErr != nil {
					return false
				}
				conditions(actual.Qualify, "WHERE")
				conditions(actual.Having, "HAVING")
				conditions(actual.QualifyClause, "QUALIFY")
				for _, join := range actual.Joins {
					if walkErr = validateAnalysisSource(join.With); walkErr != nil {
						return false
					}
					conditions(join.On, "ON")
				}
				for _, item := range actual.List {
					if item != nil && item.Alias != "" {
						// A fixed alias names an output slot; the operand never
						// supplies source-column authority.
						conditions(item.Expr, "SELECT")
					}
					if item != nil && item.Alias == "" && sqlsource.Token("$").Contains(sqlparser.Stringify(item.Expr)) {
						walkErr = fmt.Errorf("unsupported dynamic SQL structure: projection has no static output name")
						return false
					}
				}
				// SQLParser's generic traversal does not visit CTE declarations.
				for _, with := range actual.WithSelects {
					nested, err := parsePreparedQuery(unwrapAnalysisSQL(with.Raw), options...)
					if err != nil {
						walkErr = err
						return false
					}
					if walkErr = walk(nested, depth+1); walkErr != nil {
						return false
					}
					with.X = nested
				}
			case *expr.Raw:
				raw := unwrapAnalysisSQL(actual.Raw)
				if isAnalysisQuery(raw) {
					nested, err := parsePreparedQuery(raw, options...)
					if err != nil {
						walkErr = err
					} else {
						walkErr = walk(nested, depth+1)
						if walkErr == nil {
							actual.X = nested
						}
					}
				}
				return false
			case []node.Node:
				for _, child := range actual {
					if walkErr = walk(child, depth+1); walkErr != nil {
						break
					}
				}
				return false
			}
			return true
		})
		return walkErr
	}
	if err := walk(parsed, 0); err != nil {
		return fmt.Errorf("parse static SQL predicate scope: %w", err)
	}
	for marker := range markers {
		if !seen[marker] {
			return fmt.Errorf("unsupported dynamic SQL structure: predicate template must occur in a WHERE, HAVING, JOIN ON or searched CASE WHEN condition")
		}
	}
	for marker, path := range values {
		if !seenValues[marker] {
			return fmt.Errorf("unsupported dynamic SQL structure: input %s must occur in a value operand, not a table, column or clause identity", path)
		}
	}
	return nil
}

func unwrapAnalysisSQL(SQL string) string {
	for {
		SQL = strings.TrimSpace(SQL)
		group, end, ok := sqlsource.ReadGroupString(SQL, 0, '(', ')')
		if !ok || end != len(SQL) {
			return SQL
		}
		SQL = group[1 : len(group)-1]
	}
}

func isAnalysisQuery(SQL string) bool {
	scanner := sqlsource.NewCodeScanner(SQL, 0)
	for pos, ok := scanner.Next(); ok; pos, ok = scanner.Next() {
		if sqlsource.IsWhitespace(SQL[pos]) {
			continue
		}
		upper := strings.ToUpper(SQL[pos:])
		return sqlsource.FindCodeToken(upper, "SELECT", 0) == 0 || sqlsource.FindCodeToken(upper, "WITH", 0) == 0
	}
	return false
}

func validateAnalysisSource(value node.Node) error {
	if value == nil {
		return nil
	}
	SQL := sqlparser.Stringify(value)
	if !isAnalysisQuery(unwrapAnalysisSQL(SQL)) && sqlsource.Token("$").Contains(SQL) {
		return fmt.Errorf("unsupported dynamic SQL structure: source has no static table identity")
	}
	return nil
}

// appendBindingCall recognizes the native bound-value operation without
// evaluating its argument. SQL AST validation still owns legal placement.
func appendBindingCall(selector *veltyexpr.Select) (bool, error) {
	if selector == nil || selector.ID != "criteria" {
		return false, nil
	}
	method, ok := selector.X.(*veltyexpr.Select)
	if !ok || method.ID != "AppendBinding" {
		return false, nil
	}
	call, ok := method.X.(*veltyexpr.Call)
	if !ok || len(call.Args) != 1 || call.X != nil {
		return false, fmt.Errorf("AppendBinding requires one argument and no chained access")
	}
	return true, nil
}
