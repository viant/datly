package builder

import (
	"database/sql"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/viant/datly/internal/testharness/sqlite"
	"github.com/viant/datly/spec"
	sqltemplate "github.com/viant/datly/sql/template"
	xmcp "github.com/viant/xdatly/handler/mcp"
	xstate "github.com/viant/xdatly/state"
)

func TestOrderingTemplateSQLite(t *testing.T) {
	for _, method := range []string{"WhenSortedBy", "OrderByUses"} {
		t.Run(method, func(t *testing.T) { testOrderingTemplateSQLite(t, method) })
	}
}

func testOrderingTemplateSQLite(t *testing.T, method string) {
	ctx := t.Context()
	h := sqlite.New(t)
	require.NoError(t, h.ExecStatements(ctx,
		"CREATE TABLE records(id INTEGER PRIMARY KEY)",
		"CREATE TABLE amounts(record_id INTEGER,budget INTEGER)",
		"CREATE INDEX amount_by_record ON amounts(record_id)",
		"INSERT INTO records VALUES(1),(2),(3),(4),(5)",
		"INSERT INTO amounts VALUES(1,21),(1,9),(2,4),(3,NULL),(5,4)",
	))
	source := `SELECT DISTINCT r.id, CASE
#if($View.` + method + `("budget", "id ASC", false))
WHEN 1=1 THEN (SELECT SUM(COALESCE(a.budget,0)) FROM amounts a WHERE a.record_id=r.id)
#end
WHEN 1=1 THEN NULL END AS budget FROM records r`
	evaluator, err := (sqltemplate.Compiler{Source: source, InputType: reflect.TypeFor[struct{}]()}).
		Compile()
	require.NoError(t, err)
	policy := &spec.Selector{AllowOrderBy: true, AllowLimit: true, AllowPage: true,
		Orderable: []spec.FieldPath{"id", "budget"}, OrderAliases: map[string]spec.FieldPath{"total": "budget"}}
	for _, test := range []struct {
		name, order string
		derived     bool
		budget      bool
		want        []int
	}{
		{"ascending", "budget:asc", false, true, []int{4, 3, 2, 5, 1}},
		{"descending", "total:desc", false, true, []int{1, 2, 5, 3, 4}},
		{"explicit ID DESC", "total:desc,id:desc", false, true, []int{1, 5, 2, 3, 4}},
		{"ordinal", "2 DESC", false, true, []int{1, 2, 5, 3, 4}},
		{"by ID", "id:desc", false, false, []int{5, 4, 3, 2, 1}},
		{"derived budget", "total:desc", true, false, []int{1, 2, 3, 4, 5}},
		{"derived ID", "id:desc", true, false, []int{5, 4, 3, 2, 1}},
	} {
		t.Run(test.name, func(t *testing.T) {
			var ids []int
			for page := 1; page <= 3; page++ {
				selector := &xstate.Selector{OrderBy: test.order, Limit: 2, Page: page}
				options := []BuilderOption{WithBuilderSQL(source), WithBuilderTemplate(evaluator),
					WithBuilderInput(reflect.ValueOf(struct{}{})), WithBuilderSelectorPolicy(policy), WithBuilderSelector(selector)}
				if test.derived {
					options = append(options, WithBuilderDerivedSource(), WithBuilderExcludePagination(true))
				}
				query, err := NewBuilder().Build(ctx, options...)
				require.NoError(t, err)
				if test.budget {
					require.Contains(t, query.SQL, "SUM(")
				} else {
					require.NotContains(t, query.SQL, "amounts")
				}
				rows, err := h.DB.QueryContext(ctx, query.SQL, query.Args...)
				require.NoError(t, err)
				for rows.Next() {
					var id int
					var budget sql.NullInt64
					require.NoError(t, rows.Scan(&id, &budget))
					ids = append(ids, id)
					if test.budget {
						expected, visible := map[int]int64{1: 30, 2: 4, 3: 0, 5: 4}[id]
						require.Equal(t, sql.NullInt64{Int64: expected, Valid: visible}, budget)
					}
				}
				require.NoError(t, rows.Err())
				require.NoError(t, rows.Close())
				if test.derived {
					break
				}
			}
			require.Equal(t, test.want, ids)
		})
	}
}

func TestOrderingTemplateRejectsUnstableOrdinals(t *testing.T) {
	const source = `SELECT #if($View.WhenSortedBy("budget", "id ASC", false)) id,budget #else budget,id #end FROM records`
	_, err := (sqltemplate.Compiler{Source: source, InputType: reflect.TypeFor[struct{}]()}).
		Compile()
	require.ErrorContains(t, err, "sort-only branches must preserve SELECT column 1")
}

func TestOrderingTemplateRequiresValidatedSort(t *testing.T) {
	const projection = "SELECT id, budget FROM records"
	for _, order := range []string{"budget:asc,wrong:asc", "3 desc", "budget:asc"} {
		policy := &spec.Selector{AllowOrderBy: true, Orderable: []spec.FieldPath{"id"}}
		if order != "budget:asc" {
			policy.Orderable = append(policy.Orderable, "budget")
		}
		options := &builderOptions{selectorPolicy: policy, selector: &xstate.Selector{OrderBy: order}}
		evaluator := &templateOrdering{projection: projection, options: options}
		enabled, err := evaluator.usesColumn("budget", "id ASC", false)
		require.NoError(t, err, order)
		require.False(t, enabled, order)
		require.Nil(t, evaluator.tieBreaker, order)
	}
}

type orderingMCPContext struct{}

func (orderingMCPContext) Client() xmcp.Client { return nil }

func TestOrderingTemplateHonorsMCPOnly(t *testing.T) {
	const source = `SELECT id,
#if($View.WhenSortedBy("budget", "id ASC", true))
budget AS budget
#else
NULL AS budget
#end
FROM records`
	evaluator, err := (sqltemplate.Compiler{Source: source, InputType: reflect.TypeFor[struct{}]()}).Compile()
	require.NoError(t, err)
	policy := &spec.Selector{AllowOrderBy: true, Orderable: []spec.FieldPath{"id", "budget"}}
	options := []BuilderOption{WithBuilderSQL(source), WithBuilderTemplate(evaluator),
		WithBuilderInput(reflect.ValueOf(struct{}{})), WithBuilderSelectorPolicy(policy),
		WithBuilderSelector(&xstate.Selector{OrderBy: "budget:desc"})}

	restQuery, err := NewBuilder().Build(t.Context(), options...)
	require.NoError(t, err)
	require.Contains(t, restQuery.SQL, "NULL AS budget")
	require.Contains(t, restQuery.SQL, "ORDER BY budget DESC")
	require.NotContains(t, restQuery.SQL, "id ASC")

	mcpQuery, err := NewBuilder().Build(xmcp.WithContext(t.Context(), orderingMCPContext{}), options...)
	require.NoError(t, err)
	require.Contains(t, mcpQuery.SQL, "budget AS budget")
	require.Contains(t, mcpQuery.SQL, "ORDER BY budget DESC, id ASC")
}

func TestAuthoredMCPSortUsesPrivateOutputAndTie(t *testing.T) {
	ctx := t.Context()
	h := sqlite.New(t)
	require.NoError(t, h.ExecStatements(ctx,
		"CREATE TABLE records(id INTEGER PRIMARY KEY, status TEXT, rank INTEGER)",
		"INSERT INTO records VALUES (21,'Live',0),(2,'Live',1),(6,'Live',1),(9,'Available',3)",
	))
	const source = `SELECT id, status,
#if($View.WhenMCPSortedByUsing("status", "sort_key", "id", "ASC"))
rank
#else
0
#end
AS sort_key FROM records`
	evaluator, err := (sqltemplate.Compiler{Source: source, InputType: reflect.TypeFor[struct{}]()}).
		Compile()
	require.NoError(t, err)
	policy := &spec.Selector{AllowOrderBy: true, AllowLimit: true, AllowPage: true,
		Orderable: []spec.FieldPath{"status"}}
	for _, tc := range []struct {
		name, order string
		mcp         bool
		want        []int
	}{
		{"REST lexical", "status ASC", false, []int{9, 2, 6, 21}},
		{"REST private tie", "id ASC", false, nil},
		{"REST private rank", "sort_key ASC", false, nil},
		{"MCP ascending", "status ASC", true, []int{21, 2, 6, 9}},
		{"MCP descending", "status DESC", true, []int{9, 2, 6, 21}},
		{"MCP ordinal", "2 ASC", true, []int{21, 2, 6, 9}},
		{"MCP private tie", "status ASC,id DESC", true, nil},
		{"MCP private rank", "sort_key ASC", true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := ctx
			if tc.mcp {
				ctx = xmcp.WithContext(ctx, orderingMCPContext{})
			}
			var ids []int
			for page := 1; page <= 2; page++ {
				query, err := NewBuilder().Build(ctx, WithBuilderSQL(source), WithBuilderTemplate(evaluator),
					WithBuilderInput(reflect.ValueOf(struct{}{})), WithBuilderSelectorPolicy(policy),
					WithBuilderSelector(&xstate.Selector{OrderBy: tc.order, Limit: 2, Page: page}))
				if tc.want == nil {
					require.ErrorContains(t, err, "not allowed")
					return
				}
				require.NoError(t, err)
				rows, err := h.DB.QueryContext(ctx, query.SQL, query.Args...)
				require.NoError(t, err)
				for rows.Next() {
					var id, rank int
					var status string
					require.NoError(t, rows.Scan(&id, &status, &rank))
					ids = append(ids, id)
				}
				require.NoError(t, rows.Err())
				require.NoError(t, rows.Close())
			}
			require.Equal(t, tc.want, ids)
		})
	}
}

func TestAuthoredMCPSortRejectsRequestDefinedColumns(t *testing.T) {
	const source = `SELECT id, status,
#if($View.WhenMCPSortedByUsing("status", "sort_key", $Unsafe.Tie, "ASC"))
rank
#else
0
#end
AS sort_key FROM records`
	_, err := (sqltemplate.Compiler{Source: source, InputType: reflect.TypeFor[struct{ Tie string }]()}).
		Compile()
	require.ErrorContains(t, err, "requires four string literals")
}
