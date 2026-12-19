package reader_test

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/viant/datly/internal/testharness/sqlite"
	"github.com/viant/datly/spec"
	dsql "github.com/viant/datly/sql"
	"github.com/viant/datly/sql/reader"
	"github.com/viant/datly/sql/reader/compiler"
	xexec "github.com/viant/xdatly/exec"
	xstate "github.com/viant/xdatly/state"
)

type pagingBatchChild struct {
	ID       int `sqlx:"id"`
	ParentID int `sqlx:"parent_id"`
}
type pagingBatchParent struct {
	ID       int `sqlx:"id"`
	Children []*pagingBatchChild
}

func scalarBatchFixture(t *testing.T, size int, limit ...int) (*sqlite.Harness, reader.Config) {
	t.Helper()
	db := sqlite.New(t)
	require.NoError(t, db.ExecStatements(t.Context(),
		"CREATE TABLE parents(id INTEGER PRIMARY KEY)",
		"CREATE TABLE children(id INTEGER PRIMARY KEY, parent_id INTEGER)",
		"INSERT INTO parents VALUES (1), (2), (3), (4)",
		"INSERT INTO children SELECT parents.id * 10 + n, parents.id FROM parents CROSS JOIN (SELECT 1 n UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4)",
	))
	children := &spec.View{
		Name: "children", BatchSize: size,
		Source:   &spec.ViewSource{SQL: "SELECT id,parent_id FROM children WHERE $COLUMN_IN ORDER BY id DESC"},
		Selector: &spec.Selector{AllowLimit: true, AllowOffset: true},
	}
	if len(limit) > 0 {
		children.Source.SQL = "SELECT id,parent_id FROM children WHERE $COLUMN_IN"
		children.Selector.DefaultOrder = "id DESC"
		children.Selector.DefaultLimit = limit[0]
		children.Selector.AllowPage = true
	}
	component := &spec.Component{RootView: &spec.View{
		Name: "parents", Source: &spec.ViewSource{SQL: "SELECT id FROM parents WHERE id <= 3 ORDER BY id"},
		Relations: []*spec.Relation{{
			Name: "children", Holder: "Children", Cardinality: spec.CardinalityMany, View: children,
			On: []*spec.RelationLink{{ParentNamespace: "parents", ParentColumn: "id", ChildNamespace: "children", ChildColumn: "parent_id"}},
		}},
	}}
	in, out := reflect.TypeFor[struct{}](), reflect.TypeFor[[]*pagingBatchParent]()
	plan, err := compiler.Compile(compiler.Input{Component: component, InputType: in, OutputType: out, DirectViewType: out})
	require.NoError(t, err)
	return db, reader.Config{Component: component, InputType: in, OutputType: out, Plan: plan, SQL: &dsql.SQLComponent{DB: db.DB}}
}

func TestScalarRelationBatchPagingSQLite(t *testing.T) {
	for _, size := range []int{1, 2, 3} {
		t.Run(fmt.Sprintf("batch_%d", size), func(t *testing.T) {
			db, cfg := scalarBatchFixture(t, size)
			execution, err := reader.NewExecution(cfg)
			require.NoError(t, err)
			for _, offset := range []int{1, 4} {
				t.Run(fmt.Sprintf("offset_%d", offset), func(t *testing.T) {
					ec := xexec.New()
					ctx := xexec.WithContext(t.Context(), ec)
					selectors := xstate.Selectors{&xstate.NamedSelector{Name: "children", Selector: xstate.Selector{Limit: 1, Offset: offset}}}
					result, err := execution.ReadResult(ctx, &struct{}{}, sourceGuardBinder{selectors}, nil)
					require.NoError(t, err)
					parents := result.Data.([]*pagingBatchParent)
					require.Len(t, parents, 3)
					for i, p := range parents {
						require.Equal(t, i+1, p.ID)
						if offset == 4 {
							require.Empty(t, p.Children)
							continue
						}
						require.Len(t, p.Children, 1)
						require.Equal(t, p.ID*10+3, p.Children[0].ID)
					}
					var queries, singletonQueries int
					for _, metric := range ec.Metrics {
						if metric.View != "children" {
							continue
						}
						for _, query := range metric.Executions {
							// Count the physical rows independently of the attachment matcher.
							var count int
							require.NoError(t, db.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM ("+query.SQL+") batch", query.Args...).Scan(&count))
							t.Logf("child query with %d parent keys returned %d SQL rows", len(query.Args), count)
							queries++
							if len(query.Args) == 1 {
								singletonQueries++
								if offset == 4 {
									require.Zero(t, count)
								} else {
									require.Equal(t, 1, count)
								}
							}
						}
					}
					require.Equal(t, (len(parents)+size-1)/size, queries)
					switch size {
					case 1:
						require.Equal(t, 3, singletonQueries)
					case 2:
						require.Equal(t, 1, singletonQueries)
					case 3:
						require.Zero(t, singletonQueries)
					}
				})
			}
		})
	}
}

func TestBoundedScalarRelationPagesSQLite(t *testing.T) {
	db, cfg := scalarBatchFixture(t, 2, 2)
	e, err := reader.NewExecution(cfg)
	require.NoError(t, err)
	for _, tc := range []struct {
		name                      string
		limit, page, first, count int
	}{
		{"default", 0, 0, 4, 2}, {"capped", 1000, 2, 2, 2}, {"narrow", 1, 3, 2, 1}, {"past end", 1, 5, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ec := xexec.New()
			ctx := xexec.WithContext(t.Context(), ec)
			var selectors xstate.Selectors
			if tc.limit != 0 {
				selectors = xstate.Selectors{&xstate.NamedSelector{Name: "children", Selector: xstate.Selector{Limit: tc.limit, Page: tc.page}}}
			}
			result, err := e.ReadResult(ctx, &struct{}{}, sourceGuardBinder{selectors}, nil)
			require.NoError(t, err)
			parents := result.Data.([]*pagingBatchParent)
			require.Len(t, parents, 3)
			for _, p := range parents {
				require.Len(t, p.Children, tc.count)
				for i, c := range p.Children {
					require.Equal(t, p.ID*10+tc.first-i, c.ID)
				}
			}
			var reads, total int
			for _, metric := range ec.Metrics {
				if metric.View != "children" {
					continue
				}
				for _, query := range metric.Executions {
					if len(query.Args) > 1 {
						require.Contains(t, query.SQL, "UNION ALL")
						require.Regexp(t, `(?i)AS relation_page\s+ORDER BY id DESC$`, query.SQL)
					}
					var rows int
					require.NoError(t, db.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM ("+query.SQL+") batch", query.Args...).Scan(&rows))
					reads++
					total += rows
				}
			}
			require.Equal(t, 2, reads)
			require.Equal(t, len(parents)*tc.count, total)
		})
	}
}

// The first parent key intentionally equals the caller's scope argument.
// A substituted key must never replace a same-valued independent binding.
func TestBoundedRelationKeepsScopeBindingSQLite(t *testing.T) {
	_, cfg := scalarBatchFixture(t, 3, 2)
	child := cfg.Component.RootView.Relations[0].View
	child.Source.SQL = "SELECT id,parent_id FROM children WHERE $COLUMN_IN AND :Actor = 1"
	plan, err := compiler.Compile(compiler.Input{Component: cfg.Component, InputType: cfg.InputType, OutputType: cfg.OutputType, DirectViewType: cfg.OutputType})
	require.NoError(t, err)
	cfg.Plan = plan
	e, err := reader.NewExecution(cfg)
	require.NoError(t, err)
	for _, actor := range []int{1, 2, 1} {
		result, err := e.Read(t.Context(), &struct{}{}, sourceGuardBinder{}, func(name string) (any, bool, error) { return actor, name == "Actor", nil })
		require.NoError(t, err)
		parents := result.([]*pagingBatchParent)
		require.Len(t, parents, 3)
		for _, p := range parents {
			if actor == 1 {
				require.Len(t, p.Children, 2)
			} else {
				require.Empty(t, p.Children)
			}
		}
	}
}
