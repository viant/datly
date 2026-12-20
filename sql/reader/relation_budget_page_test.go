package reader

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/viant/datly/data"
	"github.com/viant/datly/internal/testharness/sqlite"
	"github.com/viant/datly/spec"
	dsql "github.com/viant/datly/sql"
	"github.com/viant/datly/sql/reader/collector"
)

func TestRelationAdaptiveBudgetPreservesChildPageSQLite(t *testing.T) {
	for _, tc := range []struct {
		name         string
		composite    bool
		maxBinds     int
		offset       int
		physicalRows []int
	}{
		{"scalar_page", false, 3, 1, []int{1, 8}},
		{"scalar_past_end", false, 3, 4, []int{0, 8}},
		{"composite_page", true, 5, 1, []int{4, 8}},
		{"composite_past_end", true, 5, 4, []int{4, 8}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			db := sqlite.New(t)
			require.NoError(t, db.ExecStatements(ctx, "CREATE TABLE children(id INTEGER PRIMARY KEY,parent_id INTEGER,tenant_id INTEGER,enabled INTEGER)"))
			for _, tenant := range []int{1, 2} {
				for parent := 1; parent <= 3; parent++ {
					for child := 1; child <= 5; child++ {
						enabled := 1
						if child == 5 {
							enabled = 0
						}
						id := tenant*100 + parent*10 + child
						_, err := db.DB.ExecContext(ctx, "INSERT INTO children VALUES(?,?,?,?)", id, parent, tenant, enabled)
						require.NoError(t, err)
					}
				}
			}
			parentView := &data.View{Spec: spec.View{Name: "parents"}}
			childView := &data.View{Spec: spec.View{
				Name:     "children",
				Source:   &spec.ViewSource{SQL: "SELECT id,parent_id,tenant_id FROM children WHERE $COLUMN_IN AND enabled=:Enabled AND tenant_id=1 ORDER BY id DESC"},
				Selector: &spec.Selector{AllowLimit: true, AllowOffset: true},
			}}
			relation := &data.Relation{Holder: "Children", Cardinality: spec.CardinalityMany,
				On: data.Links{{Column: "id", Field: "ID"}},
				Of: &data.RelationRef{View: childView, On: data.Links{{Column: "parent_id", Field: "ParentID"}}, MatchStrategy: data.MatchSequential},
			}
			if tc.composite {
				// The complete tuple supplies the tenant fence for both relation matching and cache identity.
				relation.On = append(relation.On, &data.Link{Column: "tenant_id", Field: "TenantID"})
				relation.Of.On = append(relation.Of.On, &data.Link{Column: "tenant_id", Field: "TenantID"})
				childView.Spec.Source.SQL = "SELECT id,parent_id,tenant_id FROM children WHERE $COLUMN_IN AND enabled=:Enabled ORDER BY id DESC"
			}
			parentView.Relations = []*data.Relation{relation}
			graph, err := collector.Compile(parentView, map[*data.View]reflect.Type{parentView: reflect.TypeFor[*budgetParent](), childView: reflect.TypeFor[*budgetChild]()})
			require.NoError(t, err)
			parents := []*budgetParent{}
			root := collector.NewCollector(graph.Root, &parents, false)
			recordParent := root.Visitor(ctx)
			scalar := []interface{}{1, 2, 3}
			tuples := [][]interface{}{{1, 1}, {2, 1}, {3, 1}}
			for id := 1; id <= 3; id++ {
				parent := root.NewItem()().(*budgetParent)
				parent.ID, parent.TenantID = id, 1
				require.NoError(t, recordParent(parent))
			}
			root.Fetched()
			sqlComponent := &dsql.SQLComponent{DB: db.DB}
			connection, err := sqlComponent.Resolve(ctx, "")
			require.NoError(t, err)
			dialect := *connection.Dialect
			dialect.MaxPlaceholders = tc.maxBinds
			connection.Dialect = &dialect
			session := &Session{SQL: sqlComponent, Parameters: func(name string) (any, bool, error) { return 1, name == "Enabled", nil }}
			read := &relationRead{
				service: NewService(), ctx: ctx, input: reflect.ValueOf(&struct{}{}), child: root.Relations(nil)[0],
				plan: &ViewPlan{View: childView, Collector: graph.View(childView)}, connection: connection, session: session,
				selector: invocationSelectors{childView: {Limit: 1, Offset: tc.offset}},
			}
			if tc.composite {
				err = read.Read(nil, tuples, []string{"parent_id", "tenant_id"})
			} else {
				err = read.Read(scalar, nil, nil)
			}
			require.NoError(t, err)
			require.Len(t, session.Metrics, 1)
			queries := session.Metrics[0].Executions
			require.Len(t, queries, 2, "only the two accepted budget sub-batches may reach SQL")
			for i, query := range queries {
				var physicalRows int
				require.NoError(t, db.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM ("+query.SQL+") counted", query.Args...).Scan(&physicalRows))
				t.Logf("batch %d binds=%d physicalRows=%d", i, len(query.Args), physicalRows)
				require.LessOrEqual(t, len(query.Args), tc.maxBinds)
				if physicalRows != tc.physicalRows[i] {
					t.Errorf("physical rows in batch %d = %d, want %d", i, physicalRows, tc.physicalRows[i])
				}
			}
			for _, parent := range parents {
				if tc.offset == 4 {
					require.Empty(t, parent.Children)
				} else {
					require.Len(t, parent.Children, 1)
					require.Equal(t, 100+parent.ID*10+3, parent.Children[0].ID)
					require.Equal(t, 1, parent.Children[0].TenantID, "relation membership must not cross tenant keys")
				}
			}
		})
	}
}
