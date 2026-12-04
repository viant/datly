package reader_test

import (
	"context"
	"database/sql"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/viant/datly/exec"
	"github.com/viant/datly/internal/testharness/sqlite"
	"github.com/viant/datly/spec"
	dsql "github.com/viant/datly/sql"
	"github.com/viant/datly/sql/reader"
	"github.com/viant/datly/sql/reader/compiler"
	xhandler "github.com/viant/xdatly/handler"
	xreader "github.com/viant/xdatly/reader"
)

type dependencyParent struct {
	ID           int                       `sqlx:"id"`
	Waiting      []*dependencyWaiting      `view:"waiting,publishParent=true" on:"ID:id=ID:id" sql:"SELECT id FROM waiting WHERE $COLUMN_IN"`
	Prerequisite []*dependencyPrerequisite `view:"prerequisite" on:"ID:id=ID:id" sql:"SELECT id FROM prerequisite WHERE $COLUMN_IN"`
}

type dependencyWaiting struct {
	ID int `sqlx:"id"`
}

type dependencyPrerequisite struct {
	ID         int                `sqlx:"id"`
	Descendant []*scheduledLookup `view:"descendant" on:"ID:id=ID:id" sql:"SELECT id FROM descendant WHERE $COLUMN_IN"`
}

type checkDependencyHolder struct{}

func (r *dependencyWaiting) OnFetch(ctx context.Context) error {
	expectPresent, check := ctx.Value(checkDependencyHolder{}).(bool)
	if !check {
		return nil
	}
	parent, ok := ctx.Value(reflect.TypeFor[*dependencyParent]()).(*dependencyParent)
	if !ok || parent.ID != r.ID {
		return fmt.Errorf("waiting row %d did not receive its parent", r.ID)
	}
	if expectPresent && (len(parent.Prerequisite) != 1 || len(parent.Prerequisite[0].Descendant) != 1) {
		return fmt.Errorf("prerequisite and descendant are not attached for row %d", r.ID)
	}
	if !expectPresent && len(parent.Prerequisite) != 0 {
		return fmt.Errorf("pruned prerequisite ran for row %d", r.ID)
	}
	sync := ctx.Value(xhandler.DataSyncKey).(*xhandler.DataSync)
	if sync.Get("Prerequisite") != nil {
		return fmt.Errorf("prerequisite is still locked for row %d", r.ID)
	}
	sync.Wait("Prerequisite")
	return nil
}

var dependencyTarget = exec.ComponentTarget{
	Component: spec.Key{Kind: spec.KindComponent, Scope: "example.com/dependencies", Name: "Parents"},
	Route:     spec.RouteRef{Method: "GET", Path: "/parents"},
}

func dependencyFixture(t testing.TB, workers, connections int, configured bool) (*reader.Execution, *sql.DB) {
	t.Helper()
	fixture := sqlite.New(t)
	fixture.DB.SetMaxOpenConns(connections)
	require.NoError(t, fixture.ExecStatements(context.Background(),
		"CREATE TABLE parents(id INTEGER)", "INSERT INTO parents VALUES(1),(2)",
		"CREATE TABLE waiting(id INTEGER)", "INSERT INTO waiting VALUES(1),(2)",
		"CREATE TABLE prerequisite(id INTEGER)", "INSERT INTO prerequisite VALUES(1),(2)",
		"CREATE TABLE descendant(id INTEGER)", "INSERT INTO descendant VALUES(1),(2)",
	))
	output := reflect.TypeFor[[]*dependencyParent]()
	input := reflect.TypeFor[struct{}]()
	component := &spec.Component{Key: dependencyTarget.Component, RootView: &spec.View{Name: "parents", Source: &spec.ViewSource{SQL: "SELECT id FROM parents ORDER BY id"}}}
	plan, err := compiler.Compile(compiler.Input{Component: component, InputType: input, OutputType: output, DirectViewType: output})
	require.NoError(t, err)
	config := reader.Config{Component: component, InputType: input, OutputType: output, Plan: plan, SQL: &dsql.SQLComponent{DB: fixture.DB}}
	if configured {
		config.RelationDependencies = []reader.RelationDependency{{Relation: "Waiting", DependsOn: "Prerequisite"}}
	}
	execution, err := reader.NewExecution(config, reader.WithRelationFetchConcurrency(workers))
	require.NoError(t, err)
	return execution, fixture.DB
}

func TestRelationDependencyAttachesPrerequisiteDescendantsSQLite(t *testing.T) {
	for _, widths := range [][2]int{{1, 1}, {2, 1}, {1, 2}, {4, 2}} {
		t.Run(fmt.Sprintf("workers=%d/connections=%d", widths[0], widths[1]), func(t *testing.T) {
			execution, db := dependencyFixture(t, widths[0], widths[1], true)
			t.Run("concurrent sessions", func(t *testing.T) {
				for i := 0; i < 4; i++ {
					t.Run(fmt.Sprint(i), func(t *testing.T) {
						t.Parallel()
						ctx, cancel := context.WithTimeout(context.WithValue(t.Context(), checkDependencyHolder{}, true), 5*time.Second)
						defer cancel()
						var queries atomic.Int32
						guarded := execution.WithQueryGuard(func(context.Context, *sql.DB, *xreader.ParameterizedQuery) error {
							queries.Add(1)
							return nil
						})
						got, err := guarded.Read(ctx, &struct{}{}, nil, nil)
						require.NoError(t, err)
						require.EqualValues(t, 4, queries.Load())
						rows := got.([]*dependencyParent)
						require.Len(t, rows, 2)
						for i, row := range rows {
							require.Equal(t, i+1, row.ID)
							require.Equal(t, row.ID, row.Waiting[0].ID)
							require.Equal(t, row.ID, row.Prerequisite[0].Descendant[0].ID)
						}
					})
				}
			})
			require.Zero(t, db.Stats().InUse)
		})
	}
}

func TestRelationDependencyPrunedPrerequisiteDoesNotReadSQLite(t *testing.T) {
	execution, db := dependencyFixture(t, 1, 1, true)
	ctx, err := exec.EnterRelationSelection(t.Context(), dependencyTarget, exec.NewRelationSelection(dependencyTarget, "parents", "Waiting"))
	require.NoError(t, err)
	ctx = context.WithValue(ctx, checkDependencyHolder{}, false)
	guarded := execution.WithQueryGuard(func(_ context.Context, _ *sql.DB, query *xreader.ParameterizedQuery) error {
		if strings.Contains(query.Query, "FROM prerequisite") || strings.Contains(query.Query, "FROM descendant") {
			return fmt.Errorf("pruned query executed: %s", query.Query)
		}
		return nil
	})
	got, err := guarded.Read(ctx, &struct{}{}, nil, nil)
	require.NoError(t, err)
	for _, row := range got.([]*dependencyParent) {
		require.Empty(t, row.Prerequisite)
		require.Len(t, row.Waiting, 1)
	}
	require.Zero(t, db.Stats().InUse)
}

func TestRelationDependencySelectedButEmptyPrerequisiteUnlocksSQLite(t *testing.T) {
	execution, db := dependencyFixture(t, 1, 1, true)
	_, err := db.ExecContext(t.Context(), "DELETE FROM prerequisite")
	require.NoError(t, err)
	ctx := context.WithValue(t.Context(), checkDependencyHolder{}, false)
	got, err := execution.Read(ctx, &struct{}{}, nil, nil)
	require.NoError(t, err)
	for _, row := range got.([]*dependencyParent) {
		require.Empty(t, row.Prerequisite)
		require.Len(t, row.Waiting, 1)
	}
	require.Zero(t, db.Stats().InUse)
}

func TestRelationDependencyFailedDescendantNeverReadsDependentSQLite(t *testing.T) {
	execution, db := dependencyFixture(t, 2, 1, true)
	var waitingQueries atomic.Int32
	failure := fmt.Errorf("descendant rejected")
	guarded := execution.WithQueryGuard(func(_ context.Context, _ *sql.DB, query *xreader.ParameterizedQuery) error {
		if strings.Contains(query.Query, "FROM waiting") {
			waitingQueries.Add(1)
		}
		if strings.Contains(query.Query, "FROM descendant") {
			return failure
		}
		return nil
	})
	_, err := guarded.Read(t.Context(), &struct{}{}, nil, nil)
	require.ErrorContains(t, err, failure.Error())
	require.Zero(t, waitingQueries.Load())
	require.Zero(t, db.Stats().InUse)
	_, err = execution.Read(context.WithValue(t.Context(), checkDependencyHolder{}, true), &struct{}{}, nil, nil)
	require.NoError(t, err)
}

func BenchmarkRelationDependencySQLite(b *testing.B) {
	for _, rows := range []int{2, 512} {
		for _, configured := range []bool{false, true} {
			b.Run(fmt.Sprintf("rows=%d/edge=%v", rows, configured), func(b *testing.B) {
				execution, db := dependencyFixture(b, 1, 1, configured)
				if rows > 2 {
					for _, table := range []string{"parents", "waiting", "prerequisite", "descendant"} {
						query := fmt.Sprintf("WITH RECURSIVE ids(id) AS (SELECT 3 UNION ALL SELECT id+1 FROM ids WHERE id<%d) INSERT INTO %s SELECT id FROM ids", rows, table)
						_, err := db.Exec(query)
						require.NoError(b, err)
					}
				}
				var queries atomic.Int64
				guarded := execution.WithQueryGuard(func(context.Context, *sql.DB, *xreader.ParameterizedQuery) error {
					queries.Add(1)
					return nil
				})
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := guarded.Read(context.Background(), &struct{}{}, nil, nil); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(queries.Load())/float64(b.N), "queries/op")
			})
		}
	}
}
