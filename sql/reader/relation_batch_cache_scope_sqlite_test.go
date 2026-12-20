package reader_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/viant/datly/bootstrap/cacheconfig"
	"github.com/viant/datly/data"
	dexec "github.com/viant/datly/exec"
	"github.com/viant/datly/spec"
	"github.com/viant/datly/sql/reader"
	sqlxread "github.com/viant/sqlx/io/read"
	"github.com/viant/sqlx/io/read/cache"
	xexec "github.com/viant/xdatly/exec"
	xstate "github.com/viant/xdatly/state"
)

func TestSingletonBatchCacheScopeSQLite(t *testing.T) {
	for _, mode := range []string{"lazy", "warm", "bounded lazy", "bounded warm"} {
		for _, offset := range []int{2, 5} {
			t.Run(fmt.Sprintf("%s/%d", mode, offset), func(t *testing.T) {
				var limit []int
				if mode == "bounded lazy" || mode == "bounded warm" {
					limit = []int{2}
				}
				h, cfg := scalarBatchFixture(t, 2, limit...)
				view := cfg.Plan.Root.View.Relations[0].Of.View
				if mode == "warm" || mode == "bounded warm" {
					view.Cache = &data.Cache{Warmup: &spec.CacheWarmupSettings{IndexColumn: "parent_id"}}
				}
				native, err := (cacheconfig.Config{Identity: "batch/children", Settings: &spec.CacheSettings{Enabled: true, Location: t.TempDir(), TTL: "1m"}}).New()
				require.NoError(t, err)
				cfg.ReadCaches = map[*data.View]cache.Cache{view: native}
				execution, err := reader.NewExecution(cfg)
				require.NoError(t, err)
				binder := sourceGuardBinder{xstate.Selectors{&xstate.NamedSelector{Name: "children", Selector: xstate.Selector{Limit: 1, Offset: offset}}}}
				if mode == "warm" || mode == "bounded warm" {
					count, err := execution.Warmup(t.Context(), dexec.ReaderWarmupInvocation{Input: &struct{}{}, Request: dexec.ReaderWarmupRequest{View: "children"}})
					require.NoError(t, err)
					require.Equal(t, 4, count)
				}
				read := func(scope *sqlxread.QueryScope) ([]*pagingBatchParent, []cache.ParmetrizedQuery, *xexec.Context, error) {
					ec := xexec.New()
					ctx := xexec.WithContext((dexec.ReaderOptions{QueryScope: scope}).Context(t.Context()), ec)
					result, err := execution.ReadResult(ctx, &struct{}{}, binder, nil)
					var queries []cache.ParmetrizedQuery
					for _, metric := range ec.Metrics {
						for _, q := range metric.Executions {
							queries = append(queries, cache.ParmetrizedQuery{SQL: q.SQL, Args: q.Args})
						}
					}
					if err != nil {
						return nil, queries, ec, err
					}
					return result.Data.([]*pagingBatchParent), queries, ec, nil
				}
				check := func(rows []*pagingBatchParent) {
					require.Len(t, rows, 3)
					for _, p := range rows {
						if offset == 5 {
							require.Empty(t, p.Children)
						} else {
							require.Len(t, p.Children, 1)
							require.Equal(t, p.ID*10+2, p.Children[0].ID)
						}
					}
				}
				first, queries, ec, err := read(nil)
				require.NoError(t, err)
				check(first)
				require.Len(t, queries, 3)
				if mode == "warm" || mode == "bounded warm" {
					for _, m := range ec.Metrics {
						if m.View == "children" {
							for _, q := range m.Executions {
								require.True(t, q.CacheStats.FoundWarmup)
							}
						}
					}
				}
				scope, err := sqlxread.NewQueryScope(queries)
				require.NoError(t, err)
				require.NoError(t, h.ExecStatements(t.Context(), "DROP TABLE children"))
				second, _, _, err := read(scope)
				require.NoError(t, err)
				check(second)
				// Captured from the same SQLite read with the pre-change reader.
				oldQueries := append([]cache.ParmetrizedQuery(nil), queries...)
				changed := 0
				for i, q := range queries {
					if len(q.Args) == 1 {
						oldQueries[i].SQL = "SELECT id,parent_id FROM children WHERE children.parent_id IN (?) ORDER BY id DESC"
						require.NotEqual(t, q.SQL, oldQueries[i].SQL)
						changed++
					}
				}
				require.Equal(t, 1, changed)
				denied, err := sqlxread.NewQueryScope(oldQueries)
				require.NoError(t, err)
				_, _, _, err = read(denied)
				require.ErrorIs(t, err, sqlxread.ErrQueryOutsideScope)
			})
		}
	}
}
