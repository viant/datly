package reader_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/viant/bigquery"
	"github.com/viant/bindly"
	"github.com/viant/datly/bootstrap/cacheconfig"
	"github.com/viant/datly/data"
	dexec "github.com/viant/datly/exec"
	"github.com/viant/datly/internal/testharness/bqfetch"
	"github.com/viant/datly/internal/testharness/sqlite"
	readerpredicate "github.com/viant/datly/runtime/predicate/velty"
	"github.com/viant/datly/spec"
	dsql "github.com/viant/datly/sql"
	"github.com/viant/datly/sql/reader"
	"github.com/viant/datly/sql/reader/compiler"
	"github.com/viant/sqlx/io/read/cache"
	"github.com/viant/sqlx/io/read/cache/aerospike"
	xpredicate "github.com/viant/xdatly/predicate"
)

type fixtureWarmupBoundary struct {
	db    *sql.DB
	calls *atomic.Int32
}

func (b *fixtureWarmupBoundary) ComputeBoundary(ctx context.Context, value any, _ ...any) (*dexec.WarmupBoundary, error) {
	b.calls.Add(1)
	var minDay, maxDay, id int
	err := b.db.QueryRowContext(ctx, "SELECT MIN(first_day),MAX(last_day),campaign_id FROM active WHERE period=? GROUP BY campaign_id", value).Scan(&minDay, &maxDay, &id)
	if err != nil {
		return nil, err
	}
	return &dexec.WarmupBoundary{IndexColumn: "campaign_id", Keys: []any{id}, Criteria: xpredicate.Criteria{Expression: "r.campaign_id=? AND r.day BETWEEN ? AND ?", Placeholders: []any{id, minDay, maxDay}}}, nil
}

type boundaryBinder struct {
	cacheScopeBinder
	prequery fixtureWarmupBoundary
}

func (b boundaryBinder) Bind(ctx context.Context, target any, options ...bindly.BindOption) error {
	if handler, ok := target.(*fixtureWarmupBoundary); ok {
		*handler = b.prequery
		return nil
	}
	return b.cacheScopeBinder.Bind(ctx, target, options...)
}

type boundaryRecordingCache struct {
	cache.Cache
	querySource  bool
	identityArgs []any
	sql          string
	identity     string
	args         []any
	keys         []any
}

func (c *boundaryRecordingCache) IndexByPopulation(ctx context.Context, db *sql.DB, _ string, q string, args, keys []any, opts ...any) (int, error) {
	c.sql, c.args, c.keys = q, args, keys
	for _, o := range opts {
		if m, ok := o.(*cache.ParmetrizedQuery); ok {
			c.identity = m.IdentitySQL
			c.identityArgs = m.IdentityArgs
		}
	}
	if c.querySource {
		rows, err := db.QueryContext(ctx, q, args...)
		if err != nil {
			return 0, err
		}
		defer rows.Close()
		for rows.Next() {
		}
		if err := rows.Err(); err != nil {
			return 0, err
		}
	}
	return len(keys), nil
}

func TestWarmupBoundaryExecutionAndIdentity(t *testing.T) { testWarmupBoundary(t, "", nil) }
func TestNativeAerospikeWarmupBoundary(t *testing.T) {
	endpoint := os.Getenv("DATLY_TEST_AEROSPIKE")
	if endpoint == "" {
		t.Skip("requires DATLY_TEST_AEROSPIKE and a population-capable provider")
	}
	testWarmupBoundary(t, endpoint, nil)
}

func TestPopulationResultFetchWorkers(t *testing.T) { testWarmupBoundary(t, "", bqfetch.New(t)) }

func testWarmupBoundary(t *testing.T, endpoint string, bq *bqfetch.Fixture) {
	t.Helper()
	ctx := t.Context()
	h := sqlite.New(t)
	require.NoError(t, h.ExecStatements(ctx, "CREATE TABLE records(order_id INTEGER,campaign_id INTEGER,spend REAL,day INTEGER,period TEXT)", "INSERT INTO records VALUES(1,101,42,20200101,'LIFETIME'),(2,202,80,20180101,'LIFETIME')", "CREATE TABLE active(campaign_id INTEGER, first_day INTEGER,last_day INTEGER,period TEXT)", "INSERT INTO active VALUES(101,20200101,20251231,'LIFETIME')"))
	component := &spec.Component{Key: spec.Key{Kind: spec.KindComponent, Name: "BoundaryRecords"}, Settings: &spec.Settings{Cache: &spec.CacheSettings{Warmup: &spec.CacheWarmupSettings{IndexColumn: "campaign_id", IndexParameter: "CampaignID"}}}, Parameters: []*spec.Parameter{
		{Name: "Scope", Predicates: []*spec.Predicate{{Name: "handler", Boundary: true, Args: []string{"fixture.Boundary"}, Group: 1}, {Name: "equal", Args: []string{"r", "period"}, Group: 0}}},
	}, RootView: &spec.View{Name: "records", Source: &spec.ViewSource{SQL: `SELECT r.order_id,r.campaign_id,r.spend FROM records r WHERE (:CampaignID=0 OR r.campaign_id=:CampaignID)
${predicate.Builder().CombineAnd($predicate.FilterGroup(0,"AND"),$predicate.FilterGroup(1,"AND"),$predicate.FilterGroup(1,"AND")).Build("AND")}`}}}
	inType, outType := reflect.TypeFor[cacheScopeInput](), reflect.TypeFor[[]*cacheScopeRow]()
	pred, err := readerpredicate.Compile(readerpredicate.CompileInput{Component: component, InputType: inType, Lookup: func(string) (reflect.Type, error) { return reflect.TypeFor[fixtureWarmupBoundary](), nil }})
	require.NoError(t, err)
	plan, err := compiler.Compile(compiler.Input{Component: component, InputType: inType, OutputType: outType, DirectViewType: outType, Predicate: pred})
	require.NoError(t, err)
	settings := &spec.CacheSettings{Enabled: true, Location: t.TempDir(), TTL: "1m"}
	if endpoint != "" {
		settings.Provider = endpoint
		settings.Location = fmt.Sprintf("bounds_%d", time.Now().UnixNano())
	}
	pool := &aerospike.Pool{}
	t.Cleanup(func() { require.NoError(t, pool.Close()) })
	service, err := (cacheconfig.Config{Identity: "boundary-test", Settings: settings, Aerospike: pool}).New()
	require.NoError(t, err)
	rec := &boundaryRecordingCache{Cache: service}
	if endpoint == "" {
		service = rec
	}
	db := h.DB
	if bq != nil {
		db = bq.DB
		rec.querySource = true
	}
	execution, err := reader.NewExecution(reader.Config{Component: component, InputType: inType, OutputType: outType, Plan: plan, SQL: &dsql.SQLComponent{DB: db}, ReadCaches: map[*data.View]cache.Cache{plan.Root.View: service}})
	require.NoError(t, err)
	var calls, preparations atomic.Int32
	bind := func(id int, period string) boundaryBinder {
		return boundaryBinder{cacheScopeBinder: cacheScopeBinder{input: &cacheScopeInput{Scope: period, CampaignID: id}, preparations: &preparations}, prequery: fixtureWarmupBoundary{db: h.DB, calls: &calls}}
	}
	warm := bind(0, "LIFETIME")
	_, err = execution.Warmup(ctx, dexec.ReaderWarmupInvocation{Input: warm.input, Binder: warm, Parameters: warm.parameters()})
	require.NoError(t, err)
	require.EqualValues(t, 1, calls.Load())
	if bq != nil {
		baseQueries, pages := bq.Take()
		require.Len(t, baseQueries, 1)
		require.Equal(t, []string{"next"}, pages)
		baseSQL, baseArgs, baseIdentity, baseIdentityArgs := rec.sql, rec.args, rec.identity, rec.identityArgs
		one, four := 1, 4
		parent := bigquery.WithResultFetchWorkers(ctx, 4)
		for _, tc := range []struct {
			workers *int
			ctx     context.Context
			pages   []string
		}{
			{nil, parent, []string{"1:2", "3:2", "5:2", "7:2"}},
			{&one, parent, []string{"next"}},
			{&four, ctx, []string{"1:2", "3:2", "5:2", "7:2"}},
		} {
			policy := component.Settings.Cache.Warmup.Clone()
			policy.ResultFetchWorkers = tc.workers
			_, err := execution.Warmup(tc.ctx, dexec.ReaderWarmupInvocation{Input: warm.input, Binder: warm, Parameters: warm.parameters(), Request: dexec.ReaderWarmupRequest{Settings: policy}})
			require.NoError(t, err)
			queries, pages := bq.Take()
			require.Equal(t, baseQueries, queries)
			require.Equal(t, tc.pages, pages)
			require.Equal(t, baseSQL, rec.sql)
			require.Equal(t, baseArgs, rec.args)
			require.Equal(t, baseIdentity, rec.identity)
			require.Equal(t, baseIdentityArgs, rec.identityArgs)
		}
		return
	}
	if endpoint == "" {
		require.Contains(t, rec.sql, "r.day BETWEEN ? AND ?")
		require.NotContains(t, rec.identity, "BETWEEN")
		require.Contains(t, strings.ToLower(rec.identity), "period")
		require.Equal(t, []any{101}, rec.keys)
		require.Contains(t, rec.args, 20200101)
	}
	// No regular read or key rendering can consult the prequery table again.
	require.NoError(t, h.ExecStatements(ctx, "DROP TABLE active", "UPDATE records SET spend=99 WHERE campaign_id=101"))
	for _, tc := range []struct {
		id   int
		want float64
	}{{101, 42}, {202, 80}} {
		b := bind(tc.id, "LIFETIME")
		if endpoint == "" {
			prepared, err := execution.PrepareQuery(ctx, b.input, b, b.parameters())
			require.NoError(t, err)
			require.NotContains(t, prepared.SQL, "BETWEEN")
			continue
		}
		result, err := execution.Read(ctx, b.input, b, b.parameters())
		require.NoError(t, err)
		rows := result.([]*cacheScopeRow)
		require.Len(t, rows, 1)
		require.Equal(t, tc.want, rows[0].Spend)
	}
	if endpoint != "" {
		coverage := &cache.IndexCoverage{}
		authorized := bind(101, "LIFETIME")
		result, err := execution.Read((dexec.ReaderOptions{CacheOnly: true, IndexCoverage: coverage}).Context(ctx), authorized.input, authorized, authorized.parameters())
		require.NoError(t, err)
		require.Len(t, result.([]*cacheScopeRow), 1)
		require.Equal(t, "campaign_id", coverage.Column)
		require.NotEmpty(t, coverage.Generation)
		require.Len(t, coverage.Values, 1)
		require.EqualValues(t, 101, coverage.Values[0])
		otherWindow := bind(101, "OTHER")
		result, err = execution.Read(ctx, otherWindow.input, otherWindow, otherWindow.parameters())
		require.NoError(t, err)
		require.Empty(t, result.([]*cacheScopeRow))
	}
	require.EqualValues(t, 1, calls.Load())
	_, err = execution.Warmup(ctx, dexec.ReaderWarmupInvocation{Input: warm.input, Binder: warm, Parameters: warm.parameters()})
	require.Error(t, err)
	require.False(t, errors.Is(err, cache.ErrMiss))
	if endpoint != "" {
		after := bind(101, "LIFETIME")
		result, err := execution.Read(ctx, after.input, after, after.parameters())
		require.NoError(t, err)
		require.Equal(t, 42., result.([]*cacheScopeRow)[0].Spend)
	}
}

func TestNativeWarmupMissingGroupPolicy(t *testing.T) {
	endpoint := os.Getenv("DATLY_TEST_AEROSPIKE")
	if endpoint == "" {
		t.Skip("requires a dedicated DATLY_TEST_AEROSPIKE instance")
	}
	ctx := t.Context()
	pool := &aerospike.Pool{}
	t.Cleanup(func() { require.NoError(t, pool.Close()) })
	for _, tc := range []struct {
		name   string
		policy cache.MissingGroupPolicy
		want   int
	}{
		{"default", "", 0},
		{"empty", cache.MissingGroupEmpty, 0},
		{"fallback", cache.MissingGroupFallback, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := sqlite.New(t)
			require.NoError(t, h.ExecStatements(ctx, "CREATE TABLE records(order_id INTEGER,campaign_id INTEGER,spend REAL)", "INSERT INTO records VALUES(7,101,3.0)"))
			component := &spec.Component{
				Key:      spec.Key{Kind: spec.KindComponent, Name: "Records"},
				Settings: &spec.Settings{Cache: &spec.CacheSettings{Warmup: &spec.CacheWarmupSettings{IndexColumn: "campaign_id", IndexParameter: "CampaignID", OnMissingGroup: tc.policy}}},
				RootView: &spec.View{Name: "records", Source: &spec.ViewSource{SQL: "SELECT order_id,campaign_id,spend FROM records WHERE (:CampaignID=0 OR campaign_id=:CampaignID)"}},
			}
			inType, outType := reflect.TypeFor[cacheScopeInput](), reflect.TypeFor[[]*cacheScopeRow]()
			plan, err := compiler.Compile(compiler.Input{Component: component, InputType: inType, OutputType: outType, DirectViewType: outType})
			require.NoError(t, err)
			settings := &spec.CacheSettings{Enabled: true, Provider: endpoint, Location: fmt.Sprintf("missing_%d", time.Now().UnixNano()), TTL: "1m"}
			native, err := (cacheconfig.Config{Identity: "missing-groups", Settings: settings, Aerospike: pool}).New()
			require.NoError(t, err)
			execution, err := reader.NewExecution(reader.Config{Component: component, InputType: inType, OutputType: outType, Plan: plan, SQL: &dsql.SQLComponent{DB: h.DB}, ReadCaches: map[*data.View]cache.Cache{plan.Root.View: native}})
			require.NoError(t, err)
			var preparations atomic.Int32
			b := cacheScopeBinder{input: &cacheScopeInput{}, preparations: &preparations}
			_, err = execution.Warmup(ctx, dexec.ReaderWarmupInvocation{Input: b.input, Binder: b, Parameters: b.parameters()})
			require.NoError(t, err)
			// This key was created after publication. Only fallback can see it.
			require.NoError(t, h.ExecStatements(ctx, "INSERT INTO records VALUES(8,102,4.0)"))
			b.input = &cacheScopeInput{CampaignID: 102}
			answer, err := execution.Read(ctx, b.input, b, b.parameters())
			require.NoError(t, err)
			require.Len(t, answer.([]*cacheScopeRow), tc.want)
		})
	}
}
