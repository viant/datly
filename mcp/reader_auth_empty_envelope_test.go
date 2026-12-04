package mcp

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/mattn/go-sqlite3"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/viant/datly/bootstrap"
	gateway "github.com/viant/datly/gateway/http"
	"github.com/viant/datly/gateway/openapi"
	"github.com/viant/datly/gateway/openapi/openapi3"
	"github.com/viant/datly/internal/testharness"
	"github.com/viant/datly/internal/testharness/mcpclient"
	"github.com/viant/datly/internal/testharness/sqlite"
	druntime "github.com/viant/datly/runtime"
	"github.com/viant/datly/runtime/registry"
	"github.com/viant/datly/spec"
	dsql "github.com/viant/datly/sql"
	sqlreader "github.com/viant/datly/sql/reader"
	"github.com/viant/datly/typecatalog"
	"github.com/viant/mcp-protocol/schema"
	"github.com/viant/sqlx/testutil/sqlfault"
	"github.com/viant/x"
	legacy "github.com/viant/xdatly/handler/response"
	xreader "github.com/viant/xdatly/reader"
	modern "github.com/viant/xdatly/response"
)

type modernLookupRow struct {
	ID int `sqlx:"id,primaryKey=true" json:"id"`
}

type physicalSessionHookKey struct{}

func (*modernLookupRow) OnFetch(ctx context.Context) error {
	if hook, ok := ctx.Value(physicalSessionHookKey{}).(func(context.Context) error); ok {
		return hook(ctx)
	}
	return nil
}

type modernLookupOutput struct {
	modern.Status `parameter:",kind=output,in=status"`
	Data          []modernLookupRow `parameter:",kind=output,in=view" view:"Records" json:"data" forbiddenNotFoundCheck:"true"`
	Errors        []any             `json:"errors,omitempty" parameter:"Errors,kind=output,in=errors"`
}

func (*modernLookupOutput) Finalize(_ context.Context, cause error) error { return cause }

type legacyLookupFinalizerOutput struct {
	legacy.Status `parameter:",kind=output,in=status"`
	Data          []modernLookupRow `parameter:",kind=output,in=view" view:"Records" json:"data" forbiddenNotFoundCheck:"true"`
}

func (*legacyLookupFinalizerOutput) Finalize(_ context.Context, cause error) error { return cause }

func TestReaderAuthEmptyLegacyFinalizerEnvelope(t *testing.T) {
	testReaderAuthEmptyDeclaredEnvelope(t, reflect.TypeFor[legacyLookupFinalizerOutput](), false, "")
}

func TestReaderAuthEmptyModernFinalizerEnvelope(t *testing.T) {
	testReaderAuthEmptyDeclaredEnvelope(t, reflect.TypeFor[modernLookupOutput](), false, "")
}

// Native identity classification must preserve the declared reader envelope,
// just as other execution failures do, without weakening explicit public bodies.
func TestReaderAuthEmptyDeclaredEnvelope(t *testing.T) {
	testReaderAuthEmptyDeclaredEnvelope(t, nil, false, "")
}

func TestReaderAuthEmptyPhysicalIdentityMissHTTPNull(t *testing.T) {
	testReaderAuthEmptyDeclaredEnvelope(t, reflect.TypeFor[modernLookupOutput](), true, "")
}

func TestReaderAuthEmptyFilteredDatabaseViewDoesNotProveAbsence(t *testing.T) {
	testReaderAuthEmptyDeclaredEnvelope(t, reflect.TypeFor[modernLookupOutput](), true, "view")
}

func TestReaderAuthEmptyTemporaryShadowDoesNotProveAbsence(t *testing.T) {
	testReaderAuthEmptyDeclaredEnvelope(t, reflect.TypeFor[modernLookupOutput](), true, "temporary")
}

func TestReaderAuthEmptyPinnedSessionPool(t *testing.T) {
	testReaderAuthEmptyDeclaredEnvelope(t, reflect.TypeFor[modernLookupOutput](), true, "pool")
}

func TestReaderAuthEmptyDatabaseQueryGuardDoesNotPinPool(t *testing.T) {
	testReaderAuthEmptyDeclaredEnvelope(t, reflect.TypeFor[modernLookupOutput](), true, "database guard")
}

func testReaderAuthEmptyDeclaredEnvelope(t *testing.T, outputType reflect.Type, optIn bool, disguise string) {
	type input struct {
		Key      int `parameter:"Key,kind=path,in=key,uri=/envelope/{key}" predicate:"equal,r,id" json:"key"`
		OtherKey int `parameter:"OtherKey,kind=path,in=key,uri=/other/{key}" predicate:"equal,r,id" json:"otherKey"`
		Tenant   int `parameter:"Tenant,kind=query,in=tenant,value=7" predicate:"handler,example.com/auth.Scope,auth=true" json:"tenant"`
		Filter   int `parameter:"Filter,kind=query,in=filter" predicate:"equal,r,tenant" json:"filter"`
	}
	type row struct {
		ID int `sqlx:"id,primaryKey=true" json:"id"`
	}
	type output struct {
		legacy.Status `parameter:",kind=output,in=status"`
		Data          []row `parameter:",kind=output,in=view" view:"Records" json:"data" forbiddenNotFoundCheck:"true"`
	}
	if outputType == nil {
		outputType = reflect.TypeFor[output]()
	}
	db := sqlite.New(t)
	var queries atomic.Int64
	var beforeQuery func(context.Context, int64) error
	var failPhysicalProbe bool
	var lifecycle *physicalSessionLifecycle
	beforeDriver := func(ctx context.Context, call sqlfault.Call) error {
		if call.Phase != "query" || !strings.Contains(call.SQL, "records") {
			return nil
		}
		query := queries.Add(1)
		if beforeQuery != nil {
			if err := beforeQuery(ctx, query); err != nil {
				return err
			}
		}
		if failPhysicalProbe && query == 3 {
			return errors.New("physical identity proof unavailable")
		}
		if lifecycle != nil && lifecycle.rejectRead.CompareAndSwap(true, false) {
			return errors.New("invalid connection")
		}
		return nil
	}
	if disguise == "pool" || disguise == "database guard" {
		lifecycle = &physicalSessionLifecycle{}
		driver := &sqlite3.SQLiteDriver{ConnectHook: func(conn *sqlite3.SQLiteConn) error {
			conn.RegisterAuthorizer(lifecycle.authorize)
			return nil
		}}
		instrumented := sql.OpenDB(&sqlfault.Connector{
			Base: driver, DSN: filepath.Join(db.TempDir, "pool.db"), Before: beforeDriver,
		})
		t.Cleanup(func() { _ = instrumented.Close() })
		db.DB = instrumented
	} else {
		db.DB = db.FaultDB(t, beforeDriver)
	}
	require.NoError(t, db.ExecStatements(context.Background(), "CREATE TABLE records(id INTEGER PRIMARY KEY, tenant INTEGER)", "INSERT INTO records VALUES(1,7),(2,8),(3,0)"))
	source := "records"
	switch disguise {
	case "view":
		require.NoError(t, db.ExecStatements(t.Context(), "INSERT INTO records VALUES(99,0)",
			"CREATE VIEW filtered_records AS SELECT id, tenant FROM records WHERE tenant > 0"))
		source = "filtered_records"
	case "temporary":
		db.DB.SetMaxOpenConns(1)
		require.NoError(t, db.ExecStatements(t.Context(), "INSERT INTO records VALUES(99,0)",
			"CREATE TEMP TABLE records(id INTEGER PRIMARY KEY, tenant INTEGER)",
			"INSERT INTO temp.records VALUES(1,7),(2,8),(3,0)"))
	}
	types := typecatalog.NewCatalog()
	require.NoError(t, types.Register(typecatalog.TypeOriginPackage, &x.Type{Type: reflect.TypeFor[authEmptyPredicate](), PkgPath: "example.com/auth", Name: "Scope"}))
	c := &spec.Component{Key: spec.Key{Kind: spec.KindComponent, Name: "AuthEmptyEnvelope"}, RootView: &spec.View{Name: "Records", Columns: []*spec.Column{{Name: "ID", Source: "id", PrimaryKey: true}}, Source: &spec.ViewSource{SQL: `SELECT r.id FROM ` + source + ` r WHERE r.tenant > 0 ${predicate.Builder().CombineAnd($predicate.FilterGroup(0,"AND")).Build("AND")}`}}, Routes: []*spec.Route{{Method: "GET", Path: "/envelope/{key}", MCP: []*spec.MCPExposure{{Kind: spec.MCPExposureTool, Name: "envelope.get"}}}}}
	if optIn {
		c.Settings = &spec.Settings{Output: &spec.OutputSettings{NilSlicePolicy: "null", PhysicalIdentityMissNullDataPath: "/envelope/{key}"}}
	}
	c.Routes = append(c.Routes, &spec.Route{Method: "GET", Path: "/other/{key}"})
	a, err := bootstrap.BuildArtifact(bootstrap.ArtifactInput{Component: c, InputType: reflect.TypeFor[input](), OutputType: outputType, DirectViewField: "Data", Types: types})
	require.NoError(t, err)
	r, err := sqlreader.NewExecution(sqlreader.Config{Component: a.Component, InputType: reflect.TypeFor[input](), OutputType: outputType, Plan: a.Reader, SQL: &dsql.SQLComponent{DB: db.DB}})
	require.NoError(t, err)
	var guardCalls atomic.Int64
	registered := &registry.RegisteredComponent{Component: a.Component, Input: a.Input, OutputType: outputType, Output: a.Output, Reader: r}
	if disguise == "database guard" {
		db.DB.SetMaxOpenConns(1)
		registered.Reader = r.WithQueryGuard(func(ctx context.Context, db *sql.DB, _ *xreader.ParameterizedQuery) error {
			guardCalls.Add(1)
			var visibleTables int
			return db.QueryRowContext(ctx, "SELECT count(*) FROM sqlite_schema").Scan(&visibleTables)
		})
	}
	app, err := druntime.NewRuntime([]*registry.RegisteredComponent{registered})
	require.NoError(t, err)
	service, err := New(Config{Components: []*registry.RegisteredComponent{registered}, Invoker: app})
	require.NoError(t, err)
	if disguise == "database guard" {
		for _, tc := range []struct {
			uri    string
			status int
			data   string
			calls  int64
		}{
			{"/envelope/1", 200, `"data":[{"id":1}]`, 1},
			{"/envelope/99", 404, `"data":[]`, 2},
		} {
			t.Run(tc.uri, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				guardCalls.Store(0)
				rec := servePhysicalSessionRequest(ctx, app, tc.uri)
				require.Equal(t, tc.status, rec.Code)
				require.Contains(t, rec.Body.String(), tc.data)
				require.Equal(t, tc.calls, guardCalls.Load())
				require.Zero(t, lifecycle.begin.Load())
				require.Zero(t, lifecycle.rollback.Load())
				require.Zero(t, db.DB.Stats().WaitCount)
				require.Zero(t, db.DB.Stats().InUse)
			})
		}
		t.Run("caller transaction keeps native guard calls", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			tx, err := db.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
			require.NoError(t, err)
			defer tx.Rollback()
			reader, err := sqlreader.NewExecution(sqlreader.Config{Component: a.Component,
				InputType: reflect.TypeFor[input](), OutputType: outputType, Plan: a.Reader, SQL: &dsql.SQLComponent{DB: db.DB, Tx: tx}})
			require.NoError(t, err)
			guardCalls.Store(0)
			guarded := reader.WithQueryGuard(func(ctx context.Context, db *sql.DB, _ *xreader.ParameterizedQuery) error {
				if guardCalls.Add(1) > 2 {
					var one int
					return db.QueryRowContext(ctx, "SELECT 1").Scan(&one)
				}
				return nil
			})
			entry := &registry.RegisteredComponent{Component: a.Component, Input: a.Input, OutputType: outputType, Output: a.Output, Reader: guarded}
			withTx, err := druntime.NewRuntime([]*registry.RegisteredComponent{entry})
			require.NoError(t, err)
			t.Cleanup(func() { _ = withTx.Shutdown(t.Context()) })
			rec := servePhysicalSessionRequest(ctx, withTx, "/envelope/99")
			require.Equal(t, 404, rec.Code)
			require.Contains(t, rec.Body.String(), `"data":[]`)
			require.EqualValues(t, 2, guardCalls.Load())
			require.EqualValues(t, 1, lifecycle.begin.Load())
			require.Zero(t, lifecycle.rollback.Load())
			require.Zero(t, db.DB.Stats().WaitCount)
			var one int
			require.NoError(t, tx.QueryRowContext(ctx, "SELECT 1").Scan(&one))
		})
		return
	}
	client := mcpclient.New(t, service, schema.LatestProtocolVersion)
	if lifecycle != nil {
		t.Run("switched database session", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			db.DB.SetMaxOpenConns(2)
			root, err := db.DB.Conn(ctx)
			require.NoError(t, err)
			defer root.Close()
			other, err := db.DB.Conn(ctx)
			require.NoError(t, err)
			defer other.Close()
			_, err = root.ExecContext(ctx, "CREATE TEMP TABLE records(id INTEGER PRIMARY KEY, tenant INTEGER)")
			require.NoError(t, err)
			_, err = root.ExecContext(ctx, "INSERT INTO temp.records VALUES(99,0)")
			require.NoError(t, err)
			require.NoError(t, root.Close()) // Only the root session is available for the first SELECT.

			queries.Store(0)
			beforeQuery = func(_ context.Context, n int64) error {
				if n == 3 {
					// Return the other session to the pool while the root's
					// physical witness is in flight.
					return other.Close()
				}
				return nil
			}
			defer func() { beforeQuery = nil }()
			rec := servePhysicalSessionRequest(ctx, app, "/envelope/99")
			require.Equal(t, 404, rec.Code)
			require.Contains(t, rec.Body.String(), `"data":[]`)
			require.EqualValues(t, 3, queries.Load())
			require.Zero(t, db.DB.Stats().InUse)
			// Clear the connection-local fixture without assuming which
			// idle connection database/sql selects next.
			first, err := db.DB.Conn(ctx)
			require.NoError(t, err)
			defer first.Close()
			second, err := db.DB.Conn(ctx)
			require.NoError(t, err)
			defer second.Close()
			for _, conn := range []*sql.Conn{first, second} {
				_, err = conn.ExecContext(ctx, "DROP TABLE IF EXISTS temp.records")
				require.NoError(t, err)
			}
		})
		t.Run("visible row releases before nested hook", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			db.DB.SetMaxOpenConns(1)
			begin, rollback := lifecycle.begin.Load(), lifecycle.rollback.Load()
			queries.Store(0)
			var nested int
			ctx = context.WithValue(ctx, physicalSessionHookKey{}, func(ctx context.Context) error {
				return db.DB.QueryRowContext(ctx, "SELECT id FROM records WHERE id=1").Scan(&nested)
			})
			rec := servePhysicalSessionRequest(ctx, app, "/envelope/1")
			require.Equal(t, 200, rec.Code)
			require.Equal(t, 1, nested)
			require.EqualValues(t, 2, queries.Load())
			require.EqualValues(t, 1, lifecycle.begin.Load()-begin)
			require.EqualValues(t, 1, lifecycle.rollback.Load()-rollback)
			require.Zero(t, db.DB.Stats().InUse)
			t.Log("eligible 200: one BEGIN, one application root SELECT, one ROLLBACK; the nested hook then acquired the one-slot pool for its SELECT")
		})
		t.Run("true miss retains session through proof", func(t *testing.T) {
			begin, rollback := lifecycle.begin.Load(), lifecycle.rollback.Load()
			queries.Store(0)
			rec := servePhysicalSessionRequest(t.Context(), app, "/envelope/99")
			require.Equal(t, 404, rec.Code)
			require.Contains(t, rec.Body.String(), `"data":null`)
			require.EqualValues(t, 3, queries.Load())
			require.EqualValues(t, 1, lifecycle.begin.Load()-begin)
			require.EqualValues(t, 1, lifecycle.rollback.Load()-rollback)
			require.Zero(t, db.DB.Stats().InUse)
			t.Log("eligible SQLite 404: one BEGIN, one root SELECT, one native existence SELECT, one physical witness SELECT, one ROLLBACK")
		})
		t.Run("begin failure falls back", func(t *testing.T) {
			begin, rollback := lifecycle.begin.Load(), lifecycle.rollback.Load()
			queries.Store(0)
			lifecycle.rejectBegin.Store(true)
			defer lifecycle.rejectBegin.Store(false)
			rec := servePhysicalSessionRequest(t.Context(), app, "/envelope/99")
			require.Equal(t, 404, rec.Code)
			require.Contains(t, rec.Body.String(), `"data":[]`)
			require.EqualValues(t, 2, queries.Load())
			require.EqualValues(t, 1, lifecycle.begin.Load()-begin)
			require.EqualValues(t, 0, lifecycle.rollback.Load()-rollback)
			require.Zero(t, db.DB.Stats().InUse)
		})
		t.Run("pinned root connection failure falls back", func(t *testing.T) {
			begin, rollback := lifecycle.begin.Load(), lifecycle.rollback.Load()
			queries.Store(0)
			lifecycle.rejectRead.Store(true)
			rec := servePhysicalSessionRequest(t.Context(), app, "/envelope/99")
			require.Equal(t, 404, rec.Code)
			require.Contains(t, rec.Body.String(), `"data":[]`)
			require.EqualValues(t, 3, queries.Load())
			require.EqualValues(t, 1, lifecycle.begin.Load()-begin)
			require.EqualValues(t, 1, lifecycle.rollback.Load()-rollback)
			require.Zero(t, db.DB.Stats().InUse)
		})
		t.Run("caller-owned root transaction", func(t *testing.T) {
			tx, err := db.DB.BeginTx(t.Context(), &sql.TxOptions{ReadOnly: true})
			require.NoError(t, err)
			defer tx.Rollback()
			reader, err := sqlreader.NewExecution(sqlreader.Config{Component: a.Component,
				InputType: reflect.TypeFor[input](), OutputType: outputType, Plan: a.Reader, SQL: &dsql.SQLComponent{DB: db.DB, Tx: tx}})
			require.NoError(t, err)
			entry := &registry.RegisteredComponent{Component: a.Component, Input: a.Input, OutputType: outputType, Output: a.Output, Reader: reader}
			withTx, err := druntime.NewRuntime([]*registry.RegisteredComponent{entry})
			require.NoError(t, err)
			t.Cleanup(func() { _ = withTx.Shutdown(t.Context()) })
			begin, rollback := lifecycle.begin.Load(), lifecycle.rollback.Load()
			rec := servePhysicalSessionRequest(t.Context(), withTx, "/envelope/99")
			require.Equal(t, 404, rec.Code)
			require.Contains(t, rec.Body.String(), `"data":null`)
			require.Equal(t, begin, lifecycle.begin.Load())
			require.Equal(t, rollback, lifecycle.rollback.Load())
			var one int
			require.NoError(t, tx.QueryRowContext(t.Context(), "SELECT 1").Scan(&one))
		})
		t.Run("cancellation while waiting for the pool", func(t *testing.T) {
			held, err := db.DB.Conn(t.Context())
			require.NoError(t, err)
			defer held.Close()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			waited := db.DB.Stats().WaitCount
			done := make(chan *httptest.ResponseRecorder, 1)
			go func() { done <- servePhysicalSessionRequest(ctx, app, "/envelope/99") }()
			require.Eventually(t, func() bool { return db.DB.Stats().WaitCount > waited }, time.Second, time.Millisecond)
			cancel()
			select {
			case rec := <-done:
				require.NotContains(t, rec.Body.String(), `"data":null`)
			case <-time.After(5 * time.Second):
				t.Fatal("canceled HTTP request retained a pool waiter")
			}
			require.Equal(t, 1, db.DB.Stats().InUse)
			require.NoError(t, held.Close())
			require.Zero(t, db.DB.Stats().InUse)
		})
		t.Run("concurrent requests with one connection", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			hit := make(chan *httptest.ResponseRecorder, 1)
			miss := make(chan *httptest.ResponseRecorder, 1)
			go func() { hit <- servePhysicalSessionRequest(ctx, app, "/envelope/1") }()
			go func() { miss <- servePhysicalSessionRequest(ctx, app, "/envelope/99") }()
			for _, expected := range []struct {
				result chan *httptest.ResponseRecorder
				status int
				data   string
			}{
				{hit, 200, `"data":[{"id":1}]`}, {miss, 404, `"data":null`},
			} {
				select {
				case rec := <-expected.result:
					require.Equal(t, expected.status, rec.Code)
					require.Contains(t, rec.Body.String(), expected.data)
				case <-ctx.Done():
					t.Fatal("concurrent native reader exhausted the pool")
				}
			}
			require.Zero(t, db.DB.Stats().InUse)
		})
	}
	if optIn {
		doc, err := (openapi.Generator{}).Generate(t.Context(), openapi.Request{
			Info:       openapi3.Info{Title: "Physical identity envelope fixture", Version: "1"},
			Components: []*registry.RegisteredComponent{registered}, Visibility: app,
		})
		require.NoError(t, err)
		operation := doc.Paths["/envelope/{key}"].Get
		require.Contains(t, operation.Responses, "200")
		require.NotContains(t, operation.Responses, "404") // Native classification is not separately published.
		responses, err := json.Marshal(operation.Responses)
		require.NoError(t, err)
		t.Logf("published response declarations: %s", responses)
		t.Run("physical proof unavailable", func(t *testing.T) {
			queries.Store(0)
			failPhysicalProbe = true
			defer func() { failPhysicalProbe = false }()
			recorder := httptest.NewRecorder()
			gateway.NewHandler(app, nil, "").ServeHTTP(recorder, httptest.NewRequest("GET", "/envelope/99", nil))
			require.Equal(t, 404, recorder.Code)
			require.Contains(t, recorder.Body.String(), `"data":[]`)
			require.EqualValues(t, 3, queries.Load())
		})
		for _, tc := range []struct {
			name, uri, data string
			status          int
		}{
			{"source-filtered physical row", "/envelope/3", `"data":[]`, 404},
			{"ordinary filter miss", "/envelope/1?filter=8", `"data":[]`, 404},
			{"ordinary route", "/other/99", `"data":[]`, 404},
			{"visible row", "/envelope/1", `"data":[{"id":1}]`, 200},
		} {
			t.Run(tc.name, func(t *testing.T) {
				recorder := httptest.NewRecorder()
				gateway.NewHandler(app, nil, "").ServeHTTP(recorder, httptest.NewRequest("GET", tc.uri, nil))
				require.Equal(t, tc.status, recorder.Code)
				require.Contains(t, recorder.Body.String(), tc.data)
			})
		}
	}
	for _, tc := range []struct {
		name, key  string
		id, status int
	}{{"denied", "2", 2, 403}, {"missing", "99", 99, 404}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("HTTP", func(t *testing.T) {
				queries.Store(0)
				authEmptyCalls.Store(0)
				recorder := httptest.NewRecorder()
				gateway.NewHandler(app, nil, "").ServeHTTP(recorder, httptest.NewRequest("GET", "/envelope/"+tc.key, nil))
				require.Equal(t, tc.status, recorder.Code)
				if optIn && tc.name == "missing" && (disguise == "" || disguise == "pool") {
					require.Contains(t, recorder.Body.String(), `"data":null`)
					require.Equal(t, "text/plain; charset=utf-8", recorder.Header().Get("Content-Type"))
				} else {
					require.Contains(t, recorder.Body.String(), `"data":[]`)
				}
				var body map[string]any
				require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &body))
				require.Equal(t, "error", body["status"])
				require.Equal(t, http.StatusText(tc.status), body["message"])
				wantQueries := 2
				if optIn && tc.name == "missing" {
					wantQueries++
				}
				require.EqualValues(t, wantQueries, queries.Load())
				require.EqualValues(t, 1, authEmptyCalls.Load())
			})
			t.Run("MCP", func(t *testing.T) {
				queries.Store(0)
				authEmptyCalls.Store(0)
				result, err := client.CallTool(context.Background(), &schema.CallToolRequestParams{Name: "envelope.get", Arguments: map[string]any{"key": tc.id}})
				require.NoError(t, err)
				require.NotNil(t, result.IsError)
				require.True(t, *result.IsError)
				code, found := schema.ToolErrorHTTPStatus(result)
				require.True(t, found)
				require.Equal(t, tc.status, code)
				body := testharness.StructuredObject(t, result.StructuredContent)
				require.Equal(t, "error", body["status"])
				require.Equal(t, []any{}, body["data"])
				require.Equal(t, http.StatusText(tc.status), body["message"])
				require.EqualValues(t, 2, queries.Load())
				require.EqualValues(t, 1, authEmptyCalls.Load())
			})
		})
	}
}

type physicalSessionLifecycle struct {
	begin       atomic.Int64
	rollback    atomic.Int64
	rejectBegin atomic.Bool
	rejectRead  atomic.Bool
}

func (c *physicalSessionLifecycle) authorize(operation int, action, _, _ string) int {
	if operation != sqlite3.SQLITE_TRANSACTION {
		return sqlite3.SQLITE_OK
	}
	switch action {
	case "BEGIN":
		c.begin.Add(1)
		if c.rejectBegin.Load() {
			return sqlite3.SQLITE_DENY
		}
	case "ROLLBACK":
		c.rollback.Add(1)
	}
	return sqlite3.SQLITE_OK
}

func servePhysicalSessionRequest(ctx context.Context, app *druntime.Runtime, path string) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	gateway.NewHandler(app, nil, "").ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil).WithContext(ctx))
	return recorder
}
