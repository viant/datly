package http

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/viant/datly/bootstrap"
	dexec "github.com/viant/datly/exec"
	druntime "github.com/viant/datly/runtime"
	"github.com/viant/datly/spec"
	dsql "github.com/viant/datly/sql"
	"github.com/viant/sqlx/io/read/cache"
	xexec "github.com/viant/xdatly/exec"
)

type selectionInput struct {
	DateRange, Partition            string
	Advertiser, Campaign, Inventory int
}
type selectionRow struct {
	Advertiser int `sqlx:"advertiser_id"`
	Campaign   int `sqlx:"campaign_id"`
	Inventory  int `sqlx:"inventory_id"`
}
type selectionOutput struct{ Rows []selectionRow }
type selectionRecorder struct {
	dexec.Reader
	dexec.QueryPreparer
	dexec.ReaderWarmupTargeter
	warmer dexec.ReaderWarmer
	mu     sync.Mutex
	fills  []string
}

func (r *selectionRecorder) Warmup(ctx context.Context, inv dexec.ReaderWarmupInvocation) (int, error) {
	in := inv.Input.(*selectionInput)
	r.mu.Lock()
	r.fills = append(r.fills, inv.Request.Settings.Name+"/"+in.DateRange+"/"+in.Partition)
	r.mu.Unlock()
	return r.warmer.Warmup(ctx, inv)
}

func TestHTTPDeclaredWarmupSelection(t *testing.T) {
	periods := []string{"LIFETIME", "MONTHTODAY", "TODAY"}
	for i := len(periods); i < 16; i++ {
		periods = append(periods, fmt.Sprintf("PERIOD%d", i))
	}
	const six = `{"select":[{"values":{"DateRange":["MONTHTODAY","LIFETIME"]}},{"warmup":"by_inventory_id","values":{"DateRange":["LIFETIME"]}}]}`
	const one = `{"select":[{"warmup":"by_advertiser_id","values":{"DateRange":["LIFETIME"]}}]}`
	for _, tc := range []struct {
		name, body string
		periods    []string
		policies   []string
	}{
		{"six", six, periods[:2], []string{"advertiser", "campaign", "inventory"}},
		{"one", one, periods[:1], []string{"advertiser"}},
		{"all", "", periods, []string{"advertiser", "campaign", "inventory"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newConfigFixture(t)
			c := f.component
			c.Settings.Cache.Warmup = nil
			c.Parameters = c.Parameters[1:]
			for _, name := range []string{"DateRange", "Partition", "Advertiser", "Campaign", "Inventory"} {
				typ := "int"
				if name == "DateRange" || name == "Partition" {
					typ = "string"
				}
				c.Parameters = append(c.Parameters, &spec.Parameter{Name: name, TypeExpr: typ, Source: spec.BindSource{Kind: "query", Name: name}})
			}
			for _, index := range []string{"Advertiser", "Campaign", "Inventory"} {
				key := strings.ToLower(index)
				params := []*spec.CacheWarmupParam{{Name: "DateRange", Values: periods, ExcludeDefault: true}}
				if index == "Inventory" {
					params = append(params, &spec.CacheWarmupParam{Name: "Partition", Values: []string{"account"}, ExcludeDefault: true})
				}
				c.Settings.Cache.Warmups = append(c.Settings.Cache.Warmups, &spec.CacheWarmupSettings{Name: "by_" + key + "_id", IndexColumn: key + "_id", IndexParameter: index, Cases: []*spec.CacheWarmupCase{{Set: params}}})
			}
			c.RootView.Source.SQL = "SELECT id AS advertiser_id,id AS campaign_id,id AS inventory_id FROM records WHERE :DateRange <> '' AND (:Partition='' OR :Partition='account') AND (:Advertiser=0 OR id=:Advertiser) AND (:Campaign=0 OR id=:Campaign) AND (:Inventory=0 OR id=:Inventory)"
			a, err := bootstrap.BuildArtifact(bootstrap.ArtifactInput{Component: c, InputType: reflect.TypeFor[selectionInput](), OutputType: reflect.TypeFor[selectionOutput](), DirectViewField: "Rows"})
			require.NoError(t, err)
			reader, err := a.ReaderCompilation().NewExecution(bootstrap.ReaderRuntimeConfig{SQL: &dsql.SQLComponent{DB: f.db.DB}})
			require.NoError(t, err)
			rec := &selectionRecorder{Reader: reader, QueryPreparer: reader.(dexec.QueryPreparer), ReaderWarmupTargeter: reader.(dexec.ReaderWarmupTargeter), warmer: reader.(dexec.ReaderWarmer)}
			rt, err := druntime.NewRuntime([]*druntime.RegisteredComponent{{Component: a.Component, Input: a.Input, OutputType: reflect.TypeFor[selectionOutput](), Reader: rec}})
			require.NoError(t, err)
			h, err := warmupConfig().NewHandler(rt, nil, "test")
			require.NoError(t, err)
			defer h.Shutdown(context.Background())
			post := func(body, admin string) int {
				req := httptest.NewRequest("POST", "/admin/warm/records", strings.NewReader(body))
				req.Header.Set("X-Admin", admin)
				req.Header.Set("Content-Type", "application/json")
				res := httptest.NewRecorder()
				h.ServeHTTP(res, req)
				return res.Code
			}
			require.Equal(t, 403, post("{", ""))
			for _, bad := range []string{
				" ", "null", "{}", `{"select":[]}`, `{"select":[{}]}`,
				`{"target":"unknown","tenant":999}`,
				`{"select":[{"warmup":"by_inventory_id","values":{}}]}`,
				`{"select":[{"values":{"Partition":[]}}]}`,
				`{"select":[{"warmup":"missing"}]}`,
				`{"select":[{"values":{"unknown":["x"]}}]}`,
				`{"select":[{"warmup":"by_inventory_id"},{"values":{"DateRange":["LIFETIME","MONTHTODY"]}}]}`,
				`{"select":[{"warmup":"by_advertiser_id","values":{"Partition":["account"]}}]}`,
			} {
				require.Equal(t, 400, post(bad, "admin"), bad)
			}
			require.Empty(t, rec.fills)
			require.Equal(t, http.StatusOK, post(tc.body, "admin"))
			var want []string
			for _, index := range tc.policies {
				for _, period := range tc.periods {
					partition := ""
					if index == "inventory" {
						partition = "account"
					}
					want = append(want, "by_"+index+"_id/"+period+"/"+partition)
				}
			}
			require.Equal(t, want, rec.fills)
			if tc.name != "six" {
				return
			}
			target := dexec.ComponentTarget{Component: c.Key, Route: spec.RouteRef{Method: "GET", Path: "/api/records"}}
			read := func(period string) (*xexec.Context, any, error) {
				trace := xexec.New()
				value, err := rt.InvokeComponent(xexec.WithContext(context.Background(), trace), dexec.ComponentRequest{Target: target, Input: &selectionInput{Advertiser: 11, DateRange: period}, ReaderOptions: &dexec.ReaderOptions{CacheOnly: true}})
				return trace, value, err
			}
			trace, rows, err := read("LIFETIME")
			require.NoError(t, err)
			require.Len(t, rows.(*selectionOutput).Rows, 1)
			require.NotEmpty(t, trace.Metrics)
			require.True(t, trace.Metrics[0].Executions[0].CacheStats.FoundWarmup)
			_, _, err = read("TODAY")
			require.ErrorIs(t, err, cache.ErrMiss)
			rec.fills = nil
			statuses := make(chan int, 2)
			go func() { statuses <- post(one, "admin") }()
			go func() {
				statuses <- post(`{"select":[{"warmup":"by_inventory_id","values":{"DateRange":["TODAY"]}}]}`, "admin")
			}()
			require.Equal(t, 200, <-statuses)
			require.Equal(t, 200, <-statuses)
			require.ElementsMatch(t, []string{"by_advertiser_id/LIFETIME/", "by_inventory_id/TODAY/account"}, rec.fills)
		})
	}
}

func TestWarmupSelectionBodyTimeout(t *testing.T) {
	f := newConfigFixture(t)
	c := warmupConfig()
	c.Warmup.Timeout = 50 * time.Millisecond
	h, err := c.NewHandler(f.runtime(t), nil, "test")
	require.NoError(t, err)
	defer h.Shutdown(context.Background())
	r, w := io.Pipe()
	defer w.Close()
	req := httptest.NewRequest("POST", "/admin/warm/records", r)
	req.Header.Set("X-Admin", "admin")
	res := httptest.NewRecorder()
	done := make(chan struct{})
	go func() { h.ServeHTTP(res, req); close(done) }()
	select {
	case <-done:
		require.Equal(t, http.StatusGatewayTimeout, res.Code)
	case <-time.After(3 * time.Second):
		t.Fatal("warmup admission retained by stalled body")
	}
}
