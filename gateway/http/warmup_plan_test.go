package http

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/viant/bindly/locator"
	"github.com/viant/bindly/provider/values"
	"github.com/viant/datly/exec"
	"github.com/viant/datly/spec"
)

func TestHTTPWarmupPlanCachesServerDefinedRead(t *testing.T) {
	f := newConfigFixture(t)
	f.component.Settings.Cache.Warmup = nil
	rt := f.runtime(t)
	route := spec.RouteRef{Method: "GET", Path: "/api/records"}
	calls := 0
	config := warmupConfig()
	config.Warmup.Plans = map[spec.RouteRef]WarmupPlan{route: func(ctx context.Context, invoker exec.ComponentInvoker) (int, error) {
		calls++
		if !exec.ReaderOptionsFromContext(ctx).RefreshCache {
			t.Fatal("warmup plan must refresh the normal cache entry")
		}
		_, err := invoker.InvokeComponent(ctx, exec.ComponentRequest{
			Target:    exec.ComponentTarget{Component: f.component.Key, Route: route},
			Providers: []locator.Provider{values.New("query", map[string]any{"tenant": 1})},
		})
		if err != nil {
			return 0, err
		}
		return 1, nil
	}}
	h, err := config.NewHandler(rt, nil, "test")
	if err != nil {
		t.Fatal(err)
	}
	defer h.Shutdown(context.Background())
	for _, tc := range []struct {
		admin, body string
		want, calls int
	}{
		{want: 403},
		{admin: "admin", body: `{"select":[{"values":{"Tenant":["2"]}}]}`, want: 400},
		{admin: "admin", want: 200, calls: 1},
	} {
		req := httptest.NewRequest("POST", "/admin/warm/records?tenant=2", strings.NewReader(tc.body))
		req.Header.Set("X-Admin", tc.admin)
		res := httptest.NewRecorder()
		h.ServeHTTP(res, req)
		if res.Code != tc.want || calls != tc.calls {
			t.Fatalf("status=%d calls=%d body=%s", res.Code, calls, res.Body.String())
		}
		if tc.want == 200 {
			var body WarmupResult
			if err := json.Unmarshal(res.Body.Bytes(), &body); err != nil || body.Target != "GET:/api/records" || body.Groups != 1 || body.Status != "ok" {
				t.Fatalf("invalid warmup result: %s, %v", res.Body.String(), err)
			}
		}
	}
	if err := f.db.ExecStatements(context.Background(), "DROP TABLE records"); err != nil {
		t.Fatal(err)
	}
	res := httptest.NewRecorder()
	h.ServeHTTP(res, httptest.NewRequest("GET", "/api/records?tenant=1", nil))
	if res.Code != 200 || !strings.Contains(res.Body.String(), "11") {
		t.Fatalf("ordinary read did not reuse the warmed cache: %d %s", res.Code, res.Body.String())
	}
}
