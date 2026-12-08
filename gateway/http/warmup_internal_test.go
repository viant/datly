package http

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	dexec "github.com/viant/datly/exec"
	druntime "github.com/viant/datly/runtime"
	"github.com/viant/datly/spec"
)

const flightReader = "/internal/measurement/campaignflight"
const warmAdmin = "/v1/api/cache/warmup"

func flightConfig() Config {
	c := warmupConfig()
	c.APIPrefix = "/v1/api"
	c.Meta.CacheWarmURI = warmAdmin
	c.Warmup.Authorize = func(_ context.Context, r *http.Request, _ dexec.ComponentTarget) error {
		if r.Header.Get("X-Admin") != "admin" {
			return errors.New("denied")
		}
		return nil
	}
	return c
}

func warmRequest(t *testing.T, h http.Handler, method, path string, status int, headers ...string) string {
	t.Helper()
	req := httptest.NewRequest(method, path, nil)
	for i := 0; i < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	res := httptest.NewRecorder()
	h.ServeHTTP(res, req)
	if res.Code != status {
		t.Fatalf("%s %s: got %d, want %d: %s", method, path, res.Code, status, res.Body.String())
	}
	return res.Body.String()
}

func TestInternalFlightWarmup(t *testing.T) {
	f := newConfigFixture(t)
	f.component.Routes = append(f.component.Routes, &spec.Route{Method: "GET", Path: flightReader, Internal: true})
	// A public alias of the fixture reader lets us verify the stored rows after removing the source.
	f.component.Routes[0].Path = "/v1/api/records"
	c := flightConfig()
	h, err := c.NewHandler(f.runtime(t), nil, "test")
	if err != nil {
		t.Fatal(err)
	}
	defer h.Shutdown(context.Background())
	warmRequest(t, h, "GET", flightReader, 404)
	warmRequest(t, h, "POST", warmAdmin+flightReader, 403)
	err = filepath.WalkDir(f.component.Settings.Cache.Location, func(path string, entry fs.DirEntry, err error) error {
		if err == nil && !entry.IsDir() {
			t.Errorf("unauthorized warmup wrote %s", path)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	var result WarmupResult
	body := warmRequest(t, h, "POST", warmAdmin+flightReader, 200, "X-Admin", "admin")
	if err := json.Unmarshal([]byte(body), &result); err != nil || result.Target != "GET:"+flightReader || result.Groups != 2 {
		t.Fatalf("unexpected result: %s", body)
	}
	if err := f.db.ExecStatements(context.Background(), "DROP TABLE records"); err != nil {
		t.Fatal(err)
	}
	if got := warmRequest(t, h, "GET", "/v1/api/records?tenant=2", 200); !strings.Contains(got, "22") {
		t.Fatalf("missing fixture row: %s", got)
	}
}

func TestWarmupAdminPathCollision(t *testing.T) {
	f := newConfigFixture(t)
	public := "/v1/api" + flightReader
	f.component.Routes = []*spec.Route{{Method: "GET", Path: flightReader, Internal: true}, {Method: "GET", Path: public}}
	_, err := flightConfig().NewHandler(f.runtime(t), nil, "test")
	if err == nil || !strings.Contains(err.Error(), "GET "+public) || !strings.Contains(err.Error(), "GET "+flightReader) {
		t.Fatalf("expected both owners: %v", err)
	}
}

func TestWarmupParameterizedInternalRoute(t *testing.T) {
	f := newConfigFixture(t)
	f.component.Routes[0] = &spec.Route{Method: "GET", Path: "/v1/api2/records/{id}", Internal: true}
	h, err := flightConfig().NewHandler(f.runtime(t), nil, "test")
	if err != nil {
		t.Fatal(err)
	}
	defer h.Shutdown(context.Background())
	warmRequest(t, h, "POST", warmAdmin+"/v1/api2/records/11", 200, "X-Admin", "admin")
}

func TestWarmupDelegatedRoutePolicy(t *testing.T) {
	reader := newConfigFixture(t)
	reader.component.Routes[0] = &spec.Route{Method: "GET", Path: flightReader, Internal: true}
	owner := newConfigFixture(t)
	owner.component.Key.Name = "Owner"
	owner.component.Routes = []*spec.Route{{Method: "GET", Path: "/v1/api/report", APIKeyHeader: "X-Owner", APIKeyValue: "owner"}, {Method: "GET", Path: "/v1/api2/excluded"}}
	owner.component.Settings = &spec.Settings{WarmupTarget: &spec.RouteRef{Method: "GET", Path: flightReader}}
	rt, err := druntime.NewRuntime([]*druntime.RegisteredComponent{owner.registration(t), reader.registration(t)})
	if err != nil {
		t.Fatal(err)
	}
	h, err := flightConfig().NewHandler(rt, nil, "test")
	if err != nil {
		t.Fatal(err)
	}
	defer h.Shutdown(context.Background())
	warmRequest(t, h, "POST", warmAdmin+"/v1/api2/excluded", 404)
	warmRequest(t, h, "POST", warmAdmin+"/report", 403, "X-Admin", "admin")
	body := warmRequest(t, h, "POST", warmAdmin+"/report", 200, "X-Admin", "admin", "X-Owner", "owner")
	if !strings.Contains(body, "GET:"+flightReader) {
		t.Fatalf("wrong target: %s", body)
	}
}

func TestWarmupAdminTemplatesOverlapAcrossMappings(t *testing.T) {
	internal := &spec.Route{Method: "GET", Path: "/internal/{id}/daily", Internal: true}
	public := &spec.Route{Method: "GET", Path: "/v1/api/internal/team/{period}", APIKeyHeader: "X-Owner", APIKeyValue: "owner"}
	for name, routes := range map[string][]*spec.Route{
		"internal first": {internal, public},
		"public first":   {public, internal},
	} {
		t.Run(name, func(t *testing.T) {
			f := newConfigFixture(t)
			f.component.Routes = routes
			_, err := flightConfig().NewHandler(f.runtime(t), nil, "test")
			if err == nil || !strings.Contains(err.Error(), "GET "+internal.Path) || !strings.Contains(err.Error(), "GET "+public.Path) {
				t.Fatalf("expected collision identifying both route owners, got %v", err)
			}
		})
	}
}

func TestWarmupAdminExactRouteWithinMapping(t *testing.T) {
	f := newConfigFixture(t)
	f.component.Routes = []*spec.Route{
		{Method: "GET", Path: "/v1/api/team/{period}"},
		{Method: "GET", Path: "/v1/api/team/daily", APIKeyHeader: "X-Owner", APIKeyValue: "owner"},
	}
	h, err := flightConfig().NewHandler(f.runtime(t), nil, "test")
	if err != nil {
		t.Fatal(err)
	}
	defer h.Shutdown(context.Background())
	warmRequest(t, h, "POST", warmAdmin+"/team/daily", 403, "X-Admin", "admin")
	warmRequest(t, h, "POST", warmAdmin+"/team/daily", 200, "X-Admin", "admin", "X-Owner", "owner")
	warmRequest(t, h, "POST", warmAdmin+"/team/week", 200, "X-Admin", "admin")
}
