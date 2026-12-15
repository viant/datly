package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/viant/authz"
	"github.com/viant/datly/repository"
	"github.com/viant/datly/repository/contract"
	"github.com/viant/datly/repository/path"
)

func TestAuthorizationCORSBelongsToRegisteredRoute(t *testing.T) {
	ctx := context.Background()
	repo, err := repository.New(ctx, repository.WithNoPlugin(), repository.WithRefreshDisabled(true))
	require.NoError(t, err)
	for _, ref := range []AuthorizationMatch{
		{http.MethodGet, "/items/exact"},
		{http.MethodOptions, "/items/{id}"},
		{http.MethodGet, "/items/overridden"},
	} {
		component, err := repository.NewComponent(contract.NewPath(ref.Method, ref.Path))
		require.NoError(t, err)
		repo.Register(component)
	}
	config := authorizationFixture()
	config.Authorization.Exclude = nil
	config.Authorization.Policies["denied"] = authz.Policy{Mode: "deny"}
	config.Authorization.Overrides = []AuthorizationOverride{
		{Match: AuthorizationMatch{http.MethodOptions, "/items/overridden"}, Policy: "denied"},
	}
	allowedOrigin, otherOrigin := "https://route.example", "https://global.example"
	config.CORS = path.DefaultCors()
	config.CORS.AllowOrigins = &[]string{allowedOrigin, otherOrigin}
	for _, item := range repo.Container().Items {
		for _, route := range item.Paths {
			if route.URI == "/items/exact" {
				route.Cors = &path.Cors{AllowOrigins: &[]string{allowedOrigin}}
			}
		}
	}
	calls := 0
	providerError := ErrUnauthenticated
	config.AuthorizationProviders = map[string]AuthorizationProvider{
		"identity": func(ctx context.Context, _ *http.Request) (context.Context, authz.Facts, error) {
			calls++
			return ctx, authz.Facts{}, providerError
		},
	}
	require.NoError(t, config.Init(ctx))
	router, err := NewRouter(ctx, repo, config, nil, nil, nil)
	require.NoError(t, err)
	for _, test := range []struct {
		method, uri, origin, allowOrigin string
		preflight                        bool
		status, expectedCalls            int
	}{
		{http.MethodOptions, "/items/exact", allowedOrigin, allowedOrigin, true, 200, 0},
		{http.MethodOptions, "/items/exact", otherOrigin, "", true, 200, 0},
		{http.MethodOptions, "/items/other", allowedOrigin, allowedOrigin, true, 401, 1},
		{http.MethodOptions, "/items/overridden", allowedOrigin, allowedOrigin, true, 403, 1},
		{http.MethodOptions, "/items/exact", allowedOrigin, allowedOrigin, false, 401, 2},
		{http.MethodGet, "/items/exact", allowedOrigin, allowedOrigin, false, 401, 3},
		{http.MethodGet, "/items/exact", otherOrigin, "", false, 401, 4},
		{http.MethodGet, "/missing", allowedOrigin, "", false, 401, 5},
	} {
		request := httptest.NewRequest(test.method, test.uri, nil)
		request.Header.Set("Origin", test.origin)
		if test.preflight {
			request.Header.Set("Access-Control-Request-Method", http.MethodGet)
		}
		response := httptest.NewRecorder()
		router.Handle(response, request)
		require.Equal(t, test.status, response.Code, "%s %s", test.method, test.uri)
		require.Equal(t, test.allowOrigin, response.Header().Get("Access-Control-Allow-Origin"), test.uri)
		require.Equal(t, test.expectedCalls, calls)
	}

	providerError = authz.ErrUnavailable
	request := httptest.NewRequest(http.MethodGet, "/items/exact", nil)
	request.Header.Set("Origin", allowedOrigin)
	response := httptest.NewRecorder()
	router.Handle(response, request)
	require.Equal(t, http.StatusServiceUnavailable, response.Code)
	require.Equal(t, allowedOrigin, response.Header().Get("Access-Control-Allow-Origin"))
	require.Contains(t, response.Header().Values("Vary"), "Origin")
}

func TestAuthorizationValidatesRegisteredRoutes(t *testing.T) {
	ctx := context.Background()
	repo, err := repository.New(ctx, repository.WithNoPlugin(), repository.WithRefreshDisabled(true))
	require.NoError(t, err)
	component, err := repository.NewComponent(contract.NewPath(http.MethodGet, "/items/{id}"))
	require.NoError(t, err)
	repo.Register(component)
	config := authorizationFixture()
	config.AuthorizationProviders = map[string]AuthorizationProvider{
		"identity": func(ctx context.Context, _ *http.Request) (context.Context, authz.Facts, error) {
			return ctx, authz.Facts{}, ErrUnauthenticated
		},
	}
	require.NoError(t, config.Init(ctx))
	status := http.NotFoundHandler()
	config.Authorization.Overrides = append(config.Authorization.Overrides,
		AuthorizationOverride{Match: AuthorizationMatch{http.MethodGet, "/items/42"}, Policy: "reviewer"},
		AuthorizationOverride{Match: AuthorizationMatch{http.MethodGet, config.Meta.OpenApiURI}, Policy: "reader"},
	)
	_, err = NewRouter(ctx, repo, config, nil, status, nil)
	require.NoError(t, err)
	config.Authorization.Overrides[0].Match.Path = "/items/{other}"
	_, err = NewRouter(ctx, repo, config, nil, status, nil)
	require.ErrorContains(t, err, "authorization override GET:/items/{other} does not match a registered route")
	config.Authorization.Overrides[0].Match.Path = "/items/{id}"
	config.Authorization.Exclude[0].Method = http.MethodPost
	_, err = NewRouter(ctx, repo, config, nil, status, nil)
	require.ErrorContains(t, err, "authorization exclusion POST:/healthz does not match a registered route")
}

func TestAuthorizationPreflightFollowsRouteRefresh(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	writeRoute := func(name string) {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name+".yaml"), []byte("Routes:\n  - Method: GET\n    URI: /"+name+"\n"), 0600))
	}
	writeRoute("first")
	config := authorizationFixture()
	config.RouteURL = dir
	config.SyncFrequencyMs = 5
	config.Authorization.Overrides = nil
	config.Authorization.Exclude = nil
	config.AuthorizationProviders = map[string]AuthorizationProvider{
		"identity": func(ctx context.Context, _ *http.Request) (context.Context, authz.Facts, error) {
			return ctx, authz.Facts{}, ErrUnauthenticated
		},
	}
	service, err := New(ctx, WithConfig(config))
	require.NoError(t, err)
	defer service.Close()

	preflightStatus := func(name string) int {
		request := httptest.NewRequest(http.MethodOptions, "/"+name, nil)
		request.Header.Set("Origin", "https://client.example")
		request.Header.Set("Access-Control-Request-Method", http.MethodGet)
		response := httptest.NewRecorder()
		service.ServeHTTP(response, request)
		return response.Code
	}
	require.Equal(t, http.StatusOK, preflightStatus("first"))
	require.Equal(t, http.StatusUnauthorized, preflightStatus("added"))
	writeRoute("added")
	require.Eventually(t, func() bool {
		return preflightStatus("added") == http.StatusOK
	}, 3*time.Second, 20*time.Millisecond)
	require.Empty(t, config.Authorization.Overrides, "preflights must belong to the router generation")
}
