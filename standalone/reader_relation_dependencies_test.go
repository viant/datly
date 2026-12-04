package standalone

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/viant/datly/exec"
	"github.com/viant/datly/spec"
	"github.com/viant/datly/sql/reader"
	"github.com/viant/datly/standalone/config"
	fixture "github.com/viant/datly/standalone/testdata/app"
	"github.com/viant/datly/standalone/testdata/app/relationdependency"
)

func TestStandaloneReaderRelationDependencies(t *testing.T) {
	for _, eager := range []bool{false, true} {
		t.Run(fmt.Sprintf("eager=%v", eager), func(t *testing.T) {
			ctx := t.Context()
			f := fixture.New(t)
			require.NoError(t, f.DB.ExecStatements(ctx, "CREATE TABLE relation_wait(id INTEGER)", "INSERT INTO relation_wait SELECT id FROM records",
				"CREATE TABLE relation_rule(id INTEGER)", "INSERT INTO relation_rule SELECT id FROM records"))
			cfg, err := (config.Loader{}).Load(ctx, f.Config)
			require.NoError(t, err)
			scope := relationdependency.LinkedType.PkgPath()
			cfg.GoBootstrap = &config.Packages{Packages: []string{scope}, LinkedOnly: !eager, EagerComponents: eager}
			target := exec.ComponentTarget{
				Component: spec.Key{Kind: spec.KindComponent, Scope: scope, Name: "Read"},
				Route:     spec.RouteRef{Method: http.MethodGet, Path: "/ordered-relations"},
			}
			options := Options{Config: cfg}
			edge := reader.RelationDependency{Relation: "Wait", DependsOn: "Rule"}
			options.ReaderRelationDependencies = map[exec.ComponentTarget][]reader.RelationDependency{target: {edge}}
			bad := reader.RelationDependency{Relation: "Wait", DependsOn: "missing"}
			t.Run("invalid holder", func(t *testing.T) {
				invalid := options
				invalid.ReaderRelationDependencies = map[exec.ComponentTarget][]reader.RelationDependency{target: {bad}}
				server, err := New(t.Context(), invalid)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, server.Shutdown(context.Background())) })
				require.ErrorContains(t, server.Reload(t.Context(), 1), "unknown ordinary sibling holder")
			})
			t.Run("invalid route", func(t *testing.T) {
				invalid := options
				wrong := target
				wrong.Route.Path = "/unrelated"
				invalid.ReaderRelationDependencies = map[exec.ComponentTarget][]reader.RelationDependency{wrong: {edge}}
				server, err := New(t.Context(), invalid)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, server.Shutdown(context.Background())) })
				require.ErrorContains(t, server.Reload(t.Context(), 1), "target is not selected")
			})
			t.Run("source discovery only", func(t *testing.T) {
				unlinked := *options.Config
				unlinked.GoBootstrap = &config.Packages{Packages: []string{scope}}
				invalid := options
				invalid.Config = &unlinked
				server, err := New(t.Context(), invalid)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, server.Shutdown(context.Background())) })
				require.ErrorContains(t, server.Reload(t.Context(), 1), "require GoBootstrap linked-only or eager components")
			})
			server, err := New(ctx, options)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, server.Shutdown(context.Background())) })
			options.ReaderRelationDependencies[target][0] = bad
			require.NoError(t, server.Reload(ctx, 1), "host retains an immutable copy of its declarations")
			response := httptest.NewRecorder()
			server.ServeHTTP(response, httptest.NewRequest(http.MethodGet, target.Route.Path, nil))
			require.Equal(t, http.StatusOK, response.Code, response.Body.String())
			require.Contains(t, response.Body.String(), `"wait":[{"id":1}]`)
			require.Contains(t, response.Body.String(), `"rule":[{"id":1}]`)
			other := httptest.NewRecorder()
			server.ServeHTTP(other, httptest.NewRequest(http.MethodGet, "/unrelated-relations", nil))
			require.Equal(t, http.StatusOK, other.Code, other.Body.String())
			require.Contains(t, other.Body.String(), `"rows":[{"id":1}`)
		})
	}
}
