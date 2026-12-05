package report

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/viant/bindly/provider/values"
	"github.com/viant/datly/bootstrap"
	"github.com/viant/datly/exec"
	"github.com/viant/datly/internal/testharness/sqlite"
	druntime "github.com/viant/datly/runtime"
	"github.com/viant/datly/spec"
	dsql "github.com/viant/datly/sql"
	"github.com/viant/sqlx/io/read/cache"
)

func TestReadFixedSourceKeepsNativeWarmupProjection(t *testing.T) {
	type input struct{ Tenant int }
	type row struct {
		ID    int `sqlx:"id"`
		Spend int `sqlx:"spend"`
	}
	type output struct{ Rows []row }

	ctx := t.Context()
	db := sqlite.New(t)
	require.NoError(t, db.ExecStatements(ctx,
		"CREATE TABLE facts(id INTEGER, tenant INTEGER, spend INTEGER)",
		"INSERT INTO facts VALUES(11, 1, 17),(22, 2, 29)",
	))
	required := true
	component := &spec.Component{
		Key:    spec.Key{Kind: spec.KindComponent, Scope: "report/fixed", Name: "Facts"},
		Routes: []*spec.Route{{Method: "GET", Path: "/internal/facts"}},
		Settings: &spec.Settings{Cache: &spec.CacheSettings{
			Enabled: true, Location: t.TempDir(), TTL: "1m",
			Warmup: &spec.CacheWarmupSettings{Cases: []*spec.CacheWarmupCase{{
				Set: []*spec.CacheWarmupParam{{Name: "Tenant", Values: []string{"1", "3"}}},
			}}},
		}},
		Parameters: []*spec.Parameter{
			{Name: "Tenant", Required: &required, Source: spec.BindSource{Kind: "query", Name: "tenant"}},
			{Name: "Rows", Source: spec.BindSource{Kind: "output", Name: "view"}},
		},
		RootView: &spec.View{Name: "facts", Source: &spec.ViewSource{
			SQL: "SELECT id, spend FROM facts WHERE tenant = :Tenant ORDER BY id",
		}},
	}
	artifact, err := bootstrap.BuildArtifact(bootstrap.ArtifactInput{
		Component: component, InputType: reflect.TypeFor[input](),
		OutputType: reflect.TypeFor[output](), DirectViewField: "Rows",
	})
	require.NoError(t, err)
	reader, err := artifact.ReaderCompilation().NewExecution(bootstrap.ReaderRuntimeConfig{SQL: &dsql.SQLComponent{DB: db.DB}})
	require.NoError(t, err)
	rt, err := druntime.NewRuntime([]*druntime.RegisteredComponent{{
		Component: artifact.Component, Input: artifact.Input, OutputType: reflect.TypeFor[output](), Reader: reader,
	}})
	require.NoError(t, err)
	target := exec.ComponentTarget{Component: component.Key, Route: spec.RouteRef{Method: "GET", Path: "/internal/facts"}}
	options := &exec.ReaderOptions{CacheOnly: true}
	scope := func(tenant int) exec.ProviderScope {
		return reportContractScope{values.New("query", map[string]any{"tenant": tenant})}
	}

	_, err = ReadFixedSource(ctx, rt, target, scope(1), options)
	require.ErrorIs(t, err, cache.ErrMiss)
	cases, err := rt.Warmup(ctx, target)
	require.NoError(t, err)
	require.Equal(t, 2, cases)
	require.NoError(t, db.ExecStatements(ctx, "DROP TABLE facts"))

	invocation := exec.CaptureContracts(ctx)
	actual, err := ReadFixedSource(invocation, rt, target, scope(1), options)
	require.NoError(t, err)
	require.Equal(t, []row{{ID: 11, Spend: 17}}, actual.(*output).Rows)
	effective, ok := exec.SelectedContract(invocation, target)
	require.True(t, ok)
	require.Equal(t, reflect.TypeFor[output](), effective.Output)

	empty, err := ReadFixedSource(ctx, rt, target, scope(3), options)
	require.NoError(t, err)
	require.Empty(t, empty.(*output).Rows)
	_, err = ReadFixedSource(ctx, rt, target, scope(2), options)
	require.ErrorIs(t, err, cache.ErrMiss)
}
