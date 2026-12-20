package http

import (
	"context"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/viant/datly/bootstrap"
	dexec "github.com/viant/datly/exec"
	"github.com/viant/datly/internal/testharness/bqfetch"
	druntime "github.com/viant/datly/runtime"
	"github.com/viant/datly/spec"
	dsql "github.com/viant/datly/sql"
)

func TestWarmupResultFetchWorkers(t *testing.T) {
	type input struct{ ID, Seq int }
	type row struct {
		ID  int `sqlx:"id"`
		Seq int `sqlx:"seq"`
	}
	type output struct{ Rows []row }
	f := newConfigFixture(t)
	bq := bqfetch.New(t)
	c := f.component
	workers := 4
	c.Settings.Cache.Warmup = &spec.CacheWarmupSettings{Name: "by_id", IndexColumn: "id", IndexParameter: "ID", ResultFetchWorkers: &workers}
	c.Settings.Cache.Warmups = []*spec.CacheWarmupSettings{{Name: "by_seq", IndexColumn: "seq", IndexParameter: "Seq"}}
	c.Parameters = []*spec.Parameter{{Name: "ID", TypeExpr: "int", Source: spec.BindSource{Kind: "query", Name: "id"}}, {Name: "Seq", TypeExpr: "int", Source: spec.BindSource{Kind: "query", Name: "seq"}}, c.Parameters[1]}
	c.RootView.Source.SQL = "SELECT id,seq FROM records WHERE (:ID=0 OR id=:ID) AND (:Seq=0 OR seq=:Seq) ORDER BY id,seq"
	a, err := bootstrap.BuildArtifact(bootstrap.ArtifactInput{Component: c, InputType: reflect.TypeFor[input](), OutputType: reflect.TypeFor[output](), DirectViewField: "Rows"})
	require.NoError(t, err)
	reader, err := a.ReaderCompilation().NewExecution(bootstrap.ReaderRuntimeConfig{SQL: &dsql.SQLComponent{DB: bq.DB}})
	require.NoError(t, err)
	rt, err := druntime.NewRuntime([]*druntime.RegisteredComponent{{Component: a.Component, Input: a.Input, OutputType: reflect.TypeFor[output](), Reader: reader}})
	require.NoError(t, err)
	h, err := warmupConfig().NewHandler(rt, nil, "test")
	require.NoError(t, err)
	defer h.Shutdown(context.Background())
	post := func(name string) {
		req := httptest.NewRequest("POST", "/admin/warm/records", strings.NewReader(`{"select":[{"warmup":"`+name+`"}]}`))
		req.Header.Set("X-Admin", "admin")
		res := httptest.NewRecorder()
		h.ServeHTTP(res, req)
		require.Equal(t, 200, res.Code, res.Body.String())
	}
	post("by_id")
	parallel, pages := bq.Take()
	require.Len(t, parallel, 1)
	require.Equal(t, []string{"1:2", "3:2", "5:2", "7:2"}, pages)
	target := dexec.ComponentTarget{Component: c.Key, Route: spec.RouteRef{Method: "GET", Path: "/api/records"}}
	v, err := rt.InvokeComponent(t.Context(), dexec.ComponentRequest{Target: target, Input: &input{ID: 7}, ReaderOptions: &dexec.ReaderOptions{CacheOnly: true}})
	require.NoError(t, err)
	rows := v.(*output).Rows
	require.Len(t, rows, 9)
	for i, r := range rows {
		require.Equal(t, row{7, i}, r)
	}
	queries, pages := bq.Take()
	require.Empty(t, queries)
	require.Empty(t, pages)
	post("by_seq")
	seq, pages := bq.Take()
	require.Len(t, seq, 1)
	require.Equal(t, []string{"next"}, pages)
	_, err = rt.InvokeComponent(t.Context(), dexec.ComponentRequest{Target: target, Input: &input{}, ReaderOptions: &dexec.ReaderOptions{RefreshCache: true}})
	require.NoError(t, err)
	_, pages = bq.Take()
	require.Equal(t, []string{"next"}, pages)
}
