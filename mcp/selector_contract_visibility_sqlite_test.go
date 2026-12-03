package mcp_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/viant/bindly"
	"github.com/viant/datly/bootstrap"
	gateway "github.com/viant/datly/gateway/http"
	"github.com/viant/datly/internal/testharness/sqlite"
	"github.com/viant/datly/mcp"
	"github.com/viant/datly/mcp/invocation"
	druntime "github.com/viant/datly/runtime"
	"github.com/viant/datly/spec"
	dsql "github.com/viant/datly/sql"
	"github.com/viant/datly/sql/reader"
	"github.com/viant/mcp-protocol/schema"
	xcontract "github.com/viant/xdatly/contract"
	xmcp "github.com/viant/xdatly/handler/mcp"
	xreader "github.com/viant/xdatly/reader"
)

type selectorVisibilityInput struct {
	Fields []string `parameter:"Fields,kind=query,in=fields" querySelector:"view=records,property=fields"`
}

type selectorVisibilityRow struct {
	ID       int    `sqlx:"id" json:"id"`
	Label    string `sqlx:"label" json:"category_id"`
	Category int    `sqlx:"category_code|category_id" json:"-" selectorVisibility:"contract"`
	Legacy   string `sqlx:"legacy" json:"-"`
}

type selectorVisibilityOutput struct {
	Rows []*selectorVisibilityRow `json:"rows"`
}

func (*selectorVisibilityOutput) Contract(ctx context.Context, binder bindly.Binder) (*xcontract.Policy, error) {
	if _, ok := xmcp.LookupContext(ctx); !ok {
		return nil, nil
	}
	var state struct {
		Show bool `parameter:",kind=header,in=X-Show"`
	}
	if err := binder.Bind(ctx, &state); err != nil || !state.Show {
		return nil, err
	}
	return &xcontract.Policy{Name: "show-category", Field: func(_ string, parent reflect.Type, field *xcontract.Field) (*xcontract.Field, error) {
		if parent == reflect.TypeFor[selectorVisibilityRow]() && field.Name == "Category" {
			return field.SetTag("json", "recordCategory"), nil
		}
		return nil, nil
	}}, nil
}

func TestContractSelectorVisibilitySQLite(t *testing.T) {
	ctx := t.Context()
	h := sqlite.New(t)
	require.NoError(t, h.ExecStatements(ctx, "CREATE TABLE records(id INTEGER, label TEXT, category_code INTEGER, legacy TEXT, tenant INTEGER)", "INSERT INTO records VALUES(1,'allowed',7,'legacy',1),(2,'denied',8,'denied',2)"))
	component := &spec.Component{
		Key: spec.Key{Kind: spec.KindComponent, Name: "SelectorVisibility"},
		Routes: []*spec.Route{{Method: "GET", Path: "/selector-visibility", MCP: []*spec.MCPExposure{
			{Kind: spec.MCPExposureTool, Name: "selector_visibility"},
		}}},
		Parameters: []*spec.Parameter{{Name: "Rows", Source: spec.BindSource{Kind: "output", Name: "view"}}},
		RootView: &spec.View{Name: "records", Selector: &spec.Selector{AllowFields: true}, Source: &spec.ViewSource{
			SQL: "SELECT id,label,category_code,legacy FROM records WHERE tenant=1",
		}},
	}
	input := reflect.TypeFor[selectorVisibilityInput]()
	output := reflect.TypeFor[selectorVisibilityOutput]()
	artifact, err := bootstrap.BuildArtifact(bootstrap.ArtifactInput{Component: component, InputType: input, OutputType: output, DirectViewField: "Rows"})
	require.NoError(t, err)
	execution, err := reader.NewExecution(reader.Config{Component: artifact.Component, InputType: input, OutputType: output, Plan: artifact.Reader, SQL: &dsql.SQLComponent{DB: h.DB}})
	require.NoError(t, err)
	var queries atomic.Int64
	registered, err := artifact.Registration(druntime.RegisteredComponent{Reader: execution.WithQueryGuard(func(context.Context, *sql.DB, *xreader.ParameterizedQuery) error {
		queries.Add(1)
		return nil
	})})
	require.NoError(t, err)
	components := []*druntime.RegisteredComponent{registered}
	rt, err := druntime.NewRuntime(components)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, rt.Shutdown(context.Background())) })
	handler := gateway.NewHandler(rt, nil, "test")
	for _, fields := range [][]string{{"Category"}, {"CATEGORY"}, {"category_code"}, {"CATEGORY_CODE"}, {"recordCategory"}, {"id", "category_code"}} {
		before := queries.Load()
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/selector-visibility?"+url.Values{"fields": fields}.Encode(), nil))
		require.Equal(t, http.StatusBadRequest, response.Code, fields)
		require.Contains(t, response.Body.String(), "unknown field in the declared source projection", fields)
		require.Equal(t, before, queries.Load(), fields)
	}
	for _, fields := range [][]string{{"id", "category_id"}, {"id", "legacy"}} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/selector-visibility?"+url.Values{"fields": fields}.Encode(), nil))
		require.Equal(t, http.StatusOK, response.Code, response.Body.String())
		require.Contains(t, response.Body.String(), `"id":1`)
		require.NotContains(t, response.Body.String(), `"id":2`)
		if fields[1] == "category_id" {
			require.Contains(t, response.Body.String(), `"category_id":"allowed"`)
		}
	}

	service, err := mcp.New(mcp.Config{Components: components, Invoker: rt})
	require.NoError(t, err)
	entry, ok := service.Registry().ToolRegistry.Get("selector_visibility")
	require.True(t, ok)
	for _, tc := range []struct {
		show   bool
		fields []string
		want   string
	}{
		{false, []string{"recordCategory"}, ""},
		{true, []string{"id", "recordCategory"}, `{"rows":[{"id":1,"recordCategory":7}]}`},
		{true, []string{"category_code"}, ""},
		{true, []string{"Category"}, ""},
		{false, []string{"id", "recordCategory"}, ""},
		{false, []string{"id", "legacy"}, `{"rows":[{"id":1}]}`},
		{true, []string{"id", "category_id"}, `{"rows":[{"id":1,"category_id":"allowed"}]}`},
		{true, []string{"recordCategory"}, `{"rows":[{"recordCategory":7}]}`},
	} {
		t.Run(fmt.Sprint(tc.show, tc.fields), func(t *testing.T) {
			call := invocation.WithHTTPHeaders(ctx, http.Header{"X-Show": {fmt.Sprint(tc.show)}})
			before := queries.Load()
			result, rpcErr := entry.Handler(call, &schema.CallToolRequest{Method: schema.MethodToolsCall, Params: schema.CallToolRequestParams{
				Name: "selector_visibility", Arguments: map[string]any{"fields": tc.fields},
			}})
			require.Nil(t, rpcErr)
			if tc.want == "" {
				require.True(t, result.IsError != nil && *result.IsError, "%+v", result)
				require.Equal(t, before, queries.Load())
				return
			}
			require.True(t, result.IsError == nil || !*result.IsError, "%+v", result)
			encoded, err := json.Marshal(result.StructuredContent)
			require.NoError(t, err)
			require.JSONEq(t, tc.want, string(encoded))
			require.EqualValues(t, 1, queries.Load()-before)
		})
	}
}
