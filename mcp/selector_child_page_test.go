package mcp

import (
	"context"
	"encoding/json"
	"net/http/httptest"

	"github.com/stretchr/testify/require"
	fixture "github.com/viant/datly/bootstrap/testdata/companionchildpage"
	dexec "github.com/viant/datly/exec"
	gateway "github.com/viant/datly/gateway/http"
	"github.com/viant/datly/gateway/openapi"
	"github.com/viant/datly/gateway/openapi/openapi3"
	"github.com/viant/datly/internal/testharness/mcpclient"
	druntime "github.com/viant/datly/runtime"
	"github.com/viant/mcp-protocol/schema"
	"reflect"
	"sync"
	"testing"
)

func TestMCPOnlyChildSelectorTransport(t *testing.T) {
	const path = "/mcp-only-child"
	var config Config
	service := selectorSideService(t, reflect.TypeFor[fixture.MCPOnlyComponent](), reflect.TypeFor[fixture.Input](), reflect.TypeFor[fixture.Output](), "ReadMCPOnlyChild", func(value *Config) {
		config = *value
	})
	client := mcpclient.New(t, service, schema.LatestProtocolVersion)
	listed, err := client.ListTools(t.Context(), nil)
	require.NoError(t, err)
	require.Len(t, listed.Tools, 1)
	for _, name := range []string{"page", "childPage", "childLimit", "childOffset", "childFields", "childOrderBy"} {
		require.Contains(t, listed.Tools[0].InputSchema.Properties, name)
	}
	for _, tc := range []struct {
		args     map[string]any
		children int
	}{
		{map[string]any{"page": 1}, 1},
		{map[string]any{"page": 1, "childLimit": 1, "childPage": 2}, 0},
		{map[string]any{"page": 1, "childLimit": 1, "childOffset": 1}, 0},
		{map[string]any{"page": 1, "childFields": []string{"label"}, "childOrderBy": []string{"id DESC"}}, 1},
	} {
		result, err := client.CallTool(t.Context(), &schema.CallToolRequestParams{Name: "records.select", Arguments: tc.args})
		require.NoError(t, err)
		require.False(t, result.IsError != nil && *result.IsError, "%+v", result)
		body, err := json.Marshal(result.StructuredContent)
		require.NoError(t, err)
		var output fixture.Output
		require.NoError(t, json.Unmarshal(body, &output))
		require.Len(t, output.Data, 2)
		for _, row := range output.Data {
			require.Len(t, row.Children, tc.children)
			if _, projected := tc.args["childFields"]; projected {
				require.Zero(t, row.Children[0].ID)
				require.NotEmpty(t, row.Children[0].Label)
			}
		}
	}
	runtime := config.Invoker.(*druntime.Runtime)
	require.NotNil(t, runtime)
	document, err := openapi.NewSnapshot(t.Context(), openapi.Request{
		Info: openapi3.Info{Title: "Child selectors", Version: "1"}, Components: config.Components, Visibility: runtime,
	})
	require.NoError(t, err)
	encoded, err := document.Export("json")
	require.NoError(t, err)
	require.Contains(t, string(encoded), `"name": "page"`)
	for _, name := range []string{"childPage", "childLimit", "childOffset", "childFields", "childSort"} {
		require.NotContains(t, string(encoded), `"name": "`+name+`"`)
	}

	server := gateway.NewHandler(runtime, nil, "test")
	baseline := httptest.NewRecorder()
	server.ServeHTTP(baseline, httptest.NewRequest("GET", path+"?page=1", nil))
	require.Equal(t, 200, baseline.Code, baseline.Body.String())
	for _, query := range []string{
		"childLimit=1&childPage=2&childFields=label&childSort=id+DESC",
		"childLimit=bad&childPage=bad&childOffset=bad&childFields=unknown&childSort=unknown",
	} {
		response := httptest.NewRecorder()
		server.ServeHTTP(response, httptest.NewRequest("GET", path+"?page=1&"+query, nil))
		require.Equal(t, 200, response.Code, response.Body.String())
		require.JSONEq(t, baseline.Body.String(), response.Body.String())
	}
}

func TestMCPChildPageDoesNotBecomeDeferredRootPage(t *testing.T) {
	var observed *selectorInvocationObserver
	service := selectorSideService(t, reflect.TypeFor[fixture.Component](), reflect.TypeFor[fixture.Input](), reflect.TypeFor[fixture.Output](), "ReadNestedPage", func(config *Config) {
		observed = &selectorInvocationObserver{ComponentInvoker: config.Invoker}
		config.Invoker = observed
	})
	client := mcpclient.New(t, service, schema.LatestProtocolVersion)
	for _, tc := range []struct{ page, children int }{{1, 1}, {2, 0}} {
		result, err := client.CallTool(t.Context(), &schema.CallToolRequestParams{Name: "records.select", Arguments: map[string]any{"page": 1, "childPage": tc.page, "childLimit": 1}})
		require.NoError(t, err)
		require.False(t, result.IsError != nil && *result.IsError, "native cause: %v", observed.cause())
		wire, err := json.Marshal(result.StructuredContent)
		require.NoError(t, err)
		var output fixture.Output
		require.NoError(t, json.Unmarshal(wire, &output))
		require.Len(t, output.Data, 2, "child paging must not page the parent")
		for _, row := range output.Data {
			require.Len(t, row.Children, tc.children)
		}
	}
}

type selectorInvocationObserver struct {
	dexec.ComponentInvoker
	err error
	mu  sync.Mutex
}

func (o *selectorInvocationObserver) InvokeComponent(ctx context.Context, request dexec.ComponentRequest) (any, error) {
	value, err := o.ComponentInvoker.InvokeComponent(ctx, request)
	o.mu.Lock()
	o.err = err
	o.mu.Unlock()
	return value, err
}

func (o *selectorInvocationObserver) cause() error { o.mu.Lock(); defer o.mu.Unlock(); return o.err }
