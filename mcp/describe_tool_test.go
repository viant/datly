package mcp

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/viant/authz"
	"github.com/viant/datly/exec"
	"github.com/viant/datly/spec"
	"github.com/viant/mcp-protocol/schema"
	protocol "github.com/viant/mcp-protocol/server"
)

func TestDescribeToolLooksUpOnlySelectedEntry(t *testing.T) {
	registry := protocol.NewRegistry()
	visits := 0
	for i := 0; i < 140; i++ {
		name := fmt.Sprintf("tool_%03d", i)
		registry.RegisterTool(&protocol.ToolEntry{Metadata: schema.Tool{Name: name}, MetadataFor: func(context.Context) (schema.Tool, error) {
			visits++
			require.Equal(t, "tool_092", name)
			return schema.Tool{Name: name, InputSchema: schema.ToolInputSchema{Type: "object"}}, nil
		}})
	}
	s := &Service{registry: registry}
	require.NoError(t, s.registerDescribeTool())
	helper, ok := registry.ToolRegistry.Get("describe_tool")
	require.True(t, ok)
	req := &schema.CallToolRequest{Params: schema.CallToolRequestParams{Arguments: map[string]any{"name": "tool_092"}}}
	got, e := helper.Handler(t.Context(), req)
	require.Nil(t, e)
	obj := got.StructuredContent.(map[string]any)
	tools := obj["tools"].([]any)
	require.Len(t, tools, 1)
	require.Equal(t, "tool_092", tools[0].(map[string]any)["name"])
	require.Equal(t, 1, visits)
	req.Params.Arguments["name"] = "missing"
	got, e = helper.Handler(t.Context(), req)
	require.Nil(t, e)
	require.Empty(t, got.StructuredContent.(map[string]any)["tools"])
	require.Equal(t, 1, visits)
}

func TestDescribeToolLazyCatalogVisibility(t *testing.T) {
	target, dependency := lazyToolComponent(t), lazyAuthComponent(t)
	loader := newLazyIndexedLoader(target, dependency)
	loader.resolve = true
	var deniedAction string
	service, err := New(Config{
		EnableDescribeTool: true,
		Indexed:            []*spec.Component{target.Component, dependency.Component}, Loader: loader, Invoker: &serviceInvoker{},
		AuthorizeCatalogTool: func(_ context.Context, _ exec.ComponentTarget, action string) error {
			if action == deniedAction {
				return authz.ErrDenied
			}
			return nil
		},
	})
	require.NoError(t, err)
	lookup := func(name string) []any {
		helper, exists := service.Registry().ToolRegistry.Get(DescribeToolName)
		require.True(t, exists)
		req := &schema.CallToolRequest{Params: schema.CallToolRequestParams{Arguments: map[string]any{"name": name}}}
		got, rpcErr := helper.Handler(t.Context(), req)
		require.Nil(t, rpcErr)
		return got.StructuredContent.(map[string]any)["tools"].([]any)
	}
	missing := lookup("missing")
	require.Empty(t, missing)
	require.Empty(t, loader.calls)
	for _, action := range []string{"discover", "describe"} {
		deniedAction = action
		require.Equal(t, missing, lookup("indexed.lazy"))
	}
	deniedAction = ""
	require.Len(t, lookup("indexed.lazy"), 1)
	require.Equal(t, map[string]int{"Tool": 1, "Auth": 1}, loader.calls)
}

func TestDescribeToolReservesNameOnlyWhenEnabled(t *testing.T) {
	component := lazyToolComponent(t).Component
	component.Routes[0].MCP[0].Name = DescribeToolName
	config := Config{Indexed: []*spec.Component{component}, Loader: newLazyIndexedLoader(), Invoker: &serviceInvoker{}}
	_, err := New(config)
	require.NoError(t, err)
	config.EnableDescribeTool = true
	_, err = New(config)
	require.ErrorContains(t, err, "duplicate indexed MCP tool")
	s := &Service{registry: protocol.NewRegistry()}
	require.NoError(t, s.registerDescribeTool())
	require.ErrorContains(t, s.registerDescribeTool(), "duplicate MCP tool")
}

func BenchmarkDescribeToolIndexed(b *testing.B) {
	for _, count := range []int{1, 140, 1400} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			s := &Service{registry: protocol.NewRegistry()}
			for i := 0; i < count; i++ {
				s.registry.RegisterTool(&protocol.ToolEntry{Metadata: schema.Tool{Name: fmt.Sprintf("tool_%03d", i), InputSchema: schema.ToolInputSchema{Type: "object"}}})
			}
			require.NoError(b, s.registerDescribeTool())
			helper, _ := s.registry.ToolRegistry.Get(DescribeToolName)
			req := &schema.CallToolRequest{Params: schema.CallToolRequestParams{Arguments: map[string]any{"name": "tool_000"}}}
			b.ReportAllocs()
			for b.Loop() {
				if _, e := helper.Handler(b.Context(), req); e != nil {
					b.Fatal(e)
				}
			}
		})
	}
}
