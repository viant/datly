package mcp

import (
	"context"
	"errors"
	"fmt"

	"github.com/viant/datly/mcp/internal/access"
	"github.com/viant/jsonrpc"
	"github.com/viant/mcp-protocol/schema"
)

// DescribeToolName is the published name of the optional exact catalog lookup tool.
const DescribeToolName = "describe_tool"

func (s *Service) registerDescribeTool() error {
	registry := s.Registry()
	if _, exists := registry.ToolRegistry.Get(DescribeToolName); exists {
		return fmt.Errorf("duplicate MCP tool name %q", DescribeToolName)
	}
	if s.lazy != nil {
		if _, exists := s.lazy.targets[DescribeToolName]; exists {
			return fmt.Errorf("duplicate indexed MCP tool name %q", DescribeToolName)
		}
	}
	registry.RegisterToolWithSchema(DescribeToolName, "Describe one caller-visible MCP tool by exact published name. Returns a tools list with zero or one entry.",
		schema.ToolInputSchema{Type: "object", Properties: schema.ToolInputSchemaProperties{"name": {"type": "string", "minLength": 1}}, Required: []string{"name"}},
		&schema.ToolOutputSchema{Type: "object", Properties: schema.ToolInputSchemaProperties{"tools": {"type": "array", "maxItems": 1, "items": map[string]any{"type": "object"}}}, Required: []string{"tools"}}, s.describeNamedTool)
	return nil
}

func (s *Service) describeNamedTool(ctx context.Context, req *schema.CallToolRequest) (*schema.CallToolResult, *jsonrpc.Error) {
	if req == nil {
		return nil, jsonrpc.NewInvalidParamsError("name is required", nil)
	}
	name, ok := req.Params.Arguments["name"].(string)
	if !ok || name == "" {
		return nil, jsonrpc.NewInvalidParamsError("name must be a nonempty string", nil)
	}
	result := schema.ListToolsResult{Tools: []schema.Tool{}, ResultType: schema.ResultTypeComplete, CacheScope: schema.ListToolsResultCacheScopePrivate}
	if err := ctx.Err(); err != nil {
		return nil, jsonrpc.NewInternalError("MCP tool catalog is unavailable", nil).WithCause(err)
	}
	if err := s.PrepareTool(ctx, name); err != nil {
		return nil, jsonrpc.NewInternalError("MCP tool is unavailable", nil).WithCause(err)
	}
	if s.lazy != nil {
		s = s.lazy.service()
	}
	entry, exists := s.registry.ToolRegistry.Get(name)
	if !exists {
		return structuredMetadataResult(result)
	}
	for _, action := range []string{"discover", "describe"} {
		err := s.AuthorizeCatalogTool(ctx, name, action)
		if cancelled := ctx.Err(); cancelled != nil {
			err = errors.Join(err, cancelled)
		}
		if err != nil {
			if access.Denied(err) {
				return structuredMetadataResult(result)
			}
			return nil, jsonrpc.NewInternalError("MCP tool catalog is unavailable", nil).WithCause(err)
		}
	}
	metadata := entry.Metadata
	if entry.MetadataFor != nil {
		var err error
		metadata, err = entry.MetadataFor(ctx)
		if err != nil {
			return nil, jsonrpc.NewInternalError("MCP tool metadata is unavailable", nil).WithCause(err)
		}
	}
	if !schema.IsProtocolNewer(req.Params.Meta.IoModelcontextprotocolProtocolVersion, "2025-03-26") {
		metadata.OutputSchema = nil
	}
	metadata, _, err := s.DescribeTool(ctx, metadata)
	if err != nil {
		return nil, jsonrpc.NewInternalError("MCP tool description is unavailable", nil).WithCause(err)
	}
	result.Tools = append(result.Tools, metadata)
	return structuredMetadataResult(result)
}
