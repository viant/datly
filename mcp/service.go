// Package mcp compiles route exposures into an immutable Datly MCP catalog and
// a fresh upstream protocol registry.
package mcp

import (
	"context"
	"errors"
	"fmt"

	bindresource "github.com/viant/bindly/resource"
	"github.com/viant/datly/exec"
	mcpresource "github.com/viant/datly/mcp/resource"
	"github.com/viant/datly/runtime/registry"
	"github.com/viant/datly/spec"
	"github.com/viant/jsonrpc"
	"github.com/viant/mcp-protocol/authorization"
	"github.com/viant/mcp-protocol/schema"
	mcpserver "github.com/viant/mcp-protocol/server"
	xmcp "github.com/viant/xdatly/handler/mcp"
)

type Config struct {
	// EnableDescribeTool exposes exact-name discovery through standard tools/call.
	EnableDescribeTool bool
	// StrictArguments rejects undeclared tool arguments and unknown ordinary
	// JSON body members through the native decoder. The default ignores
	// extra names without granting them input, binding or authorization authority.
	StrictArguments   bool
	Folders           []mcpresource.Folder
	Components        []*registry.RegisteredComponent
	Invoker           exec.ComponentInvoker
	Client            xmcp.Client
	Resources         *bindresource.Store
	ResourceBaseURI   string
	Authorization     *authorization.Policy
	AuthorizeTool     func(context.Context, exec.ComponentTarget) error
	AuthorizeResource func(context.Context, string) error
	// ToolMetadata supplies host-owned application annotations for
	// MCP tools. The compiler merges it into schema.Tool.Meta without allowing
	// a host to replace the tool name or input/output contract.
	ToolMetadata func(context.Context, exec.ComponentTarget) (map[string]interface{}, error)
	// LinkedArtifact is authoritative immutable deployment provenance. Every
	// exposed component gets its actual key and compiled route schema fingerprint.
	LinkedArtifact *exec.LinkedArtifact
	// Deprecated: component binding belongs to resource/datasource execution.
	// Setting RequireComponentBinding returns a construction error; MCP tools
	// accept ordinary schema arguments under their existing authorization.
	RequireComponentBinding bool
	// Catalog callbacks authorize metadata independently of execution. They are
	// evaluated for the request's pinned generation, never from skill frontmatter.
	AuthorizeCatalogTool     func(context.Context, exec.ComponentTarget, string) error
	AuthorizeCatalogResource func(context.Context, string, string) error
	// Indexed publishes tool identities without eager component contracts.
	Indexed []*spec.Component
	Loader  ComponentLoader
}

type ComponentLoader interface {
	LoadComponent(context.Context, spec.Key) (*registry.RegisteredComponent, error)
}

type ComponentRouteResolver interface {
	ResolveComponentRoute(method, path string) (spec.Key, *spec.Route, bool)
}

type Service struct {
	client                   xmcp.Client
	contractResolver         exec.ContractResolver
	catalog                  *Catalog
	registry                 *mcpserver.Registry
	resources                *mcpresource.Handler
	policy                   *authorization.Policy
	lazy                     *lazyCatalog
	authorizeResource        func(context.Context, string) error
	authorizeCatalogTool     func(context.Context, exec.ComponentTarget, string) error
	authorizeCatalogResource func(context.Context, string, string) error
}

func (s *Service) ReadResource(ctx context.Context, request *schema.ReadResourceRequest) (*schema.ReadResourceResult, *jsonrpc.Error) {
	if s != nil && s.lazy != nil {
		// Exact native mappings retain priority, including their terminal errors.
		active := s.lazy.service()
		if ctx != nil && request != nil && active.catalog != nil && active.catalog.resources != nil {
			if _, err := active.catalog.resources.Resolve(request.Params.Uri); errors.Is(err, mcpresource.ErrNotFound) {
				if err := s.PrepareTool(ctx, "resource/get"); err != nil {
					return nil, jsonrpc.NewInternalError("prepare resource resolver", nil)
				}
			}
		}
		return s.lazy.service().ReadResource(ctx, request)
	}
	if s == nil || s.resources == nil {
		return nil, jsonrpc.NewInternalError("MCP resource service is unavailable", nil)
	}
	if s.authorizeResource != nil {
		if request == nil || s.authorizeResource(ctx, request.Params.Uri) != nil {
			return nil, jsonrpc.NewInvalidRequest("MCP resource authorization denied", nil)
		}
	}
	if ctx != nil && request != nil && s.catalog != nil && s.catalog.resources != nil {
		if _, err := s.catalog.resources.Resolve(request.Params.Uri); errors.Is(err, mcpresource.ErrNotFound) {
			if result, protocolErr, handled := s.readNamespaceResource(ctx, request); handled {
				return result, protocolErr
			}
		}
	}
	return s.resources.Handle(ctx, request)
}

func New(config Config) (*Service, error) {
	return config.Compile(context.Background())
}

// Compile stages resource snapshots in the caller's generation context.
func (config Config) Compile(ctx context.Context) (*Service, error) {
	if config.RequireComponentBinding {
		return nil, fmt.Errorf("MCP component wire binding is unsupported; declare component identity on the resource or datasource")
	}
	if ctx == nil {
		return nil, fmt.Errorf("MCP staging context is required")
	}
	if config.LinkedArtifact != nil {
		artifact := *config.LinkedArtifact
		if err := artifact.Validate(); err != nil {
			return nil, err
		}
		config.LinkedArtifact = &artifact
	}
	return (&serviceCompiler{config: config}).Compile(ctx)
}

func (s *Service) Catalog() *Catalog {
	if s == nil {
		return nil
	}
	if s.lazy != nil {
		return s.lazy.service().Catalog()
	}
	return s.catalog
}

func (s *Service) Registry() *mcpserver.Registry {
	if s == nil {
		return nil
	}
	if s.lazy != nil {
		return s.lazy.service().Registry()
	}
	return s.registry
}

func (s *Service) PrepareTool(ctx context.Context, name string) error {
	if s == nil || s.lazy == nil {
		return nil
	}
	return s.lazy.prepareTool(ctx, name)
}

func (s *Service) PrepareTools(ctx context.Context) error {
	if s == nil || s.lazy == nil {
		return nil
	}
	return s.lazy.prepareAll(ctx)
}

// Authorization returns a detached copy of the validated transport policy.
func (s *Service) Authorization() *authorization.Policy {
	if s == nil {
		return nil
	}
	return cloneAuthorizationPolicy(s.policy)
}
