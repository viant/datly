package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	documentation "github.com/viant/datly/documentation"
	"reflect"
	"sort"
	"strings"

	"github.com/viant/datly/exec"
	"github.com/viant/datly/mcp/invocation"
	mcpresource "github.com/viant/datly/mcp/resource"
	"github.com/viant/datly/mcp/tool"
	"github.com/viant/datly/runtime/output"
	"github.com/viant/datly/runtime/registry"
	"github.com/viant/datly/spec"
	"github.com/viant/jsonrpc"
	"github.com/viant/mcp-protocol/authorization"
	"github.com/viant/mcp-protocol/schema"
	mcpserver "github.com/viant/mcp-protocol/server"
)

const DefaultResourceBaseURI = "datly://localhost"

type serviceCompiler struct {
	config Config
}

type compiledPlans struct {
	inputs    *registry.InputCatalog
	tools     map[string]*tool.Plan
	resources []*mcpresource.Plan
}

func (c *serviceCompiler) Compile(ctx context.Context) (*Service, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	components, err := c.components()
	if err != nil {
		return nil, err
	}
	plans, err := c.plans(components)
	if err != nil {
		return nil, err
	}
	folders := append([]mcpresource.Folder(nil), c.config.Folders...)
	for _, entry := range components {
		if visibility, ok := c.config.Invoker.(interface{ ExposesComponent(spec.Key) bool }); ok && !visibility.ExposesComponent(entry.Component.Key) {
			continue
		}
		if entry.Component.Settings != nil {
			for _, folder := range entry.Component.Settings.MCPFolders {
				folders = append(folders, mcpresource.Folder{Namespace: folder.Namespace, Root: folder.Root, URIPrefix: folder.URIPrefix, Skills: folder.Skills})
			}
		}
	}
	files, err := (mcpresource.Publisher{Resources: c.config.Resources}).Compile(ctx, folders)
	if err != nil {
		return nil, err
	}
	plans.resources = append(plans.resources, files...)
	resources, err := mcpresource.NewCatalog(plans.resources)
	if err != nil {
		return nil, err
	}
	catalog := newCatalog(plans.tools, resources)
	catalog.describeToolEnabled = c.config.EnableDescribeTool
	var policy *authorization.Policy
	if len(c.config.Indexed) == 0 {
		policy, err = compileAuthorizationPolicy(c.config.Authorization, catalog)
	} else {
		policy, err = compileIndexedAuthorizationPolicy(c.config.Authorization, catalog, c.config.Indexed)
	}
	if err != nil {
		return nil, err
	}
	service, err := c.publish(ctx, catalog, policy, components)
	if err != nil {
		return nil, err
	}
	if len(c.config.Indexed) > 0 {
		service.lazy, err = newLazyCatalog(c.config, service)
		if err != nil {
			return nil, err
		}
	}
	if c.config.EnableDescribeTool {
		if err := service.registerDescribeTool(); err != nil {
			return nil, err
		}
	}
	return service, nil
}

func (c *serviceCompiler) components() ([]*registry.RegisteredComponent, error) {
	if c == nil || c.config.Invoker == nil {
		return nil, fmt.Errorf("MCP component invoker is required")
	}
	result := append([]*registry.RegisteredComponent(nil), c.config.Components...)
	for i, registered := range result {
		if registered == nil || registered.Component == nil || registered.Input == nil {
			return nil, fmt.Errorf("MCP registered component and input contract are required")
		}
		if registered.Output == nil {
			plan, err := (output.Compiler{}).Compile(output.CompileInput{Component: registered.Component, Type: registered.OutputType})
			if err != nil {
				return nil, fmt.Errorf("compile MCP output for %s: %w", registered.Component.Key.String(), err)
			}
			copy := *registered
			copy.Output = plan
			result[i] = &copy
		}
		if registered.Reader != nil && registered.Handler == nil {
			exposed := false
			for _, route := range registered.Component.Routes {
				if route == nil {
					continue
				}
				for _, exposure := range route.MCP {
					if exposure != nil && exposure.Kind == spec.MCPExposureTool {
						exposed = true
					}
				}
			}
			if exposed {
				plan, err := result[i].Output.WithMCPOutputRoot()
				if err != nil {
					return nil, fmt.Errorf("compile MCP public output for %s: %w", registered.Component.Key.String(), err)
				}
				copy := *result[i]
				copy.Output = plan
				result[i] = &copy
			}
		}
	}
	sort.SliceStable(result, func(i, j int) bool {
		return result[i].Component.Key.String() < result[j].Component.Key.String()
	})
	return result, nil
}

func (c *serviceCompiler) plans(components []*registry.RegisteredComponent) (*compiledPlans, error) {
	resourceCompiler, err := mcpresource.NewCompiler(resourceBaseURI(c.config.ResourceBaseURI))
	if err != nil {
		return nil, err
	}
	inputs, err := registry.NewInputCatalog(components)
	if err != nil {
		return nil, err
	}
	result := &compiledPlans{inputs: inputs, tools: map[string]*tool.Plan{}}
	toolCompiler := tool.NewCompiler(tool.WithStrictArguments(c.config.StrictArguments))
	for _, registered := range components {
		if mcpVisibility, ok := c.config.Invoker.(interface{ ExposesMCPComponent(spec.Key) bool }); ok {
			if !mcpVisibility.ExposesMCPComponent(registered.Component.Key) {
				continue
			}
		} else if visibility, ok := c.config.Invoker.(interface{ ExposesComponent(spec.Key) bool }); ok && !visibility.ExposesComponent(registered.Component.Key) {
			continue
		}
		for _, route := range registered.Component.Routes {
			if !spec.MCPRoute(route) {
				continue
			}
			if err := c.compileRoute(result, toolCompiler, resourceCompiler, registered, route); err != nil {
				return nil, err
			}
		}
		if err := c.compilePathVariants(result, toolCompiler, registered); err != nil {
			return nil, err
		}
	}
	return result, nil
}

func (c *serviceCompiler) compileRoute(result *compiledPlans, toolCompiler *tool.Compiler, resourceCompiler *mcpresource.Compiler, registered *registry.RegisteredComponent, route *spec.Route) error {
	if err := validateExposedRoute(registered.Component, route); err != nil {
		return err
	}
	if route == nil || len(route.MCP) == 0 {
		return nil
	}
	ref := spec.RouteRef{Method: route.Method, Path: route.Path}
	contract, ok := registered.Input.ForRoute(ref)
	if !ok {
		return fmt.Errorf("MCP route %s has no exact input contract", ref.String())
	}
	for _, authored := range route.MCP {
		if authored == nil {
			return fmt.Errorf("MCP route %s has a nil exposure", contract.Route().String())
		}
		exposure, err := resolveExposure(registered.Component, route, authored, c.config.Resources)
		if err != nil {
			return err
		}
		authoredDescription := exposure.Description
		if authoredDescription == "" {
			authoredDescription = registered.Component.Description
		}
		exposure.Description = registered.Documentation.Operation(route.Path, documentation.Annotation{Description: authoredDescription}).Description
		if err := exposure.ValidateCaseFormat(); err != nil {
			return err
		}
		switch exposure.Kind {
		case spec.MCPExposureTool:
			fields, err := result.inputs.MCPFieldsFor(registered.Component.Key, ref)
			if err != nil {
				return err
			}
			plan, compileErr := toolCompiler.Compile(tool.Input{CaseFormat: exposure.CaseFormat, Fields: fields, Example: registered.Documentation.Operation(route.Path, documentation.Annotation{Example: registered.Component.Example}).Example, TransportReady: registered.Output != nil && registered.Output.TransportReady(), Documentation: registered.Documentation, Component: registered.Component.Key, Exposure: exposure, Contract: contract, OutputType: registered.OutputType, Output: registered.Output})
			if compileErr != nil {
				return compileErr
			}
			name := plan.Metadata().Name
			if _, exists := result.tools[name]; exists {
				return fmt.Errorf("duplicate MCP tool name %q", name)
			}
			result.tools[name] = plan
		case spec.MCPExposureResource, spec.MCPExposureResourceTemplate:
			plan, compileErr := resourceCompiler.Compile(mcpresource.Input{
				Component: registered.Component.Key, Route: route, Exposure: exposure, Contract: contract,
			})
			if compileErr != nil {
				return compileErr
			}
			result.resources = append(result.resources, plan)
		default:
			return fmt.Errorf("unknown MCP exposure kind %q", exposure.Kind)
		}
	}
	return nil
}

func (c *serviceCompiler) publish(ctx context.Context, catalog *Catalog, policy *authorization.Policy, components []*registry.RegisteredComponent) (*Service, error) {
	protocolRegistry := mcpserver.NewRegistry()
	outputs := make(map[string]*output.Plan, len(components))
	for _, registered := range components {
		for _, route := range registered.Component.Routes {
			for _, exposure := range route.MCP {
				if exposure == nil || (exposure.Kind != spec.MCPExposureResource && exposure.Kind != spec.MCPExposureResourceTemplate) {
					continue
				}
				plan, err := registered.Output.WithCaseFormat(exposure.EffectiveCaseFormat())
				if err != nil {
					return nil, fmt.Errorf("compile MCP resource output: %w", err)
				}
				target := exec.ComponentTarget{Component: registered.Component.Key, Route: spec.RouteRef{Method: route.Method, Path: route.Path}}
				outputs[target.String()] = plan
			}
		}
	}
	newInvoker := func(selectPlan func(exec.ComponentTarget) *output.Plan, presentSelectors bool) *invocation.Invoker {
		return invocation.New(invocation.Config{Invoker: c.config.Invoker, Client: c.config.Client, Authorize: c.config.AuthorizeTool, SelectorPresentation: func(ctx context.Context, target exec.ComponentTarget) (*exec.SelectorPresentation, error) {
			if !presentSelectors {
				return nil, nil
			}
			plan := selectPlan(target)
			if plan == nil {
				return nil, nil
			}
			var err error
			plan, err = effectiveMCPOutput(ctx, target, plan)
			if err != nil {
				return nil, err
			}
			presentation := exec.NewSelectorPresentation(target, func(rowType reflect.Type, path string) ([]exec.SelectorFieldName, error) {
				fields, err := plan.SelectorFieldNames(rowType, path)
				if err != nil {
					return nil, err
				}
				result := make([]exec.SelectorFieldName, len(fields))
				for i, field := range fields {
					result[i] = exec.SelectorFieldName{GoName: field.GoName, PublicName: field.PublicName, Index: append([]int(nil), field.Index...)}
				}
				return result, nil
			})
			// A converted public root has no direct correspondence to SQL columns.
			if root := plan.SelectorOutputRoot(); root != nil {
				return presentation.WithFieldSelection(spec.FieldSelectionOutputOnly).WithOutputRoot(root), nil
			}
			return presentation.WithFieldSelection(spec.FieldSelectionQuery), nil
		}, Output: func(target exec.ComponentTarget) invocation.OutputEncoder {
			plan := selectPlan(target)
			if plan == nil {
				return nil
			}
			return func(ctx context.Context, value any) ([]byte, error) {
				selected, err := effectiveMCPOutput(ctx, target, plan)
				if err != nil {
					return nil, err
				}
				encoded, err := selected.Encode(ctx, "json", value)
				return encoded.Data, err
			}
		}, DeclaredError: func(target exec.ComponentTarget) invocation.ErrorProjector {
			plan := selectPlan(target)
			if plan == nil {
				return nil
			}
			return func(ctx context.Context, status int, cause error) ([]byte, bool, error) {
				body, applicable, err := plan.ErrorEnvelopeWithCause(exec.ErrorMessage(cause, status), status, cause)
				if err != nil || !applicable {
					return nil, applicable, err
				}
				// The request has finished with its cancellation error. Encode
				// the projected public envelope without canceling its presentation.
				if cancellation := ctx.Err(); cancellation != nil && (errors.Is(cause, cancellation) || errors.Is(cause, context.Cause(ctx))) {
					ctx = context.WithoutCancel(ctx)
				}
				encoded, err := plan.Encode(ctx, "json", body)
				return encoded.Data, true, err
			}
		}, TypedErrorOutput: func(target exec.ComponentTarget) invocation.TypedErrorEncoder {
			plan := selectPlan(target)
			if plan == nil {
				return nil
			}
			return func(ctx context.Context, body any) ([]byte, string, bool, error) {
				encoded, presentation, matched, err := plan.EncodeExplicitError(ctx, target, body, true)
				var media string
				if presentation == spec.ErrorOutputLegacyText {
					media = encoded.ContentType
				}
				return encoded.Data, media, matched, err
			}
		}, ErrorOutput: func(target exec.ComponentTarget) invocation.OutputEncoder {
			plan := selectPlan(target)
			if plan == nil {
				return nil
			}
			declared := plan.Type()
			for declared != nil && declared.Kind() == reflect.Pointer {
				declared = declared.Elem()
			}
			return func(ctx context.Context, body any) ([]byte, error) {
				actual := reflect.TypeOf(body)
				for actual != nil && actual.Kind() == reflect.Pointer {
					actual = actual.Elem()
				}
				if declared == nil || actual != declared {
					return json.Marshal(body)
				}
				selected, err := effectiveMCPOutput(ctx, target, plan)
				if err != nil {
					return nil, err
				}
				encoded, err := selected.Encode(ctx, "json", body)
				return encoded.Data, err
			}
		}})
	}
	componentInvoker := newInvoker(func(target exec.ComponentTarget) *output.Plan { return outputs[target.String()] }, true)
	resourceHandler := mcpresource.NewHandler(catalog.resources, componentInvoker)
	resourceReadHandler := resourceHandler.Handle
	if c.config.AuthorizeResource != nil {
		resourceReadHandler = func(ctx context.Context, request *schema.ReadResourceRequest) (*schema.ReadResourceResult, *jsonrpc.Error) {
			if request == nil || c.config.AuthorizeResource(ctx, request.Params.Uri) != nil {
				return nil, jsonrpc.NewInvalidRequest("MCP resource authorization denied", nil)
			}
			return resourceHandler.Handle(ctx, request)
		}
	}
	for _, name := range catalog.names {
		plan, _ := catalog.Tool(name)
		toolOutputs := map[string]*output.Plan{plan.Target().String(): plan.OutputPlan()}
		for _, variant := range plan.PathVariants() {
			toolOutputs[variant.Plan.Target().String()] = variant.Plan.OutputPlan()
		}
		handler := tool.NewHandler(plan, newInvoker(func(target exec.ComponentTarget) *output.Plan { return toolOutputs[target.String()] }, true))
		metadata := plan.Metadata()
		if c.config.ToolMetadata != nil {
			values, err := c.config.ToolMetadata(ctx, plan.Target())
			if err != nil {
				return nil, fmt.Errorf("MCP tool %q host metadata: %w", name, err)
			}
			if metadata.Meta == nil {
				metadata.Meta = map[string]interface{}{}
			}
			for key, value := range values {
				if key == tool.ComponentBindingMetaKey {
					return nil, fmt.Errorf("MCP component wire metadata is unsupported; declare component identity on the resource or datasource")
				}
				if key == "" {
					return nil, fmt.Errorf("MCP tool %q host metadata has an empty key", name)
				}
				if _, exists := metadata.Meta[key]; exists {
					return nil, fmt.Errorf("MCP tool %q host metadata conflicts at %q", name, key)
				}
				metadata.Meta[key] = value
			}
		}
		protocolRegistry.RegisterTool(&mcpserver.ToolEntry{Metadata: metadata, Handler: handler.Handle})
	}
	for _, metadata := range catalog.resources.Resources() {
		protocolRegistry.RegisterResource(metadata, resourceReadHandler)
	}
	for _, metadata := range catalog.resources.Templates() {
		protocolRegistry.RegisterResourceTemplate(metadata, resourceReadHandler)
	}
	if len(catalog.resources.Names()) > 0 || hasNamespaceResourceResolver(catalog, c.config.Indexed) {
		protocolRegistry.Methods.Put(schema.MethodResourcesRead, true)
	}
	if err := catalog.resources.RegisterSkills(protocolRegistry); err != nil {
		return nil, err
	}
	if err := registerSkillToolBridge(protocolRegistry, c.config.AuthorizeCatalogResource, c.config.AuthorizeResource); err != nil {
		return nil, err
	}
	resolver, _ := c.config.Invoker.(exec.ContractResolver)
	return &Service{client: c.config.Client, contractResolver: resolver, catalog: catalog, registry: protocolRegistry, resources: resourceHandler, policy: policy, authorizeResource: c.config.AuthorizeResource, authorizeCatalogTool: c.config.AuthorizeCatalogTool, authorizeCatalogResource: c.config.AuthorizeCatalogResource}, nil
}

func resourceBaseURI(value string) string {
	if value = strings.TrimSpace(value); value != "" {
		return value
	}
	return DefaultResourceBaseURI
}

func validateExposedRoute(component *spec.Component, route *spec.Route) error {
	if route == nil {
		return fmt.Errorf("MCP component %s has a nil route", component.Key.String())
	}
	if len(route.MCP) > 0 && (strings.TrimSpace(route.APIKeyHeader) != "" || route.APIKeyValue != "") {
		return fmt.Errorf("MCP route %s is guarded by an HTTP API key", (spec.RouteRef{Method: route.Method, Path: route.Path}).String())
	}
	return nil
}

// effectiveMCPOutput retains the selected caller contract and reapplies the
// transport's visibility without changing the shared component output plan.
func effectiveMCPOutput(ctx context.Context, target exec.ComponentTarget, plan *output.Plan) (*output.Plan, error) {
	if effective, ok := exec.SelectedContract(ctx, target); ok && (effective.Output != plan.Type() || effective.OutputRepresentation != nil) {
		selected, err := plan.WithContract(effective.Output, effective.OutputRepresentation)
		if err != nil {
			return nil, err
		}
		return selected.WithMCPVisibility()
	}
	return plan, nil
}
