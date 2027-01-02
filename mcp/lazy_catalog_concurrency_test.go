package mcp

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/viant/datly/exec"
	"github.com/viant/datly/internal/testharness"
	mcpserver "github.com/viant/datly/mcp/server"
	"github.com/viant/datly/runtime/registry"
	"github.com/viant/datly/spec"
	"github.com/viant/jsonrpc"
	"github.com/viant/mcp-protocol/schema"
)

type gatedCatalogLoader struct {
	*lazyIndexedLoader
	coldKey     spec.Key
	coldEntered chan struct{}
	releaseCold chan struct{}
	entered     sync.Once
}

func (l *gatedCatalogLoader) LoadComponents(ctx context.Context, key spec.Key) ([]*registry.RegisteredComponent, error) {
	if key == l.coldKey {
		l.entered.Do(func() { close(l.coldEntered) })
		select {
		case <-l.releaseCold:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return l.lazyIndexedLoader.LoadComponents(ctx, key)
}

type catalogTestInvoker struct{}

func (catalogTestInvoker) InvokeComponent(context.Context, exec.ComponentRequest) (any, error) {
	return map[string]any{"query": "ok"}, nil
}

func TestIndexedCatalogColdListDoesNotBlockPreparedTool(t *testing.T) {
	const warmName, coldName = "catalog.warm", "catalog.cold"
	warm := serviceComponent(t, "Warm", &spec.MCPExposure{Kind: spec.MCPExposureTool, Name: warmName})
	cold := buildServiceComponent(t, serviceComponentFixture{
		name:      "Cold",
		inputType: reflect.TypeFor[struct{}](),
		route: &spec.Route{Method: "POST", Path: "/cold", MCP: []*spec.MCPExposure{
			{Kind: spec.MCPExposureTool, Name: coldName},
		}},
	})
	loader := &gatedCatalogLoader{
		lazyIndexedLoader: newLazyIndexedLoader(warm, cold),
		coldKey:           cold.Component.Key,
		coldEntered:       make(chan struct{}),
		releaseCold:       make(chan struct{}),
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var releasedAt time.Time
	release := sync.OnceFunc(func() {
		releasedAt = time.Now()
		close(loader.releaseCold)
	})
	defer release()

	service, err := New(Config{
		Indexed: []*spec.Component{warm.Component, cold.Component},
		Loader:  loader,
		Invoker: catalogTestInvoker{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := service.PrepareTool(ctx, warmName); err != nil {
		t.Fatal(err)
	}
	if _, ok := service.Registry().ToolRegistry.Get(coldName); ok {
		t.Fatal("cold tool was prepared before discovery")
	}
	factory, err := mcpserver.NewHandler(service)
	if err != nil {
		t.Fatal(err)
	}
	handler, err := factory(ctx, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	handler.(*mcpserver.Handler).ClientInitialize = &schema.InitializeRequestParams{ProtocolVersion: schema.LatestProtocolVersion}

	type callOutcome struct {
		result *schema.CallToolResult
		err    *jsonrpc.Error
	}
	callWarm := func() callOutcome {
		result, err := handler.CallTool(ctx, &jsonrpc.TypedRequest[*schema.CallToolRequest]{
			Request: &schema.CallToolRequest{Method: schema.MethodToolsCall, Params: schema.CallToolRequestParams{
				Name: warmName, Arguments: map[string]interface{}{"query": "ready"},
			}},
		})
		return callOutcome{result, err}
	}
	assertWarmCall := func(call callOutcome) {
		t.Helper()
		if call.err != nil || call.result == nil || (call.result.IsError != nil && *call.result.IsError) {
			t.Fatalf("prepared tool execution failed: result=%+v error=%v", call.result, call.err)
		}
		if output := testharness.StructuredObject(t, call.result.StructuredContent); output["query"] != "ok" {
			t.Fatalf("unexpected prepared tool response: %v", output)
		}
	}
	assertWarmCall(callWarm())

	type listOutcome struct {
		result *schema.ListToolsResult
		err    *jsonrpc.Error
		ended  time.Time
	}
	listed := make(chan listOutcome, 1)
	go func() {
		result, err := handler.ListTools(ctx, &jsonrpc.TypedRequest[*schema.ListToolsRequest]{
			Request: &schema.ListToolsRequest{Method: schema.MethodToolsList},
		})
		listed <- listOutcome{result, err, time.Now()}
	}()
	select {
	case <-loader.coldEntered:
	case outcome := <-listed:
		t.Fatalf("catalog completed before the cold loader gate: %+v", outcome)
	case <-ctx.Done():
		t.Fatal("catalog did not reach the cold loader gate")
	}

	const calls = 4
	called := make(chan callOutcome, calls)
	started := time.Now()
	for range calls {
		go func() { called <- callWarm() }()
	}
	// The loader stays blocked until the warm calls return. The deadline is
	// only a deadlock guard and does not coordinate the two goroutines.
	guard := time.NewTimer(2 * time.Second)
	defer guard.Stop()
	for completed := 0; completed < calls; {
		select {
		case call := <-called:
			assertWarmCall(call)
			completed++
		case <-guard.C:
			t.Error("prepared tools/call waited for unrelated cold tools/list preparation")
			release()
		case <-ctx.Done():
			t.Fatal("prepared calls did not complete")
		}
	}
	t.Logf("%d warm native calls during a stalled list completed in %v", calls, time.Since(started))
	release()
	select {
	case list := <-listed:
		if list.err != nil || list.result == nil || len(list.result.Tools) != 2 {
			t.Fatalf("catalog result after releasing loader: result=%+v error=%v", list.result, list.err)
		}
		t.Logf("cold list completed %v after loader release", list.ended.Sub(releasedAt))
	case <-ctx.Done():
		t.Fatal("catalog did not complete after releasing its cold loader")
	}
	if loader.calls[warm.Component.Key.Name] != 1 || loader.calls[cold.Component.Key.Name] != 1 {
		t.Fatalf("component registrations should load once: %v", loader.calls)
	}
}

func TestIndexedCatalogConcurrentMissesLoadOnceAndRetainBothTools(t *testing.T) {
	const firstName, secondName = "catalog.first", "catalog.second"
	first := serviceComponent(t, "First", &spec.MCPExposure{Kind: spec.MCPExposureTool, Name: firstName})
	second := buildServiceComponent(t, serviceComponentFixture{
		name:      "Second",
		inputType: reflect.TypeFor[struct{}](),
		route: &spec.Route{Method: "POST", Path: "/second", MCP: []*spec.MCPExposure{
			{Kind: spec.MCPExposureTool, Name: secondName},
		}},
	})
	loader := &gatedCatalogLoader{
		lazyIndexedLoader: newLazyIndexedLoader(first, second),
		coldKey:           first.Component.Key,
		coldEntered:       make(chan struct{}),
		releaseCold:       make(chan struct{}),
	}
	service, err := New(Config{Indexed: []*spec.Component{first.Component, second.Component}, Loader: loader, Invoker: catalogTestInvoker{}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	release := sync.OnceFunc(func() { close(loader.releaseCold) })
	defer release()
	results := make(chan error, 4)
	go func() { results <- service.PrepareTool(ctx, firstName) }()
	select {
	case <-loader.coldEntered:
	case <-ctx.Done():
		t.Fatal("the first miss did not start")
	}
	for _, name := range []string{firstName, secondName, secondName} {
		go func() { results <- service.PrepareTool(ctx, name) }()
	}
	if _, ok := service.Registry().ToolRegistry.Get(firstName); ok {
		t.Fatal("a stalled preparation published before compilation")
	}
	release()
	for range cap(results) {
		select {
		case err := <-results:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal("an overlapping miss did not finish")
		}
	}
	for _, name := range []string{firstName, secondName} {
		if _, ok := service.Registry().ToolRegistry.Get(name); !ok {
			t.Fatalf("tool %s did not survive concurrent preparation", name)
		}
	}
	if loader.calls[first.Component.Key.Name] != 1 || loader.calls[second.Component.Key.Name] != 1 {
		t.Fatalf("component registrations should load once: %v", loader.calls)
	}
}

func TestIndexedCatalogCanceledPreparationCanRetry(t *testing.T) {
	const name = "catalog.canceled"
	component := serviceComponent(t, "Canceled", &spec.MCPExposure{Kind: spec.MCPExposureTool, Name: name})
	loader := &gatedCatalogLoader{
		lazyIndexedLoader: newLazyIndexedLoader(component),
		coldKey:           component.Component.Key,
		coldEntered:       make(chan struct{}),
		releaseCold:       make(chan struct{}),
	}
	service, err := New(Config{Indexed: []*spec.Component{component.Component}, Loader: loader, Invoker: catalogTestInvoker{}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	first := make(chan error, 1)
	go func() { first <- service.PrepareTool(canceled, name) }()
	select {
	case <-loader.coldEntered:
	case <-ctx.Done():
		t.Fatal("the loader did not start")
	}
	cancel()
	select {
	case err = <-first:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("preparation error = %v", err)
		}
	case <-ctx.Done():
		t.Fatal("the loader did not stop on cancellation")
	}
	if _, ok := service.Registry().ToolRegistry.Get(name); ok {
		t.Fatal("canceled preparation published the tool")
	}
	close(loader.releaseCold)
	if err = service.PrepareTool(ctx, name); err != nil {
		t.Fatal(err)
	}
	if err = service.PrepareTool(canceled, name); !errors.Is(err, context.Canceled) {
		t.Fatalf("warm preparation error = %v", err)
	}
	if calls := loader.calls[component.Component.Key.Name]; calls != 1 {
		t.Fatalf("component registered %d times", calls)
	}
}
