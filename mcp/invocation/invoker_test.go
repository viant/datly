package invocation

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"github.com/viant/datly/internal/testharness"
	"io"
	"log"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/viant/authz"
	"github.com/viant/datly/exec"
	mcpinput "github.com/viant/datly/mcp/input"
	"github.com/viant/datly/spec"
	"github.com/viant/jsonrpc"
	"github.com/viant/mcp-protocol/authorization"
	"github.com/viant/mcp-protocol/schema"
	"github.com/viant/mcp/client/catalog"
	xexec "github.com/viant/xdatly/exec"
	xmcp "github.com/viant/xdatly/handler/mcp"
	"github.com/viant/xdatly/response"
)

type captureInvoker struct {
	request exec.ComponentRequest
	result  interface{}
	err     error
	check   func(context.Context)
}

func (i *captureInvoker) InvokeComponent(ctx context.Context, request exec.ComponentRequest) (interface{}, error) {
	i.request = request
	if i.check != nil {
		i.check(ctx)
	}
	return i.result, i.err
}

type statusError struct {
	status int
}

func (e statusError) Error() string   { return "validation failed" }
func (e statusError) StatusCode() int { return e.status }

func TestInvokerUsesExactProviderModeAndMCPContext(t *testing.T) {
	target := exec.ComponentTarget{
		Component: spec.Key{Kind: spec.KindComponent, Scope: "example.com/app", Name: "Search"},
		Route:     spec.RouteRef{Method: "POST", Path: "/search"},
	}
	captured := &captureInvoker{result: map[string]interface{}{"id": 7}}
	captured.check = func(ctx context.Context) {
		if value, ok := xmcp.LookupContext(ctx); !ok || value == nil {
			t.Fatal("MCP context was not attached")
		}
		if value := xexec.GetContext(ctx); value == nil || value.Method != schema.MethodToolsCall || value.URI != target.String() {
			t.Fatalf("execution context = %+v", value)
		}
	}
	result, protocolErr := invokeTool(context.Background(), New(Config{Invoker: captured}), Request{Target: target})
	if protocolErr != nil {
		t.Fatal(protocolErr)
	}
	if captured.request.Target != target || captured.request.Input != nil || testharness.StructuredObject(t, result.StructuredContent)["id"] != float64(7) {
		t.Fatalf("request=%+v result=%+v", captured.request, result)
	}
	text := result.Content[0].(schema.TextContent)
	if text.Text != `{"id":7}` || result.IsError != nil {
		t.Fatalf("result = %+v", result)
	}
}

func TestInvokerPreservesProtocolMCPContext(t *testing.T) {
	target := exec.ComponentTarget{
		Component: spec.Key{Kind: spec.KindComponent, Name: "Search"},
		Route:     spec.RouteRef{Method: "POST", Path: "/search"},
	}
	protocolContext := &requestContext{}
	captured := &captureInvoker{result: map[string]interface{}{"ok": true}}
	captured.check = func(ctx context.Context) {
		actual, ok := xmcp.LookupContext(ctx)
		if !ok || actual != protocolContext {
			t.Fatalf("MCP context = %#v, want protocol context", actual)
		}
	}
	ctx := xmcp.WithContext(context.Background(), protocolContext)
	if _, protocolErr := invokeTool(ctx, New(Config{Invoker: captured}), Request{Target: target}); protocolErr != nil {
		t.Fatal(protocolErr)
	}
}

func TestInvokerReturnsComponentFailuresAsToolResults(t *testing.T) {
	target := exec.ComponentTarget{Component: spec.Key{Kind: spec.KindComponent, Name: "Test"}, Route: spec.RouteRef{Method: "POST", Path: "/test"}}
	result, protocolErr := invokeTool(context.Background(), New(Config{Invoker: &captureInvoker{err: statusError{status: 422}}}), Request{Target: target})
	if protocolErr != nil || result.IsError == nil || !*result.IsError || testharness.StructuredObject(t, result.StructuredContent)["status"] != 422 {
		t.Fatalf("result=%+v protocolErr=%v", result, protocolErr)
	}
	if testharness.StructuredObject(t, result.StructuredContent)["message"] != "validation failed" {
		t.Fatalf("error payload = %+v", result.StructuredContent)
	}
}

func TestInvokerKeepsArraySuccessUnstructured(t *testing.T) {
	target := exec.ComponentTarget{Component: spec.Key{Kind: spec.KindComponent, Name: "Test"}, Route: spec.RouteRef{Method: "GET", Path: "/test"}}
	result, protocolErr := invokeTool(context.Background(), New(Config{Invoker: &captureInvoker{result: []int{1, 2}}}), Request{Target: target})
	if protocolErr != nil || result.StructuredContent != nil || result.Content[0].(schema.TextContent).Text != `[1,2]` {
		t.Fatalf("result=%+v protocolErr=%v", result, protocolErr)
	}
}

func TestInvokerReadsAndDecompressesTransportResponseOnce(t *testing.T) {
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	_, _ = writer.Write([]byte(`{"ok":true}`))
	_ = writer.Close()
	transport := &singleBodyResponse{payload: compressed.Bytes(), status: http.StatusCreated, compression: "gzip"}
	target := exec.ComponentTarget{Component: spec.Key{Kind: spec.KindComponent, Name: "Test"}, Route: spec.RouteRef{Method: "GET", Path: "/test"}}
	result, protocolErr := invokeTool(context.Background(), New(Config{Invoker: &captureInvoker{result: transport}}), Request{Target: target})
	if protocolErr != nil || transport.reads != 1 || result.StructuredContent != nil {
		t.Fatalf("result=%+v reads=%d protocolErr=%v", result, transport.reads, protocolErr)
	}
	payload, err := base64.StdEncoding.DecodeString(result.Content[0].(schema.EmbeddedResource).Resource.Blob)
	if err != nil || string(payload) != `{"ok":true}` {
		t.Fatalf("raw transport payload=%q err=%v", payload, err)
	}
}

func TestInvokerUnavailableIsProtocolError(t *testing.T) {
	result, protocolErr := invokeTool(context.Background(), New(Config{}), Request{})
	if result != nil || protocolErr == nil {
		t.Fatalf("result=%+v protocolErr=%v", result, protocolErr)
	}
}

func TestInvokerDoesNotExposeInternalFailureDetails(t *testing.T) {
	target := exec.ComponentTarget{Component: spec.Key{Kind: spec.KindComponent, Name: "Test"}, Route: spec.RouteRef{Method: "POST", Path: "/test"}}
	result, protocolErr := invokeTool(context.Background(), New(Config{Invoker: &captureInvoker{err: errors.New("SQL password=secret")}}), Request{Target: target})
	if protocolErr != nil || testharness.StructuredObject(t, result.StructuredContent)["message"] != http.StatusText(http.StatusInternalServerError) {
		t.Fatalf("result=%+v protocolErr=%v", result, protocolErr)
	}
}

func TestInvokerAddsProtocolTokenAsImmutableAuthorizationProvider(t *testing.T) {
	target := exec.ComponentTarget{Component: spec.Key{Kind: spec.KindComponent, Name: "Test"}, Route: spec.RouteRef{Method: "POST", Path: "/test"}}
	plan, err := mcpinput.NewCompiler().Compile(nil)
	if err != nil {
		t.Fatal(err)
	}
	scope, err := plan.Scope(mcpinput.Arguments(nil))
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name  string
		token string
		want  string
	}{
		{name: "raw bearer", token: "secret", want: "Bearer secret"},
		{name: "existing scheme", token: "Basic secret", want: "Basic secret"},
	} {
		t.Run(test.name, func(t *testing.T) {
			protocolToken := &authorization.Token{Token: test.token}
			captured := &captureInvoker{result: map[string]interface{}{"ok": true}}
			ctx := context.WithValue(context.Background(), authorization.TokenKey, protocolToken)
			_, protocolErr := invokeTool(ctx, New(Config{Invoker: captured}), Request{Target: target, Scope: scope})
			if protocolErr != nil {
				t.Fatal(protocolErr)
			}
			if protocolToken.Token != test.token {
				t.Fatalf("protocol token was mutated: %q", protocolToken.Token)
			}
			if len(captured.request.Providers) != 1 {
				t.Fatalf("providers = %+v", captured.request.Providers)
			}
			value, ok, locateErr := captured.request.Providers[0].Locate(nil).Value(context.Background(), reflect.TypeOf(""), "authorization")
			if locateErr != nil || !ok || value != test.want {
				t.Fatalf("authorization=%#v ok=%v err=%v", value, ok, locateErr)
			}
		})
	}
}

func TestInvokerAuthorizesExactComponentTargetBeforeInvocation(t *testing.T) {
	target := exec.ComponentTarget{Component: spec.Key{Kind: spec.KindComponent, Name: "Protected"}, Route: spec.RouteRef{Method: "GET", Path: "/protected"}}
	called := false
	invoker := New(Config{Invoker: &captureInvoker{}, Authorize: func(_ context.Context, actual exec.ComponentTarget) error {
		called = true
		if actual != target {
			t.Fatalf("target=%+v want=%+v", actual, target)
		}
		return errors.New("denied")
	}})
	if _, rpcErr := invoker.Execute(context.Background(), Request{Target: target, Method: "tools/call", URI: "protected"}); rpcErr == nil {
		t.Fatal("denied MCP target unexpectedly executed")
	}
	if !called {
		t.Fatal("MCP target authorizer was not called")
	}
}

// Callback failures must retain their local identity without publishing details.
func TestInvokerAuthorizationErrorsRemainDistinct(t *testing.T) {
	target := exec.ComponentTarget{Component: spec.Key{Kind: spec.KindComponent, Name: "Protected"}, Route: spec.RouteRef{Method: "GET", Path: "/protected"}}
	for _, tc := range []struct {
		name    string
		failure error
		code    int
	}{
		{"denied", authz.ErrDenied, jsonrpc.InvalidRequest},
		{"identity denied", authz.ErrIdentityDenied, jsonrpc.InvalidRequest},
		{"joined denials", errors.Join(authz.ErrDenied, fmt.Errorf("verified identity: %w", authz.ErrIdentityDenied)), jsonrpc.InvalidRequest},
		{"resource revision denied", catalog.ErrResourceDenied, -32003},
		{"joined resource and caller denials", errors.Join(catalog.ErrResourceDenied, authz.ErrDenied), -32003},
		{"resource denial with cancellation", errors.Join(catalog.ErrResourceDenied, context.Canceled), jsonrpc.InternalError},
		{"resource denial with unavailable dependency", errors.Join(catalog.ErrResourceDenied, authz.ErrUnavailable), jsonrpc.InternalError},
		{"resource denial with unknown error", errors.Join(catalog.ErrResourceDenied, errors.New("PRIVATE unexpected dependency")), jsonrpc.InternalError},
		{"canceled", context.Canceled, jsonrpc.InternalError},
		{"deadline", context.DeadlineExceeded, jsonrpc.InternalError},
		{"unavailable", authz.ErrUnavailable, jsonrpc.InternalError},
		{"unknown", errors.New("PRIVATE dependency diagnostic"), jsonrpc.InternalError},
		{"canceled denial", errors.Join(authz.ErrDenied, context.Canceled), jsonrpc.InternalError},
		{"unavailable denial", errors.Join(authz.ErrDenied, authz.ErrUnavailable), jsonrpc.InternalError},
		{"unexpected dependency with denial", errors.Join(authz.ErrDenied, errors.New("PRIVATE unexpected dependency")), jsonrpc.InternalError},
		{"nested mixed causes", errors.Join(fmt.Errorf("owner: %w", errors.Join(authz.ErrDenied, errors.New("PRIVATE nested dependency"))), authz.ErrIdentityDenied), jsonrpc.InternalError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			captured := &captureInvoker{}
			invoker := New(Config{Invoker: captured, Authorize: func(context.Context, exec.ComponentTarget) error {
				return fmt.Errorf("authorization owner: %w", tc.failure)
			}})
			result, rpcErr := invoker.Execute(context.Background(), Request{Target: target, Method: "tools/call", URI: "protected"})
			if result != nil || rpcErr == nil || rpcErr.Code != tc.code || !errors.Is(rpcErr, tc.failure) {
				t.Fatalf("result=%+v error=%v", result, rpcErr)
			}
			if len(rpcErr.Data) != 0 || strings.Contains(rpcErr.Message, "PRIVATE") {
				t.Fatalf("unsafe error: %+v", rpcErr)
			}
			if captured.request.Target != (exec.ComponentTarget{}) {
				t.Fatal("unauthorized component executed")
			}
		})
	}
}

func TestInvocationCallbackDiagnosticsUseSafeLogging(t *testing.T) {
	var output bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&output)
	t.Cleanup(func() { log.SetOutput(previous) })
	target := exec.ComponentTarget{Component: spec.Key{Kind: spec.KindComponent, Name: "Protected"}, Route: spec.RouteRef{Method: "GET", Path: "/protected"}}
	failure := fmt.Errorf("scope lookup failed Authorization: Bearer bearer-secret password='password-secret'\r\nforged-record body={\"private\":\"body-secret\"} args=[arg-secret]")
	invoker := New(Config{Invoker: &captureInvoker{}, Authorize: func(context.Context, exec.ComponentTarget) error { return failure }})
	_, rpcErr := invoker.Execute(context.Background(), Request{Target: target, Method: "tools/call", URI: "protected"})
	if !errors.Is(rpcErr, failure) {
		t.Fatalf("lost original cause: %v", rpcErr)
	}
	got := output.String()
	for _, secret := range []string{"bearer-secret", "password-secret", "body-secret", "arg-secret"} {
		if strings.Contains(got, secret) {
			t.Fatalf("callback diagnostics exposed %s: %s", secret, got)
		}
	}
	if !strings.Contains(got, "scope lookup failed") || !strings.Contains(got, `operation="tools/call"`) || !strings.Contains(got, "elapsed=") || strings.Count(got, "\n") != 1 || strings.Contains(got, "\r") {
		t.Fatalf("unsafe callback diagnostics: %q", got)
	}
}

func invokeTool(ctx context.Context, invoker *Invoker, request Request) (*schema.CallToolResult, *jsonrpc.Error) {
	request.Method = schema.MethodToolsCall
	request.URI = request.Target.String()
	execution, protocolErr := invoker.Execute(ctx, request)
	if protocolErr != nil {
		return nil, protocolErr
	}
	return execution.ToolResult(), nil
}

type singleBodyResponse struct {
	payload     []byte
	status      int
	compression string
	reads       int
}

func (r *singleBodyResponse) Body() io.Reader {
	r.reads++
	return bytes.NewReader(r.payload)
}
func (r *singleBodyResponse) Headers() http.Header    { return nil }
func (r *singleBodyResponse) Size() int               { return len(r.payload) }
func (r *singleBodyResponse) StatusCode() int         { return r.status }
func (r *singleBodyResponse) SetStatusCode(value int) { r.status = value }
func (r *singleBodyResponse) CompressionType() string { return r.compression }

var _ response.Response = (*singleBodyResponse)(nil)
var _ response.Compressed = (*singleBodyResponse)(nil)
var _ xmcp.Context = (*requestContext)(nil)
