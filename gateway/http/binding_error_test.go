package http

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/viant/datly/bootstrap"
	druntime "github.com/viant/datly/runtime"
	customhandler "github.com/viant/datly/runtime/handler/custom"
	"github.com/viant/datly/runtime/registry"
	"github.com/viant/datly/spec"
)

func TestHandlerBubblesJSONBodyTypeError(t *testing.T) {
	type row struct {
		PricingModel string   `json:",omitempty"`
		Limit        int      `json:"limit"`
		Categories   []string `json:"iabCategory"`
	}
	type input struct{ Rows []*row }
	checkJSONBodyFailures[input](t, []jsonBodyFailure{
		{`{"data":[{"pricingModel":1}]}`, "failed to unmarshal data[0].pricingModel, expected string"},
		{`{"data":[{},{"iabCategory":"redact-me"}]}`, "failed to unmarshal data[1].iabCategory, expected array"},
		{`{"data":[{"limit":"redact-me"}]}`, "failed to unmarshal data[0].limit, expected integer"},
		{`{"data":[{"limit":999999999999999999999}]}`, "Bad Request"},
		{`{"data":[{"limit":}]}`, "Bad Request"},
	})
}

func TestHandlerBubblesDeclaredDateTypeError(t *testing.T) {
	type row struct {
		StartDate time.Time `json:"startDate" format:"timeInputLayouts=2006-01-02T15:04:05Z07:00"`
		Nested    *row      `json:"nested"`
	}
	type input struct{ Rows []*row }
	checkJSONBodyFailures[input](t, []jsonBodyFailure{
		{`{"data":[{},{"startDate":{"value":"redact-me"}}]}`, "failed to unmarshal data[1].startDate, expected time string"},
		{`{"data":[{"startDate":"redact-me"}]}`, "Bad Request"},
		{`{"data":[{"nested":{"startDate":{"value":"redact-me"}}}]}`, "Bad Request"},
	})
}

type jsonBodyFailure struct{ body, message string }

func checkJSONBodyFailures[Input any](t *testing.T, cases []jsonBodyFailure) {
	t.Helper()
	type output struct{}
	component := &spec.Component{
		Key:        spec.Key{Kind: spec.KindComponent, Scope: "test", Name: "Records"},
		Routes:     []*spec.Route{{Method: http.MethodPatch, Path: "/records"}},
		Parameters: []*spec.Parameter{{Name: "Rows", Source: spec.BindSource{Kind: "body", Name: "data"}}},
	}
	artifact, err := bootstrap.BuildArtifact(bootstrap.ArtifactInput{
		Component: component, InputType: reflect.TypeFor[Input](), OutputType: reflect.TypeFor[output](),
	})
	require.NoError(t, err)
	rt, err := druntime.NewRuntime([]*registry.RegisteredComponent{{
		Component: artifact.Component, Input: artifact.Input, OutputType: reflect.TypeFor[output](),
		Handler: customhandler.NewFunc[Input, output](func(context.Context, *Input) (*output, error) {
			t.Fatal("the handler must not run after a decoding error")
			return nil, nil
		}),
	}})
	require.NoError(t, err)
	var diagnostics bytes.Buffer
	handler := NewHandler(rt, slog.New(slog.NewJSONHandler(&diagnostics, nil)), "test")
	for _, tc := range cases {
		diagnostics.Reset()
		response := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodPatch, "/records", strings.NewReader(tc.body))
		request.Header.Set("Content-Type", "application/json")
		handler.ServeHTTP(response, request)
		require.Equal(t, http.StatusBadRequest, response.Code)
		require.JSONEq(t, `{"status":"error","message":"`+tc.message+`","error":"`+tc.message+`"}`, response.Body.String())
		require.NotContains(t, response.Body.String(), "redact-me")
		require.Contains(t, diagnostics.String(), `"error":"`+tc.message+`"`)
		require.NotContains(t, diagnostics.String(), "redact-me")
	}
}

func TestHandlerUsesAuthoredBindingErrorStatusAndMessage(t *testing.T) {
	type input struct {
		Authorization string
	}
	type output struct{}
	required := true
	component := &spec.Component{
		Key:    spec.Key{Kind: spec.KindComponent, Scope: "example.com/demo", Name: "Secure"},
		Name:   "Secure",
		Routes: []*spec.Route{{Method: http.MethodGet, Path: "/secure"}},
		Parameters: []*spec.Parameter{{
			Name:            "Authorization",
			Source:          spec.BindSource{Kind: "header", Name: "Authorization"},
			Required:        &required,
			ErrorStatusCode: http.StatusUnauthorized,
			ErrorMessage:    "authorization failed: ${error}",
		}},
	}
	artifact, err := bootstrap.BuildArtifact(bootstrap.ArtifactInput{
		Component:  component,
		InputType:  reflect.TypeOf(input{}),
		OutputType: reflect.TypeOf(output{}),
	})
	if err != nil {
		t.Fatalf("BuildArtifact() error = %v", err)
	}
	runtime, err := druntime.NewRuntime([]*registry.RegisteredComponent{{
		Component:  component,
		Input:      artifact.Input,
		OutputType: reflect.TypeOf(output{}),
		Handler: customhandler.NewFunc[input, output](func(context.Context, *input) (*output, error) {
			t.Fatal("handler must not execute after required binding fails")
			return &output{}, nil
		}),
	}})
	if err != nil {
		t.Fatalf("NewRuntime() error = %v", err)
	}
	response := httptest.NewRecorder()
	NewHandler(runtime, nil, "test").ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/secure", nil))
	if response.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
	}
	if !strings.Contains(response.Body.String(), "authorization failed: missing required header value") {
		t.Fatalf("body = %s", response.Body.String())
	}
}

func TestHandlerAPIKeyLookupUsesSameExactRoutePrecedenceAsDispatch(t *testing.T) {
	template := &spec.Component{
		Key: spec.Key{Kind: spec.KindComponent, Scope: "example.com/demo", Name: "Template"},
		Routes: []*spec.Route{{
			Method: http.MethodGet, Path: "/items/{id}", APIKeyHeader: "X-API-Key", APIKeyValue: "secret",
		}},
	}
	exact := &spec.Component{
		Key:    spec.Key{Kind: spec.KindComponent, Scope: "example.com/demo", Name: "Exact"},
		Routes: []*spec.Route{{Method: http.MethodGet, Path: "/items/me"}},
	}
	templateArtifact, err := bootstrap.BuildArtifact(bootstrap.ArtifactInput{Component: template, InputType: reflect.TypeOf(struct{}{}), OutputType: reflect.TypeOf(struct{}{})})
	if err != nil {
		t.Fatal(err)
	}
	exactArtifact, err := bootstrap.BuildArtifact(bootstrap.ArtifactInput{Component: exact, InputType: reflect.TypeOf(struct{}{}), OutputType: reflect.TypeOf(struct{}{})})
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := druntime.NewRuntime([]*registry.RegisteredComponent{
		{Component: templateArtifact.Component, Input: templateArtifact.Input, OutputType: reflect.TypeOf(struct{}{})},
		{Component: exactArtifact.Component, Input: exactArtifact.Input, OutputType: reflect.TypeOf(struct{}{})},
	})
	if err != nil {
		t.Fatalf("NewRuntime() error = %v", err)
	}
	handler := NewHandler(runtime, nil, "test")
	if !handler.canHandle(httptest.NewRequest(http.MethodGet, "/items/me", nil)) {
		t.Fatal("exact route without API key must not inherit template authorization")
	}
	if handler.canHandle(httptest.NewRequest(http.MethodGet, "/items/42", nil)) {
		t.Fatal("template route must enforce its API key")
	}
}
