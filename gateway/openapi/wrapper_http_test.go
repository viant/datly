package openapi_test

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	gatewayhttp "github.com/viant/datly/gateway/http"
	"github.com/viant/datly/gateway/openapi"
	"github.com/viant/datly/gateway/openapi/openapi3"
	druntime "github.com/viant/datly/runtime"
	"github.com/viant/datly/runtime/handler"
	"github.com/viant/datly/runtime/registry"
	"github.com/viant/datly/spec"
	legacy "github.com/viant/xdatly/handler/response"
	"github.com/viant/xdatly/handler/validator"
)

type wrapperErrorEnvelope struct{ legacy.Status }

func TestWrapperWholeBodyHTTPValidationMessages(t *testing.T) {
	for _, declared := range []bool{false, true} {
		t.Run(map[bool]string{false: "fallback", true: "declared"}[declared], func(t *testing.T) {
			component := &spec.Component{Key: spec.Key{Kind: spec.KindComponent, Name: "Records"}, Routes: []*spec.Route{{Method: "POST", Path: "/records"}}}
			if declared {
				component.Parameters = []*spec.Parameter{{Name: "Status", Source: spec.BindSource{Kind: "output", Name: "status"}}}
			}
			entry := (fixture{component: component, input: reflect.TypeFor[wrapperHTTPInput](), output: reflect.TypeFor[wrapperErrorEnvelope](), execute: func(context.Context, handler.Invocation) (any, error) {
				t.Error("invalid input reached business handler")
				return nil, nil
			}}).registration(t)
			runtime, err := druntime.NewRuntime([]*registry.RegisteredComponent{entry})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, runtime.Shutdown(context.Background())) })
			for _, tc := range []struct{ raw, message string }{
				{`{}`, "ids is required"}, {`{"ids":null}`, "ids is required"},
				{`{"other":[1]}`, `json: unknown field "other"`},
				{`{"ids":"private-value"}`, "Bad Request"},
			} {
				t.Run(tc.raw, func(t *testing.T) {
					req := httptest.NewRequest("POST", "/records", strings.NewReader(tc.raw))
					req.Header.Set("Content-Type", "application/json")
					rec := httptest.NewRecorder()
					gatewayhttp.NewHandler(runtime, nil, "wrapper-errors").ServeHTTP(rec, req)
					require.Equal(t, 400, rec.Code, rec.Body.String())
					var wire map[string]any
					require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &wire))
					require.Equal(t, tc.message, wire["message"], rec.Body.String())
					require.NotContains(t, rec.Body.String(), "private-value")
					if declared {
						details, ok := wire["errors"].([]any)
						require.True(t, ok, rec.Body.String())
						require.Len(t, details, 1)
						detail, ok := details[0].(map[string]any)
						require.True(t, ok)
						require.Equal(t, "Body", detail["parameter"])
						require.Equal(t, float64(400), detail["statusCode"])
						require.Equal(t, tc.message, detail["message"])
					}
				})
			}
		})
	}
}

type wrapperHTTPInput struct {
	Body []int `parameter:"Body,kind=body" jsonx:"wrapper=ids"`
}

type requiredWrapperHTTPInput struct {
	Body []int `parameter:"Body,kind=body,required=true" jsonx:"wrapper=ids"`
}

func TestWrapperWholeBodyHTTP(t *testing.T) {
	for _, required := range []bool{false, true} {
		t.Run(map[bool]string{false: "optional", true: "required"}[required], func(t *testing.T) {
			typ := reflect.TypeFor[wrapperHTTPInput]()
			if required {
				typ = reflect.TypeFor[requiredWrapperHTTPInput]()
			}
			var actual []int
			calls := 0
			entry := (fixture{input: typ, execute: func(_ context.Context, inv handler.Invocation) (any, error) {
				calls++
				actual = reflect.ValueOf(inv.Input).Elem().FieldByName("Body").Interface().([]int)
				return &envelope{}, nil
			}}).registration(t)
			runtime, err := druntime.NewRuntime([]*registry.RegisteredComponent{entry})
			require.NoError(t, err)
			for _, tc := range []struct {
				raw   string
				want  []int
				valid bool
			}{
				{"", nil, !required}, {`null`, nil, !required}, {`[]`, []int{}, !required},
				{`[1,2]`, []int{1, 2}, true}, {`{"ids":[1,2]}`, []int{1, 2}, true},
				{`{"ids":[]}`, []int{}, !required}, {`{"IDS":[3]}`, []int{3}, true},
				{`{"ids":[7],"ids":[null]}`, []int{7}, true},
				{`{}`, nil, false}, {`{"ids":null}`, nil, false},
				{`{"ids":[1],"other":2}`, nil, false}, {`{"other":[1]}`, nil, false},
				{`{"ids":[1.5]}`, nil, false}, {`{"ids":"bad","ids":[1]}`, nil, false},
				{`{"ids":[1]} {}`, nil, false}, {`1`, nil, false},
			} {
				t.Run(tc.raw, func(t *testing.T) {
					before := calls
					req := httptest.NewRequest("POST", "/records", strings.NewReader(tc.raw))
					req.Header.Set("Content-Type", "application/json")
					rec := httptest.NewRecorder()
					gatewayhttp.NewHandler(runtime, nil, "test").ServeHTTP(rec, req)
					if !tc.valid {
						require.Equal(t, 400, rec.Code, rec.Body.String())
						require.Equal(t, before, calls)
						return
					}
					require.Equal(t, 200, rec.Code, rec.Body.String())
					require.Equal(t, before+1, calls)
					require.Equal(t, tc.want, actual)
				})
			}
		})
	}
}

func TestWrapperWholeBodyHTTPSchema(t *testing.T) {
	for _, required := range []bool{false, true} {
		typ := reflect.TypeFor[wrapperHTTPInput]()
		if required {
			typ = reflect.TypeFor[requiredWrapperHTTPInput]()
		}
		entry := (fixture{input: typ}).registration(t)
		document, err := (openapi.Generator{}).Generate(context.Background(), documentRequest(entry))
		require.NoError(t, err)
		request := document.Paths["/records"].Post.RequestBody
		require.Equal(t, required, request.Required)
		schema := request.Content["application/json"].Schema
		var object, array *openapi3.Schema
		for _, branch := range schema.AnyOf {
			if branch.Type == "object" {
				object = branch
			}
			if branch.Type == "array" {
				array = branch
			}
		}
		require.NotNil(t, object, "wrapper object must be advertised")
		require.NotNil(t, array)
		require.Equal(t, []string{"ids"}, object.Required)
		require.NotNil(t, object.AdditionalPropertiesAllowed)
		require.False(t, *object.AdditionalPropertiesAllowed)
		member := object.Properties["ids"]
		require.NotNil(t, member)
		require.Equal(t, "array", member.Type)
		require.False(t, member.Nullable)
		require.Equal(t, array.Items, member.Items)
		require.Equal(t, array.MinItems, member.MinItems)
		if required {
			require.EqualValues(t, 1, member.MinItems)
		}
		encoded, err := json.Marshal(object)
		require.NoError(t, err)
		require.Contains(t, string(encoded), `"additionalProperties":false`)
	}
}

type openWrapperHTTPInput struct {
	Body []int `parameter:"Body,kind=body" jsonx:"wrapper=ids,wrapperUnknown=ignore"`
}
type openWrapperHTTPOutput struct {
	legacy.Status `json:",inline"`
	Violations    []*validator.Violation `json:"violations,omitempty"`
}

func TestOpenWrapperHTTPRequiredMemberUsesDeclaredViolation(t *testing.T) {
	component := &spec.Component{Key: spec.Key{Kind: spec.KindComponent, Name: "OpenRecords"}, Settings: &spec.Settings{CaseFormat: "lc"}, Routes: []*spec.Route{{Method: "POST", Path: "/records"}}}
	component.Parameters = []*spec.Parameter{{Name: "Status", Source: spec.BindSource{Kind: "output", Name: "status"}}, {Name: "Violations", Source: spec.BindSource{Kind: "output", Name: "violations"}}}
	calls := 0
	entry := (fixture{component: component, input: reflect.TypeFor[openWrapperHTTPInput](), output: reflect.TypeFor[openWrapperHTTPOutput](), execute: func(context.Context, handler.Invocation) (any, error) {
		calls++
		return &openWrapperHTTPOutput{Status: legacy.Status{Status: "ok"}}, nil
	}}).registration(t)
	runtime, err := druntime.NewRuntime([]*registry.RegisteredComponent{entry})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, runtime.Shutdown(context.Background())) })
	h := gatewayhttp.NewHandler(runtime, nil, "open-wrapper-errors")
	for _, body := range []string{`[]`, `[1]`, `{"ids":[],"creativeIds":[7]}`} {
		req := httptest.NewRequest("POST", "/records", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		require.Equal(t, 200, rec.Code, rec.Body.String())
	}
	require.Equal(t, 3, calls)
	for _, body := range []string{`{"ids":"private-value"}`, `[1.5]`, `{"ids":[]} {}`} {
		req := httptest.NewRequest("POST", "/records", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		require.Equal(t, 400, rec.Code, rec.Body.String())
		require.NotContains(t, rec.Body.String(), "violations", rec.Body.String())
		require.NotContains(t, rec.Body.String(), "private-value", rec.Body.String())
	}
	require.Equal(t, 3, calls)
	for _, body := range []string{`{}`, `{"ids":null}`, `{"creativeIds":[7]}`} {
		t.Run(body, func(t *testing.T) {
			req := httptest.NewRequest("POST", "/records", strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			require.Equal(t, 400, rec.Code, rec.Body.String())
			require.Equal(t, 3, calls)
			var wire map[string]any
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &wire))
			require.Equal(t, "error", wire["status"], rec.Body.String())
			details, ok := wire["violations"].([]any)
			require.True(t, ok, rec.Body.String())
			require.Len(t, details, 1)
			require.Subset(t, details[0], map[string]any{"field": "ids", "check": "required", "message": "ids is required"})
		})
	}
}

func TestOpenWrapperWholeBodyHTTPSchema(t *testing.T) {
	entry := (fixture{input: reflect.TypeFor[openWrapperHTTPInput]()}).registration(t)
	document, err := (openapi.Generator{}).Generate(context.Background(), documentRequest(entry))
	require.NoError(t, err)
	schema := document.Paths["/records"].Post.RequestBody.Content["application/json"].Schema
	for _, branch := range schema.AnyOf {
		if branch.Type == "object" {
			require.Equal(t, []string{"ids"}, branch.Required)
			require.NotNil(t, branch.AdditionalPropertiesAllowed)
			require.True(t, *branch.AdditionalPropertiesAllowed)
			require.False(t, branch.Properties["ids"].Nullable)
			return
		}
	}
	t.Fatal("wrapper object must be advertised")
}
