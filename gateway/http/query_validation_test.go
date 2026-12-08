package http

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/viant/datly/bootstrap"
	druntime "github.com/viant/datly/runtime"
	customhandler "github.com/viant/datly/runtime/handler/custom"
	"github.com/viant/datly/runtime/registry"
	"github.com/viant/datly/spec"
	"github.com/viant/xdatly/handler/response"
)

const queryValidationMessage = "Checked must be a supported integer."

type queryValidationInput struct {
	Checked int                      `parameter:"Checked,kind=query,in=checked,dataType=int,required=false"`
	Native  int                      `parameter:"Native,kind=query,in=native,dataType=int,required=false"`
	Has     *queryValidationPresence `setMarker:"true"`
}

type queryValidationPresence struct {
	Checked bool
	Native  bool
}

func (*queryValidationInput) DatlyIntegerQueryValidator(field string) (func(context.Context, string) error, string) {
	if field != "Checked" {
		return nil, ""
	}
	return func(_ context.Context, raw string) error {
		if raw == "13" {
			return errors.New("private validation detail")
		}
		_, err := strconv.Atoi(raw)
		return err
	}, queryValidationMessage
}

func TestIntegerQueryValidationPreservesNativeBinding(t *testing.T) {
	type output struct {
		response.Status `parameter:",kind=output,in=status"`
		Checked         int  `json:"checked"`
		Present         bool `json:"present"`
	}
	const path = "/integer-query"
	component := &spec.Component{
		Key:    spec.Key{Kind: spec.KindComponent, Scope: "example.com/demo", Name: "IntegerQuery"},
		Name:   "IntegerQuery",
		Routes: []*spec.Route{{Method: http.MethodGet, Path: path}},
	}
	artifact, err := bootstrap.BuildArtifact(bootstrap.ArtifactInput{
		Component: component, InputType: reflect.TypeFor[queryValidationInput](), OutputType: reflect.TypeFor[output](),
	})
	require.NoError(t, err)
	route, ok := artifact.Input.ForRoute(spec.RouteRef{Method: http.MethodGet, Path: path})
	require.True(t, ok)
	require.Equal(t, reflect.TypeFor[int](), route.Fields()[0].SourceType())
	rt, err := druntime.NewRuntime([]*registry.RegisteredComponent{{
		Component: artifact.Component, Input: artifact.Input, OutputType: reflect.TypeFor[output](),
		Handler: customhandler.NewFunc[queryValidationInput, output](func(_ context.Context, input *queryValidationInput) (*output, error) {
			return &output{Checked: input.Checked, Present: input.Has != nil && input.Has.Checked}, nil
		}),
	}})
	require.NoError(t, err)
	t.Cleanup(func() { rt.Shutdown(context.Background()) })
	handler := NewHandler(rt, nil, "integer-query-validation")
	overflow := strconv.FormatUint(uint64(math.MaxInt)+1, 10)

	for _, tc := range []struct {
		name    string
		query   string
		status  int
		value   int
		present bool
		message string
	}{
		{name: "omitted", status: 200},
		{name: "explicit empty retains native zero", query: "?checked=", status: 200, present: true},
		{name: "signed", query: "?checked=-42", status: 200, value: -42, present: true},
		{name: "uses first occurrence", query: "?checked=42&checked=13", status: 200, value: 42, present: true},
		{name: "overflow", query: "?checked=" + overflow, status: 400, message: queryValidationMessage},
		{name: "malformed", query: "?checked=abc", status: 400, message: queryValidationMessage},
		{name: "validator rejects a parseable value", query: "?checked=13", status: 400, message: queryValidationMessage},
		{name: "other fields use native binding", query: "?native=13", status: 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path+tc.query, nil))
			require.Equal(t, tc.status, recorder.Code, recorder.Body.String())
			var body struct {
				output
				Errors []struct {
					Parameter string `json:"parameter"`
					Message   string `json:"message"`
				} `json:"errors"`
			}
			require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &body))
			if tc.status == http.StatusBadRequest {
				require.Equal(t, tc.message, body.Message)
				require.Len(t, body.Errors, 1)
				require.Equal(t, "Checked", body.Errors[0].Parameter)
				require.Equal(t, tc.message, body.Errors[0].Message)
				require.NotContains(t, recorder.Body.String(), "private validation detail")
				return
			}
			require.Equal(t, tc.value, body.Checked)
			require.Equal(t, tc.present, body.Present)
		})
	}
}
