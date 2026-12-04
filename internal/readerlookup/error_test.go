package readerlookup

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/viant/datly/spec"

	"github.com/stretchr/testify/require"
	"github.com/viant/xdatly/response"
)

type hostileLookupJoin struct{}

func (hostileLookupJoin) Error() string   { return "Forbidden" }
func (hostileLookupJoin) Unwrap() []error { panic("must not invoke authored unwrap") }

func TestClassificationFallbackAuthority(t *testing.T) {
	for _, exists := range []bool{false, true} {
		err := EmptyResult(exists)
		code := http.StatusNotFound
		if exists {
			code = http.StatusForbidden
		}
		require.Equal(t, code, response.ErrorStatusCode(err, 500))
		_, explicit := response.ErrorBody(err)
		require.False(t, explicit)
		body, ok := Fallback(err, code)
		require.True(t, ok)
		require.Equal(t, response.Status{Status: "error", Message: http.StatusText(code)}, body)
		for _, duplicate := range []error{errors.Join(err, err), errors.Join(err, errors.Join(err, err))} {
			actual, ok := Fallback(duplicate, code)
			require.True(t, ok)
			require.Equal(t, body, actual)
		}
		deep := err
		for i := 0; i < 70; i++ {
			deep = errors.Join(deep, err)
		}
		for _, other := range []error{nil, errors.New(err.Error()), fmt.Errorf("wrapped: %w", err), errors.Join(err, errors.New("private failure")), errors.Join(err, EmptyResult(exists)), errors.Join(err, EmptyResult(!exists)), errors.Join(err, context.Canceled), hostileLookupJoin{}, deep, &response.Error{Code: code, Payload: map[string]any{"owned": true}, Cause: err}} {
			_, ok := Fallback(other, code)
			require.False(t, ok)
		}
		_, ok = Fallback(err, 500)
		require.False(t, ok)
	}
}

func TestHTTPPhysicalMissProvenance(t *testing.T) {
	route := spec.RouteRef{Method: "GET", Path: "/root/{id}"}
	component := spec.Key{Name: "Root"}
	request := WithHTTPRoot(t.Context(), component, route)
	root := WithRoute(EnterComponent(request, component, route, true), route)
	own := PhysicalMiss(root, component)
	nested := WithRoute(EnterComponent(root, component, route, false), route)
	other := WithRoute(EnterComponent(request, spec.Key{Name: "Other"}, route, true), route)
	wrongRoute := WithRoute(root, spec.RouteRef{Method: "GET", Path: "/other/{id}"})
	for _, tc := range []struct {
		name   string
		cause  error
		status int
		want   bool
	}{
		{"root", own, 404, true},
		{"repeated root", errors.Join(own, own), 404, true},
		{"second cause", errors.Join(own, errors.New("second")), 404, false},
		{"nested", PhysicalMiss(nested, component), 404, false},
		{"wrong reader source", PhysicalMiss(root, spec.Key{Name: "Child"}), 404, false},
		{"wrong component", PhysicalMiss(other, component), 404, false},
		{"wrong route", PhysicalMiss(wrongRoute, component), 404, false},
		{"other request", PhysicalMiss(WithRoute(EnterComponent(WithHTTPRoot(t.Context(), component, route), component, route, true), route), component), 404, false},
		{"ordinary filter", EmptyResult(false), 404, false},
		{"denied", EmptyResult(true), 403, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsHTTPPhysicalMiss(request, tc.cause, tc.status); got != tc.want {
				t.Fatalf("got %t, wanted %t", got, tc.want)
			}
		})
	}
}
