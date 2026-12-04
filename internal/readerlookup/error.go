package readerlookup

import (
	"context"
	"errors"
	"net/http"
	"reflect"

	"github.com/viant/datly/spec"

	"github.com/viant/xdatly/response"
)

// classification carries a native lookup result, not an authored response body.
// Presentation can therefore retain the component's declared output contract.
type classification struct {
	code         int
	physicalMiss *httpRoot
}

type httpRoot struct {
	component spec.Key
	route     spec.RouteRef
}

type httpRootKey struct{}
type activeRootKey struct{}

// WithHTTPRoot creates a private identity for an opted-in HTTP request.
func WithHTTPRoot(ctx context.Context, component spec.Key, route spec.RouteRef) context.Context {
	return context.WithValue(ctx, httpRootKey{}, &httpRoot{component: component, route: route})
}

// EnterComponent keeps the proof only for the matching first invocation.
func EnterComponent(ctx context.Context, component spec.Key, route spec.RouteRef, root bool) context.Context {
	request, _ := ctx.Value(httpRootKey{}).(*httpRoot)
	if request == nil {
		return ctx
	}
	if !root || request.component != component || request.route != route {
		request = nil
	}
	return context.WithValue(ctx, activeRootKey{}, request)
}

// CanProveHTTPPhysicalMiss gates the extra physical lookup to the opted-in
// HTTP request's primary reader.
func CanProveHTTPPhysicalMiss(ctx context.Context, component spec.Key) bool {
	request, _ := ctx.Value(activeRootKey{}).(*httpRoot)
	return request != nil && request.component == component && request.route == Route(ctx)
}

// PhysicalMiss attaches provenance only to the selected root reader and is
// called only once the physical primary-key absence has been proven.
func PhysicalMiss(ctx context.Context, component spec.Key) error {
	if !CanProveHTTPPhysicalMiss(ctx, component) {
		return EmptyResult(false)
	}
	request, _ := ctx.Value(activeRootKey{}).(*httpRoot)
	return &classification{code: http.StatusNotFound, physicalMiss: request}
}

// IsHTTPPhysicalMiss proves that every cause is the same classified error from
// the current HTTP request's native root reader.
func IsHTTPPhysicalMiss(ctx context.Context, err error, status int) bool {
	request, _ := ctx.Value(httpRootKey{}).(*httpRoot)
	if request == nil || status != http.StatusNotFound {
		return false
	}
	classified := classificationOf(err, status)
	return classified != nil && classified.physicalMiss == request
}

var joinType = reflect.TypeOf(errors.Join(errors.New("lookup join type")))

func (e *classification) Error() string   { return http.StatusText(e.code) }
func (e *classification) StatusCode() int { return e.code }

func EmptyResult(exists bool) error {
	code := http.StatusNotFound
	if exists {
		code = http.StatusForbidden
	}
	return &classification{code: code}
}

// Fallback preserves the original minimal body only after presentation has
// declined a declared envelope. Only the native error and standard-library
// joins repeating that identical error retain classification authority.
func Fallback(err error, status int) (response.Status, bool) {
	if status != http.StatusForbidden && status != http.StatusNotFound {
		return response.Status{}, false
	}
	if classificationOf(err, status) == nil {
		return response.Status{}, false
	}
	return response.Status{Status: "error", Message: http.StatusText(status)}, true
}

func classificationOf(err error, status int) *classification {
	budget := 64
	var selected *classification
	var visit func(error) bool
	visit = func(err error) bool {
		budget--
		if err == nil || budget < 0 {
			return false
		}
		if classified, ok := err.(*classification); ok {
			if classified == nil || classified.code != status || (selected != nil && selected != classified) {
				return false
			}
			selected = classified
			return true
		}
		if reflect.TypeOf(err) != joinType {
			return false
		}
		children := err.(interface{ Unwrap() []error }).Unwrap()
		if len(children) == 0 {
			return false
		}
		for _, child := range children {
			if !visit(child) {
				return false
			}
		}
		return true
	}
	if !visit(err) {
		return nil
	}
	return selected
}
