package output

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/viant/bindly"
	bindinput "github.com/viant/bindly/input"
	"github.com/viant/datly/spec"
	"github.com/viant/tagly/jsonx"
	legacy "github.com/viant/xdatly/handler/response"
	"github.com/viant/xdatly/handler/validator"
)

func TestWrapperValidationBoundedProjection(t *testing.T) {
	policy, err := jsonx.Compile(reflect.StructTag(`jsonx:"wrapper=values"`), reflect.TypeFor[[]int]())
	if err != nil {
		t.Fatal(err)
	}
	_, _, native := policy.Apply([]byte(`{}`))
	body := func(cause error) *bindly.BindingError {
		return &bindly.BindingError{Name: "Payload", Path: "Payload", Kind: "body", Cause: &bindinput.Error{Cause: cause}}
	}
	parent := func(cause error) *bindly.BindingError {
		return &bindly.BindingError{Name: "Child", Path: "Child", Kind: "component", Cause: cause}
	}
	parentKind := func(kind string) *bindly.BindingError { e := parent(body(native)); e.Kind = kind; return e }
	authoredParent := parent(body(native))
	authoredParent.Message = "authored parent"
	conflictingParent := parent(body(native))
	conflictingParent.Code = 401
	for _, tc := range []struct {
		name   string
		cause  error
		status int
		admit  bool
	}{
		{"direct", body(native), 400, true},
		{"dependency", parent(body(native)), 400, true},
		{"transparent root", fmt.Errorf("PRIVATE: %w", parent(body(native))), 400, true},
		{"wrapped input", body(fmt.Errorf("PRIVATE: %w", native)), 400, false},
		{"unowned input", &bindinput.Error{Cause: native}, 400, false},
		{"joined private", errors.Join(body(native), errors.New("PRIVATE")), 400, false},
		{"inner join", body(errors.Join(native, errors.New("PRIVATE"))), 400, false},
		{"bridge wrapper", parent(fmt.Errorf("PRIVATE: %w", body(native))), 400, false},
		{"header parent", parentKind("header"), 400, false},
		{"query parent", parentKind("query"), 400, false},
		{"internal parent", parentKind("internal"), 400, false},
		{"authored parent", authoredParent, 400, false},
		{"conflicting parent", conflictingParent, 400, false},
		{"same text", body(errors.New("values is required PRIVATE")), 400, false},
		{"wrong status", body(native), 401, false},
		{"server status", body(native), 500, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			text, ok := BindingFailureMessage(tc.cause, tc.status)
			if ok != tc.admit || (ok && text != "values is required") {
				t.Fatalf("message(%q,%v),admit=%v", text, ok, tc.admit)
			}
			entries, _, _, projected := projectBindingErrors(tc.cause, tc.status, "")
			if projected {
				wire, e := json.Marshal(entries)
				if e != nil {
					t.Fatal(e)
				}
				if strings.Contains(string(wire), "PRIVATE") {
					t.Fatalf("private error leaked: %s", wire)
				}
				if tc.admit && !strings.Contains(string(wire), "values is required") {
					t.Fatalf("lost public validation: %s", wire)
				}
				if !tc.admit && strings.Contains(string(wire), "values is required") {
					t.Fatalf("rejected chain disclosed wrapper message: %s", wire)
				}
			} else if tc.admit {
				t.Fatal("eligible envelope rejected")
			}
		})
	}
	owner := body(native)
	owner.Message = "authored literal"
	entries, _, _, ok := projectBindingErrors(owner, 400, "")
	if !ok || len(entries) != 1 || entries[0].Message != "authored literal" {
		t.Fatalf("authored precedence: %+v", entries)
	}
	if owner.Cause.(*bindinput.Error).Cause != native {
		t.Fatal("original diagnostic mutated")
	}
}

type openWrapperViolationOutput struct {
	legacy.Status
	Violations []*validator.Violation
}

func TestOpenWrapperViolationProjectionScope(t *testing.T) {
	policy, err := jsonx.Compile(reflect.StructTag(`jsonx:"wrapper=ids,wrapperUnknown=ignore"`), reflect.TypeFor[[]int]())
	if err != nil {
		t.Fatal(err)
	}
	_, _, native := policy.Apply([]byte(`{"creativeIds":[]}`))
	owner := func(cause error) *bindly.BindingError {
		return &bindly.BindingError{Name: "Payload", Path: "Payload", Kind: "body", Cause: &bindinput.Error{Cause: cause}}
	}
	declaredStatus := &spec.Parameter{Name: "Status", Source: spec.BindSource{Kind: "output", Name: "status"}}
	declaredViolations := &spec.Parameter{Name: "Violations", Source: spec.BindSource{Kind: "output", Name: "violations"}}
	component := func(outputs ...*spec.Parameter) *spec.Component {
		return &spec.Component{Parameters: append([]*spec.Parameter{declaredStatus}, outputs...)}
	}
	plan, err := (Compiler{}).Compile(CompileInput{Type: reflect.TypeFor[openWrapperViolationOutput](), Component: component(declaredViolations)})
	if err != nil {
		t.Fatal(err)
	}
	noSlot, err := (Compiler{}).Compile(CompileInput{Type: reflect.TypeFor[openWrapperViolationOutput](), Component: component()})
	if err != nil {
		t.Fatal(err)
	}
	selectedBody := owner(native)
	selectedBody.In = "nested"
	authoredBody := owner(native)
	authoredBody.Message = "authored"
	for _, test := range []struct {
		name    string
		cause   error
		status  int
		project func(string, int, error) (any, bool, error)
		want    bool
	}{
		{"whole HTTP", owner(native), 400, plan.HTTPErrorEnvelopeWithCause, true},
		{"MCP path", owner(native), 400, plan.ErrorEnvelopeWithCause, false},
		{"undeclared slot", owner(native), 400, noSlot.HTTPErrorEnvelopeWithCause, false},
		{"selected body", selectedBody, 400, plan.HTTPErrorEnvelopeWithCause, false},
		{"authored message", authoredBody, 400, plan.HTTPErrorEnvelopeWithCause, false},
		{"wrong status", owner(native), 401, plan.HTTPErrorEnvelopeWithCause, false},
		{"foreign text", owner(errors.New("ids is required")), 400, plan.HTTPErrorEnvelopeWithCause, false},
		{"wrapped body", fmt.Errorf("private: %w", owner(native)), 400, plan.HTTPErrorEnvelopeWithCause, false},
		{"dependency", &bindly.BindingError{Name: "Child", Kind: "component", Cause: owner(native)}, 400, plan.HTTPErrorEnvelopeWithCause, false},
		{"joined", errors.Join(owner(native), owner(native)), 400, plan.HTTPErrorEnvelopeWithCause, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, applicable, err := test.project("Bad Request", test.status, test.cause)
			if err != nil || !applicable {
				t.Fatalf("projection applicable=%t, error=%v", applicable, err)
			}
			violations := got.(openWrapperViolationOutput).Violations
			if !test.want {
				if len(violations) != 0 {
					t.Fatalf("unexpected wrapper violation: %+v", violations)
				}
				return
			}
			if len(violations) != 1 || violations[0].Field != "ids" || violations[0].Check != "required" || violations[0].Message != "ids is required" {
				t.Fatalf("missing declared required-member violation: %+v", violations)
			}
		})
	}
}
