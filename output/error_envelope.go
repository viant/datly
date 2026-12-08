package output

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"

	"github.com/viant/datly/internal/readerlookup"
	"github.com/viant/datly/internal/readfailure"
	"github.com/viant/datly/spec"
	"github.com/viant/x/shape"
	legacyresponse "github.com/viant/xdatly/handler/response"
	"github.com/viant/xdatly/handler/validator"
	modernresponse "github.com/viant/xdatly/response"
)

// errorEnvelope retains only immutable, checked output-member authority.
type errorEnvelope struct {
	root       reflect.Type
	status     *shape.Accessor
	message    *shape.Accessor
	errors     *shape.Accessor
	violations *shape.Accessor
	readerView string
	data       *shape.Accessor
	dataType   reflect.Type
}

func compileErrorEnvelope(input CompileInput) (*errorEnvelope, error) {
	return compileErrorEnvelopeKind(input, false)
}

// Modern output authority is used only for native lookup classifications.
// Ineligible modern outputs retain their existing generic error presentation.
func compileErrorEnvelopeKind(input CompileInput, modern bool) (*errorEnvelope, error) {
	if input.Component == nil || input.Type == nil {
		return nil, nil
	}
	root := input.Type
	if root.Kind() == reflect.Pointer {
		root = root.Elem()
	}
	if root.Kind() != reflect.Struct {
		return nil, nil
	}
	owner := shape.Linked(root)
	var declared []*spec.Parameter
	var legacy *spec.Parameter
	for _, parameter := range spec.EffectiveParameters(input.Component.Parameters) {
		if parameter == nil || !(parameter.EmitOutput || strings.EqualFold(strings.TrimSpace(parameter.Source.Kind), "output")) ||
			!strings.EqualFold(strings.TrimSpace(parameter.Source.Name), "status") {
			continue
		}
		declared = append(declared, parameter)
		field, err := owner.StructField(strings.TrimSpace(parameter.Name))
		if err != nil {
			continue
		}
		statusType := reflect.TypeFor[legacyresponse.Status]()
		if modern {
			statusType = reflect.TypeFor[modernresponse.Status]()
		}
		if field.Type == statusType || field.Type == reflect.PointerTo(statusType) {
			legacy = parameter
		}
	}
	if legacy == nil {
		return nil, nil
	}
	if len(declared) != 1 {
		return nil, fmt.Errorf("legacy error output requires one unambiguous declared status slot")
	}
	name := strings.TrimSpace(legacy.Name)
	status, err := owner.Accessor(name + ".Status")
	if err != nil {
		return nil, fmt.Errorf("compile legacy error status %s: %w", name, err)
	}
	message, err := owner.Accessor(name + ".Message")
	if err != nil {
		return nil, fmt.Errorf("compile legacy error message %s: %w", name, err)
	}
	var errors *shape.Accessor
	if !modern {
		errors, err = owner.Accessor(name + ".Errors")
		if err != nil {
			return nil, fmt.Errorf("compile legacy error details %s: %w", name, err)
		}
	}
	result := &errorEnvelope{root: input.Type, status: status, message: message, errors: errors, readerView: errorReaderView(input.Component)}
	if !modern {
		result.violations = compileErrorViolations(input.Component, root, owner)
	}
	result.data, result.dataType = compileErrorData(input, root, owner, result.readerView)
	if modern && result.data == nil {
		return nil, nil
	}
	// Check writable authority once; this value is discarded, never retained.
	if _, err = result.fresh("", []*legacyresponse.Error{{}}, nil); err != nil {
		return nil, fmt.Errorf("compile legacy error output: %w", err)
	}
	return result, nil
}

// errorReaderView caches only declared executable read metadata. A runtime
// handler attached without a Handler declaration cannot be distinguished here.
func errorReaderView(component *spec.Component) string {
	if component == nil || component.RootView == nil || (component.Settings != nil && component.Settings.Mutation != "") {
		return ""
	}
	root := component.RootView
	if strings.TrimSpace(root.Name) == "" || root.InMemory || root.Auxiliary {
		return ""
	}
	source := root.RuntimeSource()
	if source == nil || (strings.TrimSpace(source.SQL) == "" && strings.TrimSpace(source.URI) == "" && strings.TrimSpace(source.Table) == "") {
		return ""
	}
	for _, route := range component.Routes {
		if route != nil && route.Handler != "" {
			return ""
		}
	}
	return root.Name
}

// Only a unique, direct declared validation output can receive binding violations.
func compileErrorViolations(component *spec.Component, root reflect.Type, owner *shape.Type) *shape.Accessor {
	var declared *spec.Parameter
	for _, parameter := range spec.EffectiveParameters(component.Parameters) {
		if parameter == nil || parameter.Source.Kind != "output" || parameter.Source.Name != "violations" {
			continue
		}
		if declared != nil {
			return nil
		}
		declared = parameter
	}
	if declared == nil {
		return nil
	}
	name := strings.TrimSpace(declared.Name)
	field, ok := root.FieldByName(name)
	if !ok || len(field.Index) != 1 || field.PkgPath != "" || field.Type != reflect.TypeFor[[]*validator.Violation]() {
		return nil
	}
	accessor, err := owner.Accessor(name)
	if err != nil {
		return nil
	}
	return accessor
}

// compileErrorData retains only one direct, declared executable reader slot.
// Allocation always uses its checked linked type, never a parsed approximation.
func compileErrorData(input CompileInput, root reflect.Type, owner *shape.Type, readerView string) (*shape.Accessor, reflect.Type) {
	if readerView == "" ||
		(&Plan{typeOf: input.Type}).JSONOnly() ||
		(input.Component.Settings != nil && strings.TrimSpace(input.Component.Settings.JSONMarshalType) != "") {
		return nil, nil
	}
	cardinality, err := spec.NormalizeCardinality(input.Component.RootView.Cardinality)
	if err != nil || cardinality == spec.CardinalityOne {
		return nil, nil
	}
	var declared *spec.Parameter
	for _, parameter := range spec.EffectiveParameters(input.Component.Parameters) {
		if parameter == nil || !(parameter.EmitOutput || strings.EqualFold(strings.TrimSpace(parameter.Source.Kind), "output")) ||
			!strings.EqualFold(strings.TrimSpace(parameter.Source.Name), "view") {
			continue
		}
		if declared != nil {
			return nil, nil
		}
		declared = parameter
	}
	if declared == nil {
		return nil, nil
	}
	name := strings.TrimSpace(declared.Name)
	if name == "" || (input.DataField != "" && input.DataField != name) {
		return nil, nil
	}
	field, ok := root.FieldByName(name)
	if !ok || field.Name != name || len(field.Index) != 1 || field.PkgPath != "" || field.Type.Kind() != reflect.Slice ||
		field.Type.Elem().Kind() == reflect.Uint8 || (&Plan{typeOf: field.Type}).JSONOnly() {
		return nil, nil
	}
	if declared.Cardinality != "" && !strings.EqualFold(strings.TrimSpace(declared.Cardinality), "many") {
		return nil, nil
	}
	for _, expression := range []string{declared.TypeExpr, declared.OutputTypeExpr} {
		expression = strings.TrimSpace(expression)
		if expression == "" {
			continue
		}
		reference, err := (shape.Resolver{}).Reference(expression)
		if err != nil {
			return nil, nil
		}
		actual := field.Type
		for _, wrapper := range reference.Wrappers {
			// A declared structural wrapper cannot erase a named linked container.
			if actual.Name() != "" {
				return nil, nil
			}
			switch wrapper.Kind {
			case shape.WrapperSlice:
				if actual.Kind() != reflect.Slice {
					return nil, nil
				}
			case shape.WrapperPointer:
				if actual.Kind() != reflect.Pointer {
					return nil, nil
				}
			default:
				return nil, nil
			}
			actual = actual.Elem()
		}
		packages := shape.Packages{Default: root.PkgPath(), Imports: map[string]string{}}
		if context := input.Component.TypeContext; context != nil {
			if context.PackagePath != "" {
				packages.Default = context.PackagePath
			}
			for _, item := range context.Imports {
				packages.Imports[item.Alias] = item.Package
			}
		}
		// Unqualified builtins have no package. Named application types continue to
		// require the declared/root package identity, including named slices.
		if reference.Qualifier == "" && actual.PkgPath() == "" {
			packages.Default = ""
		}
		if err := (shape.Contract{Packages: packages}).ValidateLinked(expression, field.Type); err != nil {
			return nil, nil
		}
	}
	accessor, err := owner.Accessor(name)
	if err != nil {
		return nil, nil
	}
	// Retain the actual exact slice type only after the checked writable proof.
	probe := reflect.New(root)
	if err := accessor.Set(probe.Interface(), reflect.MakeSlice(field.Type, 0, 0).Interface()); err != nil {
		return nil, nil
	}
	return accessor, field.Type
}

func (e *errorEnvelope) fresh(message string, details any, violations []*validator.Violation) (any, error) {
	return e.freshWithData(message, details, violations, true)
}

func (e *errorEnvelope) freshWithData(message string, details any, violations []*validator.Violation, allocateData bool) (any, error) {
	root := e.root
	if root.Kind() == reflect.Pointer {
		root = root.Elem()
	}
	value := reflect.New(root)
	if allocateData && e.data != nil {
		if err := e.data.Set(value.Interface(), reflect.MakeSlice(e.dataType, 0, 0).Interface()); err != nil {
			return nil, err
		}
	}
	if err := e.status.Set(value.Interface(), "error"); err != nil {
		return nil, err
	}
	if err := e.message.Set(value.Interface(), message); err != nil {
		return nil, err
	}
	if e.errors != nil {
		if err := e.errors.Set(value.Interface(), details); err != nil {
			return nil, err
		}
	}
	if e.violations != nil && len(violations) > 0 {
		if err := e.violations.Set(value.Interface(), violations); err != nil {
			return nil, err
		}
	}
	if e.root.Kind() == reflect.Pointer {
		return value.Convert(e.root).Interface(), nil
	}
	return value.Elem().Interface(), nil
}

// ErrorEnvelope creates a fresh declared legacy output from already projected
// public text. False means this output has no eligible legacy status authority.
func (p *Plan) ErrorEnvelope(message string) (any, bool, error) {
	if p == nil || p.errorEnvelope == nil {
		return nil, false, nil
	}
	value, err := p.errorEnvelope.fresh(message, nil, nil)
	return value, true, err
}

// ErrorEnvelopeWithCause adds source-owned binding details to the existing
// declared legacy output. message and statusCode are already selected public
// values; unsupported cause graphs retain the plain ErrorEnvelope behavior.
func (p *Plan) ErrorEnvelopeWithCause(message string, statusCode int, cause error) (any, bool, error) {
	return p.errorEnvelopeWithCause(message, statusCode, cause, false, false)
}

// HTTPErrorEnvelopeWithCause uses the route's declared violation output for
// an explicitly open body wrapper's missing member.
func (p *Plan) HTTPErrorEnvelopeWithCause(message string, statusCode int, cause error) (any, bool, error) {
	return p.errorEnvelopeWithCause(message, statusCode, cause, true, false)
}

// NativePhysicalMissNullData reports whether the effective JSON plan opts in
// for this exact public GET route.
func (p *Plan) NativePhysicalMissNullData(route spec.RouteRef) bool {
	return p != nil && p.physicalIdentityMissNullDataPath != "" && route.Method == "GET" &&
		p.physicalIdentityMissNullDataPath == route.Path && p.physicalIdentityMissNullDataVisible
}

func declaresPublicGET(component *spec.Component, path string) bool {
	if component == nil || !strings.HasPrefix(path, "/") {
		return false
	}
	for _, route := range component.Routes {
		if route != nil && route.Method == "GET" && !route.Internal && route.Path == path {
			return true
		}
	}
	return false
}

func (p *Plan) validatePhysicalIdentityMissNullData(component *spec.Component) error {
	if !declaresPublicGET(component, p.physicalIdentityMissNullDataPath) {
		return fmt.Errorf("physical identity miss null data path %q is not a declared public GET route", p.physicalIdentityMissNullDataPath)
	}
	if !p.emitsPhysicalMissNullData() {
		return fmt.Errorf("physical identity miss requires a declared JSON data member that encodes as null")
	}
	return nil
}

func (p *Plan) emitsPhysicalMissNullData() bool {
	envelope := p.errorEnvelope
	if envelope == nil {
		envelope = p.lookupErrorEnvelope
	}
	if envelope == nil || envelope.data == nil || p.custom != nil {
		return false
	}
	index, err := envelope.data.FieldIndex()
	if err != nil || len(index) != 1 {
		return false
	}
	root := envelope.root
	if root.Kind() == reflect.Pointer {
		root = root.Elem()
	}
	field := root.Field(index[0])
	if p.representation != nil {
		if index[0] >= p.representation.NumField() {
			return false
		}
		field = p.representation.Field(index[0])
	}
	if name, _, _ := strings.Cut(field.Tag.Get("json"), ","); name != "data" {
		return false
	}
	value, err := envelope.freshWithData("Not Found", nil, nil, false)
	if err != nil {
		return false
	}
	wire, err := p.Encode(context.Background(), "json", value)
	if err != nil {
		return false
	}
	var body map[string]json.RawMessage
	return json.Unmarshal(wire.Data, &body) == nil && string(body["data"]) == "null"
}

// HTTPErrorEnvelopeForRoute applies the opted-in null member only to an
// authoritative, physically absent identity from this request's root reader.
func (p *Plan) HTTPErrorEnvelopeForRoute(ctx context.Context, route spec.RouteRef, message string, statusCode int, cause error) (any, bool, error) {
	nilData := readerlookup.IsHTTPPhysicalMiss(ctx, cause, statusCode) && p.NativePhysicalMissNullData(route)
	return p.errorEnvelopeWithCause(message, statusCode, cause, true, nilData)
}

func (p *Plan) errorEnvelopeWithCause(message string, statusCode int, cause error, httpBindingViolations, nilData bool) (any, bool, error) {
	if p != nil {
		if classified, ok := readerlookup.Fallback(cause, statusCode); ok {
			plan := p.errorEnvelope
			if plan == nil {
				plan = p.lookupErrorEnvelope
			}
			if plan != nil {
				value, err := plan.freshWithData(classified.Message, nil, nil, !nilData)
				return value, true, err
			}
		}
	}
	if p == nil || p.errorEnvelope == nil {
		return nil, false, nil
	}
	// Original reader finalization places a direct public business message in
	// the declared Status.Errors string array. This grants no binding ownership
	// and deliberately does not inspect private causes or structured objects.
	if direct, ok := cause.(*legacyresponse.Error); ok && direct != nil &&
		direct.Code >= 400 && direct.Code < 500 && direct.Code == statusCode && direct.Message != "" {
		value, err := p.errorEnvelope.fresh(direct.Message, []string{direct.Message}, nil)
		return value, true, err
	}
	readerView := p.errorEnvelope.readerView
	if readerView == "" {
		readerView = sourceReaderView(cause)
	}
	if diagnostic, ok := readfailure.Message(cause, statusCode, readerView); ok {
		value, err := p.errorEnvelope.fresh(diagnostic, []string{diagnostic}, nil)
		return value, true, err
	}
	details, projectedMessage, requiredMember, ok := projectBindingErrors(cause, statusCode, readerView)
	if !ok {
		return p.ErrorEnvelope(message)
	}
	if projectedMessage != "" {
		message = projectedMessage
	}
	if view := readerView; view != "" {
		for _, detail := range details {
			if detail != nil && detail.View == "" {
				detail.View = view
			}
		}
	}
	var violations []*validator.Violation
	if httpBindingViolations && p.errorEnvelope.violations != nil && requiredMember != "" {
		validation := validator.NewValidation()
		validation.Append(requiredMember, requiredMember, nil, "required", requiredMember+" is required")
		violations = validation.Violations
	}
	value, err := p.errorEnvelope.fresh(message, detailsValue(details), violations)
	return value, true, err
}
func detailsValue(details []*legacyresponse.Error) any {
	if details == nil {
		return nil
	}
	return details
}
