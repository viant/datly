package registry

import (
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync"

	"github.com/viant/bindly"
	"github.com/viant/datly/constant"
	docs "github.com/viant/datly/documentation"
	"github.com/viant/datly/internal/selectorcompanion"
	"github.com/viant/datly/internal/typeidentity"
	"github.com/viant/datly/runtime/auth"
	"github.com/viant/datly/spec"
	xshape "github.com/viant/x/shape"
	xcodec "github.com/viant/xdatly/codec"
	xhandler "github.com/viant/xdatly/handler"
)

// RouteInput is compiler output used to construct one immutable route contract.
type RouteInput struct {
	Selectors *selectorcompanion.BindingPlan
	Route     spec.RouteRef
	Plan      *bindly.Plan
	Bindings  []bindly.BindingSpec
	// WireTypes is a route-local constructor carrier keyed by canonical binding path.
	// Entries are retained by value in InputField, never used by runtime binding.
	WireTypes map[string]reflect.Type
}

// InputField is one canonical route-effective component input field.
type InputField struct {
	representation      *xshape.Representation
	ownerRepresentation *xshape.Representation
	metadataField       *reflect.StructField
	effectiveRequired   *bool
	owner               reflect.Type
	origin              spec.RouteRef
	documentation       *docs.Snapshot
	path                string
	destinationType     reflect.Type
	binding             bindly.BindingSpec
	anonymous           bool
	dependency          *spec.RouteRef
	verifiedJWT         bool
	wireSchema          *spec.WireSchema
	wireSchemas         map[string]*spec.WireSchema
	wireType            reflect.Type
}

// RouteInputContract is the exact binding contract for one component route.
type RouteInputContract struct {
	lifecycle   *inputLifecyclePlan
	selectors   *selectorcompanion.BindingPlan
	route       spec.RouteRef
	inputType   reflect.Type
	plan        *bindly.Plan
	contract    *InputContract
	fields      []InputField
	replay      *bindly.ReplayPlan
	replayErr   error
	scopeOnce   sync.Once
	scopePlans  map[string]*bindly.Plan
	scopeErr    error
	namedScopes bool
}

// InputContract owns the canonical component input type and its route-effective
// plans. It contains no provider or invocation state.
type InputContract struct {
	constants          *constant.Values
	initializerPath    []int
	invokerInitializer bool
	typeOf             reflect.Type
	projection         *bindly.Projection
	routes             map[string]*RouteInputContract
}

func NewInputContract(inputType reflect.Type, projection *bindly.Projection, routes ...RouteInput) (*InputContract, error) {
	inputType = (xshape.Runtime{}).Indirect(inputType)
	if inputType == nil || inputType.Kind() != reflect.Struct {
		return nil, fmt.Errorf("component input type must be a struct, got %v", inputType)
	}
	if projection == nil {
		return nil, fmt.Errorf("component input projection is required")
	}
	if projection.TargetType() != inputType {
		return nil, fmt.Errorf("component input projection targets %v, want %v", projection.TargetType(), inputType)
	}
	if len(routes) == 0 {
		return nil, fmt.Errorf("component input contract requires at least one route")
	}
	initializerPath, err := compileEmbeddedInitializer(inputType)
	if err != nil {
		return nil, err
	}
	initializerType := inputType
	if len(initializerPath) != 0 {
		initializerType = inputType.FieldByIndex(initializerPath).Type
	}
	result := &InputContract{
		initializerPath:    initializerPath,
		invokerInitializer: reflect.PointerTo(initializerType).Implements(reflect.TypeFor[xhandler.InvokerInitializer]()),
		typeOf:             inputType, projection: projection,
		routes: make(map[string]*RouteInputContract, len(routes)),
	}
	for _, route := range routes {
		key := route.Route.String()
		if key == "" {
			return nil, fmt.Errorf("route input contract requires METHOD:/path identity")
		}
		if route.Plan == nil {
			return nil, fmt.Errorf("route input contract %s requires a Bindly plan", key)
		}
		if _, ok := result.routes[key]; ok {
			return nil, fmt.Errorf("duplicate route input contract %s", key)
		}
		if route.Selectors != nil && route.Selectors.PublicPlan() != route.Plan {
			return nil, fmt.Errorf("route selector companion plan mismatch")
		}
		fields := make([]InputField, 0, len(route.Bindings))
		for _, binding := range route.Bindings {
			destinationField, err := xshape.Linked(inputType).StructField(binding.Path)
			if err != nil {
				return nil, fmt.Errorf("route input contract %s: %w", key, err)
			}
			destinationType := destinationField.Type
			if err := normalizeBodyInputTag(&binding, destinationField); err != nil {
				return nil, fmt.Errorf("route input contract %s field %s: %w", key, binding.Path, err)
			}
			anonymous, err := inputFieldAnonymous(destinationField, binding.Extension)
			if err != nil {
				return nil, fmt.Errorf("route input contract %s field %s: %w", key, binding.Path, err)
			}
			scalarSchema := bindingScalarWireSchema(destinationField, binding)
			binding = cloneBindingSpec(binding)
			if binding.SourceType == nil && binding.BodyNullPolicy == "" {
				binding.SourceType = destinationType
			}
			var dependency *spec.RouteRef
			if binding.Location.Kind == "component" {
				target, err := spec.ParseRouteRef(binding.Location.In)
				if err != nil {
					return nil, fmt.Errorf("route %s input %s: %w", key, binding.Path, err)
				}
				dependency = &target
			}
			verifiedJWT := false
			if transformer, ok := binding.Transformer.(interface{ Codec() xcodec.Instance }); ok {
				verifiedJWT = auth.VerifiesJWT(transformer.Codec())
			}
			wireSchema, wireSchemas, err := bindingWireSchema(binding)
			if err != nil {
				return nil, fmt.Errorf("route input contract %s field %s: %w", key, binding.Path, err)
			}
			if wireSchema == nil && len(wireSchemas) == 0 && route.WireTypes[binding.Path] == nil {
				wireSchema = scalarSchema
			}
			wireType := route.WireTypes[binding.Path]
			if wireType != nil && (wireSchema != nil || len(wireSchemas) != 0) {
				return nil, fmt.Errorf("route input contract %s field %s: wireType conflicts with scalar wire schema", key, binding.Path)
			}
			fields = append(fields, InputField{
				owner: inputType, origin: route.Route, path: binding.Path, destinationType: destinationType, binding: binding, anonymous: anonymous, dependency: dependency, verifiedJWT: verifiedJWT,
				wireSchema: wireSchema, wireSchemas: wireSchemas, wireType: wireType,
			})
		}
		var replayPaths []string
		for _, field := range fields {
			if (spec.BindSource{Kind: field.binding.Location.Kind}).RequestValue() {
				replayPaths = append(replayPaths, field.path)
			}
		}
		replay, replayErr := route.Plan.Replay(replayPaths...)
		if replayErr == nil {
			var verifiedPaths []string
			for _, field := range fields {
				if field.verifiedJWT {
					verifiedPaths = append(verifiedPaths, field.path)
				}
			}
			replay, replayErr = replay.Prepare(projection, verifiedPaths...)
		}

		namedScopes := false
		for _, field := range fields {
			namedScopes = namedScopes || field.binding.Scope != ""
		}
		result.routes[key] = &RouteInputContract{
			route: route.Route, inputType: inputType, plan: route.Plan, selectors: route.Selectors, contract: result, fields: fields, replay: replay, replayErr: replayErr, namedScopes: namedScopes,
		}
	}
	return result, nil
}

func (c *InputContract) Type() reflect.Type {
	if c == nil {
		return nil
	}
	return c.typeOf
}

// Resolver binds the canonical immutable projection to one component input.
func (c *InputContract) Resolver(target any) bindly.ValueResolver {
	if c == nil {
		return nil
	}
	return c.projection.Resolver(target)
}

func (c *InputContract) ForRoute(route spec.RouteRef) (*RouteInputContract, bool) {
	if c == nil {
		return nil, false
	}
	result, ok := c.routes[route.String()]
	return result, ok
}

func (c *RouteInputContract) Route() spec.RouteRef {
	if c == nil {
		return spec.RouteRef{}
	}
	return c.route
}

func (c *RouteInputContract) Type() reflect.Type {
	if c == nil {
		return nil
	}
	return c.inputType
}

func (c *RouteInputContract) Plan() *bindly.Plan {
	if c == nil {
		return nil
	}
	return c.plan
}

func (c *RouteInputContract) Resolver(target any) bindly.ValueResolver {
	if c == nil || c.contract == nil {
		return nil
	}
	return c.contract.Resolver(target)
}

// Without projects a detached input through the canonical Bindly alias owner.
func (c *RouteInputContract) Without(target any, names ...string) (any, error) {
	if c == nil || c.contract == nil {
		return nil, fmt.Errorf("input contract is required")
	}
	return c.contract.projection.Without(target, names...)
}

// WithOptionalBindings returns a detached route contract with matching bindings
// marked optional. It is used by trusted runtime flows that intentionally remove
// server-owned inputs while preserving all other canonical binding semantics.
func (c *RouteInputContract) WithOptionalBindings(names ...string) (*RouteInputContract, error) {
	if c == nil || c.contract == nil {
		return nil, fmt.Errorf("input contract is required")
	}
	optional := map[string]bool{}
	for _, name := range names {
		if normalized := normalizeInputName(name); normalized != "" {
			optional[normalized] = true
		}
	}
	if len(optional) == 0 {
		return c, nil
	}
	bindings := make([]bindly.BindingSpec, 0, len(c.fields))
	wireTypes := make(map[string]reflect.Type)
	matched := map[string]int{}
	changed := false
	for _, field := range c.fields {
		if field.wireType != nil {
			wireTypes[field.path] = field.wireType
		}
		binding := cloneBindingSpec(field.binding)
		keys := inputFieldMatchKeys(field)
		for _, key := range keys {
			if optional[key] {
				changed = changed || binding.Required == nil || *binding.Required
				value := false
				binding.Required = &value
				matched[key]++
				break
			}
		}
		bindings = append(bindings, binding)
	}
	for name := range optional {
		switch matched[name] {
		case 0:
			return nil, fmt.Errorf("optional input binding %q is not defined for route %s", name, c.route.String())
		case 1:
		default:
			return nil, fmt.Errorf("optional input binding %q is ambiguous for route %s", name, c.route.String())
		}
	}
	if c.selectors != nil && !changed {
		return c, nil
	}
	injector, err := bindly.NewInjector()
	if err != nil {
		return nil, err
	}
	plan, err := injector.CompilePlan(c.inputType, bindings...)
	if err != nil {
		return nil, err
	}
	var selectors *selectorcompanion.BindingPlan
	if c.selectors != nil {
		selectors, err = c.selectors.ForPublicPlan(plan, bindings)
		if err != nil {
			return nil, err
		}
	}
	contract, err := NewInputContract(c.inputType, c.contract.projection, RouteInput{Route: c.route, Plan: plan, Bindings: bindings, WireTypes: wireTypes, Selectors: selectors})
	if err != nil {
		return nil, err
	}
	result, ok := contract.ForRoute(c.route)
	if !ok {
		return nil, fmt.Errorf("rebuilt route input contract not found: %s", c.route.String())
	}
	for index := range result.fields {
		binding := result.fields[index].binding
		result.fields[index] = c.fields[index]
		result.fields[index].binding = binding
	}
	return result, nil
}

func (c *RouteInputContract) Fields() []InputField {
	if c == nil {
		return nil
	}
	result := make([]InputField, len(c.fields))
	for index, field := range c.fields {
		result[index] = field
		result[index].binding = cloneBindingSpec(field.binding)
		result[index].wireSchema = field.wireSchema.Clone()
		result[index].wireSchemas = cloneWireSchemas(field.wireSchemas)
	}
	return result
}

func (f InputField) Path() string                           { return f.path }
func (f InputField) Representation() *xshape.Representation { return f.representation }

// EffectiveRequired reports an explicit caller-policy metadata override, separate
// from legacy discovery defaults. It never mutates the executable input plan.
func (f InputField) EffectiveRequired() (bool, bool) {
	if f.effectiveRequired == nil {
		return false, false
	}
	return *f.effectiveRequired, true
}
func (f InputField) WireType() reflect.Type        { return f.wireType }
func (f InputField) DestinationType() reflect.Type { return f.destinationType }
func (f InputField) SourceType() reflect.Type {
	if source, ok := f.binding.Transformer.(interface{ WireSourceType() reflect.Type }); ok {
		return source.WireSourceType()
	}
	if f.binding.SourceType == nil {
		return f.destinationType
	}
	return f.binding.SourceType
}
func (f InputField) Binding() bindly.BindingSpec  { return cloneBindingSpec(f.binding) }
func (f InputField) Anonymous() bool              { return f.anonymous }
func (f InputField) WireSchema() *spec.WireSchema { return f.wireSchema.Clone() }
func (f InputField) WireSchemas() map[string]*spec.WireSchema {
	return cloneWireSchemas(f.wireSchemas)
}

func inputFieldMatchKeys(field InputField) []string {
	var result []string
	appendKey := func(value string) {
		normalized := normalizeInputName(value)
		if normalized == "" {
			return
		}
		for _, existing := range result {
			if existing == normalized {
				return
			}
		}
		result = append(result, normalized)
	}
	appendKey(field.path)
	appendKey(field.binding.Name)
	appendKey(field.binding.Location.In)
	if parameter, ok := field.binding.Extension.(*spec.Parameter); ok && parameter != nil {
		appendKey(parameter.Name)
		appendKey(parameter.Source.Name)
	}
	return result
}

func normalizeInputName(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return ""
	}
	var builder strings.Builder
	for _, r := range value {
		switch {
		case r == '_' || r == '-' || r == '.' || r == ' ':
			continue
		default:
			builder.WriteRune(r)
		}
	}
	return strings.ToLower(builder.String())
}

func cloneBindingSpec(binding bindly.BindingSpec) bindly.BindingSpec {
	if binding.ResolutionGroup != nil {
		group := *binding.ResolutionGroup
		group.After = append([]string(nil), group.After...)
		group.DependsOn = append([]string(nil), group.DependsOn...)
		binding.ResolutionGroup = &group
	}
	binding.Required = cloneBool(binding.Required)
	binding.Cacheable = cloneBool(binding.Cacheable)
	for _, limit := range []**int{&binding.MinAllowedRecords, &binding.MaxAllowedRecords, &binding.ExpectedReturned} {
		if *limit != nil {
			value := **limit
			*limit = &value
		}
	}
	return binding
}

func cloneBool(value *bool) *bool {
	if value == nil {
		return nil
	}
	result := *value
	return &result
}

func bindingWireSchema(binding bindly.BindingSpec) (*spec.WireSchema, map[string]*spec.WireSchema, error) {
	var result *spec.WireSchema
	if param, ok := binding.Extension.(*spec.Parameter); ok && param != nil {
		result = param.WireSchema.Clone()
	}
	if result == nil {
		if provider, ok := binding.Transformer.(interface{ WireSchema() *spec.WireSchema }); ok {
			result = provider.WireSchema()
		}
	}
	if err := validateWireSchema(result); err != nil {
		return nil, nil, err
	}
	var nested map[string]*spec.WireSchema
	if param, ok := binding.Extension.(*spec.Parameter); ok && param != nil {
		nested = cloneWireSchemas(param.WireSchemas)
	}
	for key, schema := range nested {
		if err := validateWireSchema(schema); err != nil {
			return nil, nil, fmt.Errorf("nested wire schema %s: %w", key, err)
		}
	}
	return result.Clone(), nested, nil
}

func cloneWireSchemas(source map[string]*spec.WireSchema) map[string]*spec.WireSchema {
	if len(source) == 0 {
		return nil
	}
	result := make(map[string]*spec.WireSchema, len(source))
	for key, schema := range source {
		result[key] = schema.Clone()
	}
	return result
}

func validateWireSchema(schema *spec.WireSchema) error {
	if schema == nil {
		return nil
	}
	if schema.MinItems < 0 || schema.MaxItems < 0 || schema.MaxItems > 0 && schema.MinItems > schema.MaxItems {
		return fmt.Errorf("invalid wire schema item bounds")
	}
	for _, child := range schema.AnyOf {
		if child == nil {
			return fmt.Errorf("nil wire schema alternative")
		}
		if err := validateWireSchema(child); err != nil {
			return err
		}
	}
	if err := validateWireSchema(schema.Items); err != nil {
		return err
	}
	for _, name := range schema.RequiredFields {
		if strings.TrimSpace(name) == "" {
			return fmt.Errorf("empty wire schema required field")
		}
	}
	switch schema.Type {
	case "", "object", "array", "boolean", "integer", "number":
		if schema.Format != "" {
			return fmt.Errorf("%s wire schema does not support format %q", schema.Type, schema.Format)
		}
		return nil
	case "string":
	default:
		return fmt.Errorf("unsupported wire schema type %q", schema.Type)
	}
	switch schema.Format {
	case "", "date", "date-time":
	default:
		return fmt.Errorf("unsupported wire schema format %q", schema.Format)
	}
	return nil
}

func inputFieldAnonymous(field reflect.StructField, extension any) (bool, error) {
	value, ok := field.Tag.Lookup("anonymous")
	if !ok {
		if param, isParam := extension.(*spec.Parameter); isParam && param != nil {
			value, ok = reflect.StructTag(param.Tag).Lookup("anonymous")
		}
	}
	if !ok || strings.TrimSpace(value) == "" {
		return false, nil
	}
	result, err := strconv.ParseBool(strings.TrimSpace(value))
	if err != nil {
		return false, fmt.Errorf("parse anonymous tag %q: %w", value, err)
	}
	return result, nil
}

// Dependency is the canonical exact target of a compiled component input.
func (f InputField) Dependency() (spec.RouteRef, bool) {
	if f.dependency == nil {
		return spec.RouteRef{}, false
	}
	return *f.dependency, true
}

// VerifiesJWT reports evidence from the constructed verifier codec, captured
// during registration independently of mutable source parameter metadata.
func (f InputField) VerifiesJWT() bool { return f.verifiedJWT }

// ReplayPlan is compiled from canonical external input authority at registration.
func (c *RouteInputContract) ReplayPlan() (*bindly.ReplayPlan, error) {
	if c == nil {
		return nil, fmt.Errorf("route input contract is required")
	}
	return c.replay, c.replayErr
}

// PrepareScopePlans compiles copied canonical metadata once for scope-selecting
// custom handlers. The complete plan remains the route authority.
func (c *RouteInputContract) PrepareScopePlans() error {
	if c == nil {
		return fmt.Errorf("route input contract is required")
	}
	c.scopeOnce.Do(func() {
		groups := map[string][]bindly.BindingSpec{"": make([]bindly.BindingSpec, 0)}
		for _, field := range c.fields {
			binding := cloneBindingSpec(field.binding)
			if binding.ResolutionGroup != nil {
				c.scopeErr = fmt.Errorf("scoped input binding does not support grouped input %s", field.path)
				return
			}
			if _, ok := groups[binding.Scope]; !ok {
				groups[binding.Scope] = make([]bindly.BindingSpec, 0)
			}
			groups[binding.Scope] = append(groups[binding.Scope], binding)
		}
		injector, err := bindly.NewInjector()
		if err != nil {
			c.scopeErr = err
			return
		}
		plans := make(map[string]*bindly.Plan, len(groups))
		for scope, bindings := range groups {
			plan, err := injector.CompilePlan(c.inputType, bindings...)
			if err != nil {
				c.scopeErr = fmt.Errorf("compile input scope %q: %w", scope, err)
				return
			}
			plans[scope] = plan
		}
		c.scopePlans = plans
	})
	return c.scopeErr
}
func (c *RouteInputContract) ScopePlan(scope string) (*bindly.Plan, bool) {
	if c == nil || c.PrepareScopePlans() != nil {
		return nil, false
	}
	plan, ok := c.scopePlans[scope]
	return plan, ok
}

// SelectorPlan is compiler-owned native selector metadata, never a provider or request value.
func (c *RouteInputContract) SelectorPlan() *selectorcompanion.BindingPlan {
	if c == nil {
		return nil
	}
	return c.selectors
}

// selectorFields projects existing typed side metadata for protocol discovery;
// it never places selectors in the canonical business Input or its Bindly plan.
func (c *RouteInputContract) selectorFields(mcp bool) []InputField {
	if c == nil || c.selectors == nil {
		return nil
	}
	var result []InputField
	for _, binding := range c.selectors.Bindings() {
		parameter, ok := binding.Extension.(*spec.Parameter)
		if !ok || !mcp && parameter.QuerySelector.MCPOnly {
			continue
		}
		field, ok := c.selectors.Field(parameter)
		if !ok {
			continue
		}
		binding = cloneBindingSpec(binding)
		// Protocol names follow the DQL declaration, not private companion storage.
		binding.Name = parameter.Name
		if binding.SourceType == nil {
			binding.SourceType = field.Type
		}
		result = append(result, InputField{owner: c.selectors.Type(), origin: c.route, path: binding.Path, destinationType: field.Type, binding: binding})
	}
	return result
}

// bindingScalarWireSchema consumes only canonical explicit wire authority.
// It runs before registry SourceType defaults and never mutates canonical metadata.
func bindingScalarWireSchema(field reflect.StructField, binding bindly.BindingSpec) *spec.WireSchema {
	if binding.SourceType != nil || binding.Transformer != nil {
		return nil
	}
	switch binding.Location.Kind {
	case "query", "form", "path":
	default:
		return nil
	}
	if binding.DataType == "" || field.Tag.Get("codec") != "" || field.Tag.Get("wireType") != "" {
		return nil
	}
	if param, ok := binding.Extension.(*spec.Parameter); ok && param != nil {
		if param.Codec != nil || param.WireTypeExpr != "" || reflect.StructTag(param.Tag).Get("wireType") != "" || param.WireSchema != nil || len(param.WireSchemas) != 0 {
			return nil
		}
	}
	leaf := field.Type
	if leaf.Kind() == reflect.Pointer {
		leaf = leaf.Elem()
	}
	wire, err := (xshape.Runtime{Lookup: func(name string) (reflect.Type, error) {
		if leaf.PkgPath() != "" && name == leaf.PkgPath()+"."+leaf.Name() {
			return leaf, nil
		}
		return nil, fmt.Errorf("unresolved scalar identity %q", name)
	}}).Type(binding.DataType)
	if err != nil {
		return nil
	}
	pair, ok := typeidentity.ReflectScalarPair(wire, field.Type)
	if !ok {
		return nil
	}
	return &spec.WireSchema{Type: pair.Type, Nullable: pair.Nullable}
}

// normalizeBodyInputTag retains the same authored root policy inferred by the
// native Bindly plan; RouteInput.Bindings may precede that plan's inference.
func normalizeBodyInputTag(binding *bindly.BindingSpec, field reflect.StructField) error {
	if binding.Location.Kind == "body" && binding.Location.In == "" {
		authored := field.Tag.Get("jsonx")
		for _, option := range strings.Split(authored, ",") {
			option = strings.TrimSpace(option)
			if option != "objectToSlice" && option != "wrapper" && !strings.HasPrefix(option, "wrapper=") {
				continue
			}
			if binding.BodyInputTag != "" && binding.BodyInputTag.Get("jsonx") != authored {
				return fmt.Errorf("conflicting body input metadata")
			}
			binding.BodyInputTag = reflect.StructTag("jsonx:" + strconv.Quote(authored))
			break
		}
	}
	return binding.ValidateBodyInputTag(field.Type)
}

// HasNamedScopes reports compiled route metadata without scanning on invocation.
func (c *RouteInputContract) HasNamedScopes() bool { return c != nil && c.namedScopes }
