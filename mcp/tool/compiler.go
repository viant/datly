package tool

import (
	"encoding/json"
	"errors"
	"fmt"
	documentation "github.com/viant/datly/documentation"
	"reflect"
	"sort"
	"strings"

	bindstate "github.com/viant/bindly/state"
	"github.com/viant/datly/exec"
	mcpinput "github.com/viant/datly/mcp/input"
	"github.com/viant/datly/mcp/invocation"
	"github.com/viant/datly/runtime/output"
	"github.com/viant/datly/runtime/registry"
	"github.com/viant/datly/spec"
	"github.com/viant/mcp-protocol/schema"
	"github.com/viant/mcp-protocol/schema/fieldname"
	"github.com/viant/tagly/choice"
	tagformat "github.com/viant/tagly/format"
	xshape "github.com/viant/x/shape"
)

type Input struct {
	Fields         []registry.InputField
	Example        string
	TransportReady bool
	Documentation  *documentation.Snapshot
	// CaseFormat overrides the exposure naming policy; empty uses its lowerCamel default.
	CaseFormat string
	Component  spec.Key
	Exposure   *spec.MCPExposure
	Contract   *registry.RouteInputContract
	// OutputType is the execution result shape. MCP output schemas are only
	// emitted for object-shaped structuredContent, as required by the protocol.
	OutputType reflect.Type
	// Output is the same compiled presentation plan used for MCP result encoding.
	Output *output.Plan
}

type fieldCompiler func(registry.InputField, reflect.StructField) (Argument, bool, error)

type Compiler struct {
	binding         *mcpinput.Compiler
	fields          map[string]fieldCompiler
	strictArguments bool
}

type CompilerOption func(*Compiler)

func WithStrictArguments(enabled bool) CompilerOption {
	return func(c *Compiler) { c.strictArguments = enabled }
}

func NewCompiler(options ...CompilerOption) *Compiler {
	result := &Compiler{
		fields: make(map[string]fieldCompiler, 7),
	}
	for _, option := range options {
		option(result)
	}
	result.binding = mcpinput.NewCompiler(mcpinput.WithStrictArguments(result.strictArguments))
	for _, kind := range []string{"query", "path", "cookie", "form", "body"} {
		result.fields[kind] = result.compileExternal
	}
	result.fields["header"] = result.compileHeader
	result.fields["http_request"] = result.compileHTTPRequest
	return result
}

func (c *Compiler) Compile(input Input) (*Plan, error) {
	if c == nil {
		return nil, fmt.Errorf("MCP tool compiler is required")
	}
	if input.Exposure == nil || input.Exposure.Kind != spec.MCPExposureTool {
		return nil, fmt.Errorf("MCP tool exposure is required")
	}
	if strings.TrimSpace(input.CaseFormat) == "" {
		input.CaseFormat = input.Exposure.EffectiveCaseFormat()
	}
	strictArguments := c.strictArguments
	if input.Exposure.StrictArguments != nil {
		strictArguments = *input.Exposure.StrictArguments
	}
	name := strings.TrimSpace(input.Exposure.Name)
	if err := validateToolName(name); err != nil {
		return nil, err
	}
	if input.Contract == nil || input.Contract.Type() == nil || input.Contract.Route().String() == "" {
		return nil, fmt.Errorf("MCP tool %q requires an exact route input contract", name)
	}
	arguments := make([]Argument, 0, len(input.Contract.Fields()))
	publicNames := map[string]bool{}
	fields := input.Fields
	if fields == nil {
		fields = input.Contract.Fields()
	}
	for _, inputField := range fields {
		binding := inputField.Binding()
		if binding.PresenceOnly {
			return nil, fmt.Errorf("compile MCP tool %q: presenceOnly source projection has no MCP transport authority", name)
		}
		compileField := c.fields[strings.ToLower(strings.TrimSpace(binding.Location.Kind))]
		if compileField == nil {
			continue
		}
		internal, err := inputField.Internal()
		if err != nil {
			return nil, fmt.Errorf("compile MCP tool %q: %w", name, err)
		}
		if internal {
			continue
		}
		// Text admission belongs exclusively to native query projection, including
		// when a body would otherwise be flattened before external compilation.
		structField, err := inputField.StructField()
		if err != nil {
			return nil, fmt.Errorf("compile MCP tool %q: %w", name, err)
		}
		if inputField.Anonymous() || strings.ToLower(strings.TrimSpace(binding.Location.Kind)) != "query" {
			acceptText, err := textAdmission(structField)
			if err != nil {
				return nil, fmt.Errorf("compile MCP tool %q: %w", name, err)
			}
			if acceptText {
				return nil, fmt.Errorf("compile MCP tool %q: field %s text admission requires a signed integer query slice", name, structField.Name)
			}
		}
		if inputField.Anonymous() {
			if binding.BodyNullPolicy != "" {
				return nil, fmt.Errorf("compile MCP tool %q: BodyNullPolicy does not support anonymous body projection", name)
			}
			flattened, err := c.compileAnonymousBody(inputField, input.CaseFormat)
			if err != nil {
				return nil, fmt.Errorf("compile MCP tool %q: %w", name, err)
			}
			for _, argument := range flattened {
				argument.associationIndex = append(append([]int(nil), structField.Index...), argument.schemaField.Field.Index...)
				argument.associationTag = argument.schemaField.Field.Tag
				if len(input.Exposure.PrimitivePairs) > 0 {
					n, err := memberNameVisibility("lc").Resolve(argument.schemaField.Field.StructField(), argument.sourceName)
					if err != nil {
						return nil, err
					}
					argument.defaultPublicName = n.Public
				}
				if err := registerPublicArgument(publicNames, argument); err != nil {
					return nil, fmt.Errorf("compile MCP tool %q: %w", name, err)
				}
				arguments = append(arguments, argument)
			}
			continue
		}
		argument, include, err := compileField(inputField, structField)
		argument.associationIndex = structField.Index
		argument.associationTag = structField.Tag
		if err != nil {
			return nil, fmt.Errorf("compile MCP tool %q: %w", name, err)
		}
		if !include {
			continue
		}
		if len(input.Exposure.PrimitivePairs) > 0 {
			defaultName, err := memberNameVisibility("lc").Resolve(structField, argument.publicName)
			if err != nil {
				return nil, err
			}
			argument.defaultPublicName = defaultName.Public
		}
		if input.CaseFormat != "" {
			public, err := memberNameVisibility(input.CaseFormat).Resolve(structField, argument.publicName)
			if err != nil {
				return nil, fmt.Errorf("compile MCP tool %q: %w", name, err)
			}
			argument.publicName = public.Public
		}
		if err := registerPublicArgument(publicNames, argument); err != nil {
			return nil, fmt.Errorf("compile MCP tool %q: %w", name, err)
		}
		owner := inputField.Documentation()
		if owner == nil {
			owner = input.Documentation
		}
		argument.documentation = owner
		annotation := owner.Parameter(inputField.Binding().Name, documentation.Annotation{Description: argument.description, Example: argument.example})
		argument.description, argument.example = annotation.Description, annotation.Example
		arguments = append(arguments, argument)
	}
	sort.SliceStable(arguments, func(i, j int) bool { return arguments[i].publicName < arguments[j].publicName })
	bindingArguments := make([]mcpinput.Argument, len(arguments))
	inputSchema := schema.ToolInputSchema{Type: "object", Properties: map[string]map[string]interface{}{}}
	if strictArguments {
		inputSchema.AdditionalProperties = map[string]interface{}{"additionalProperties": false}
	}
	for index, argument := range arguments {
		owner := argument.documentation
		if owner == nil {
			owner = input.Documentation
		}
		annotation := owner.Parameter(argument.path, documentation.Annotation{Description: argument.description, Example: argument.example})
		argument.description, argument.example = annotation.Description, annotation.Example
		arguments[index] = argument
		if argument.wireType != nil || argument.wireSchema != nil || hasWireRepresentation(argument.wireSchemas) {
			named, err := fieldname.HasNames(argument.sourceType, memberNameVisibility())
			if err != nil {
				return nil, err
			}
			if argument.wireType != nil {
				wireNamed, e := fieldname.HasNames(argument.wireType, memberNameVisibility())
				if e != nil {
					return nil, e
				}
				named = named || wireNamed
			}
			if named {
				return nil, fmt.Errorf("MCP member names on explicit wire representation require decoding authority")
			}
		}
		sourceType := argument.sourceType
		if argument.required && argument.bodyNullPolicy == "" && (argument.enumeration == nil || argument.enumeration.CollectionItems() == nil) {
			sourceType = (xshape.Runtime{}).Indirect(sourceType)
		}
		format := input.CaseFormat
		if argument.customJSONBody {
			format = ""
		}
		schemaField := argument.schemaField
		if schemaField != nil && schemaField.Field.ReflectedType != sourceType {
			selected := *schemaField
			selected.Field.ReflectedType = sourceType
			schemaField = &selected
		}
		property, err := (&schemaProjector{strictArguments: strictArguments, rootInputTag: argument.bodyInputTag, field: schemaField, representation: argument.representation, docs: owner, schemas: argument.wireSchemas, wireType: argument.wireType, caseFormat: format, nativeBody: argument.sourceKind == "body" && !argument.customJSONBody}).argument(sourceType, argument.path, argument.publicName, argument.wireSchema)
		if err != nil {
			return nil, fmt.Errorf("compile MCP tool %q argument %q: %w", name, argument.publicName, err)
		}
		if argument.acceptText {
			// Query null follows the compiled admission policy below, independently
			// from the canonical slice's reflected nullable type spelling.
			removeSchemaNull(property)
			items, ok := property["items"].(map[string]interface{})
			if property["type"] != "array" || !ok {
				return nil, fmt.Errorf("MCP argument %q text admission requires an ordinary array schema", argument.publicName)
			}
			property["items"] = map[string]interface{}{"anyOf": []interface{}{items, map[string]interface{}{"type": "string"}}}
		}
		if argument.acceptScalar {
			items, ok := property["items"].(map[string]interface{})
			if property["type"] != "array" || !ok {
				return nil, fmt.Errorf("MCP argument %q scalar admission requires an ordinary array schema", argument.publicName)
			}
			alternatives := []interface{}{items, property}
			if !argument.required && (argument.nullable == nil || *argument.nullable) {
				// Query null means omission; optional native bindings admit it.
				alternatives = append(alternatives, map[string]interface{}{"type": "null"})
			}
			property = map[string]interface{}{"anyOf": alternatives}
		}
		if argument.acceptText && !argument.acceptScalar && !argument.required && (argument.nullable == nil || *argument.nullable) {
			property = map[string]interface{}{"anyOf": []interface{}{property, map[string]interface{}{"type": "null"}}}
		}
		if argument.required && argument.bodyNullPolicy == "" {
			removeSchemaNull(property)
			if argument.bodyInputTag != "" {
				policy, err := registry.JSONXInputSchema(reflect.StructField{Type: argument.sourceType, Tag: argument.bodyInputTag})
				if err != nil {
					return nil, err
				}
				branches, _ := property["anyOf"].([]any)
				for _, alternative := range branches {
					branch, ok := alternative.(map[string]any)
					if ok && branch["type"] == "object" && policy != nil && policy.Wrapper != "" {
						properties, _ := branch["properties"].(map[string]any)
						branch, ok = properties[policy.Wrapper].(map[string]any)
					}
					if ok && branch["type"] == "array" {
						if minimum, exists := branch["minItems"]; !exists || minimum == 0 {
							branch["minItems"] = 1
						}
					}
				}
			}
		}
		if argument.description != "" {
			property["description"] = argument.description
		}
		if argument.example != "" {
			property["examples"] = []interface{}{argument.example}
		}
		inputSchema.Properties[argument.publicName] = property
		if argument.schemaRequired {
			inputSchema.Required = append(inputSchema.Required, argument.publicName)
		}
		nested, err := compileNestedNulls(argument, format)
		if err != nil {
			return nil, fmt.Errorf("compile MCP tool %q argument %q: %w", name, argument.publicName, err)
		}
		arguments[index].nestedNulls = nested
		bindingArguments[index] = mcpinput.Argument{
			Nullable:       argument.nullable,
			PublicName:     argument.publicName,
			Aliases:        argument.aliases,
			Source:         bindstate.Location{Kind: argument.sourceKind, In: argument.sourceName},
			SourceType:     argument.sourceType,
			SplitCSVString: argument.querySelectorCSV,
			AcceptScalar:   argument.acceptScalar,
			AcceptText:     argument.acceptText,
		}
	}
	projectBinarySchema(arguments, &inputSchema, input.CaseFormat)
	var hidden []hiddenAssociationMember
	associations, err := compileAssociations(&hidden, input.Contract.Type(), arguments, &inputSchema, input.CaseFormat)
	if err != nil {
		return nil, fmt.Errorf("compile MCP tool %q associations: %w", name, err)
	}
	pairs, err := compilePrimitivePairs(&hidden, input.Exposure.PrimitivePairs, arguments, &inputSchema, input.CaseFormat)
	if err != nil {
		return nil, fmt.Errorf("compile MCP tool %q primitive pairs: %w", name, err)
	}
	bindingCompiler := c.binding
	if strictArguments != c.strictArguments || input.Exposure.RejectHiddenInputs {
		options := []mcpinput.CompilerOption{mcpinput.WithStrictArguments(strictArguments)}
		if input.Exposure.RejectHiddenInputs {
			options = append(options, mcpinput.WithRejectedHiddenInputs())
		}
		bindingCompiler = mcpinput.NewCompiler(options...)
	}
	binding, err := bindingCompiler.Compile(bindingArguments)
	if err != nil {
		return nil, fmt.Errorf("compile MCP tool %q binding: %w", name, err)
	}
	description := strings.TrimSpace(input.Exposure.Description)
	var metadata map[string]interface{}
	if input.Example != "" {
		metadata = map[string]interface{}{"datly/example": input.Example}
	}
	if input.TransportReady {
		if responses := input.Documentation.Responses(input.Contract.Route().Path); len(responses) > 0 {
			if metadata == nil {
				metadata = map[string]interface{}{}
			}
			metadata["datly/httpResponses"] = responses
			metadata["datly/httpSchemas"] = input.Documentation.Schemas()
		}
	}
	if input.Output == nil && input.OutputType != nil {
		var err error
		input.Output, err = (output.Compiler{}).Compile(output.CompileInput{Type: input.OutputType})
		if err != nil {
			return nil, fmt.Errorf("compile MCP tool %q output: %w", name, err)
		}
	}
	if input.Output != nil && input.CaseFormat != "" {
		var err error
		input.Output, err = input.Output.WithCaseFormat(input.CaseFormat)
		if err != nil {
			return nil, fmt.Errorf("compile MCP tool %q output case format: %w", name, err)
		}
	}
	var visibilityErr error
	input.Output, visibilityErr = input.Output.WithMCPVisibility()
	if visibilityErr != nil {
		return nil, fmt.Errorf("compile MCP output visibility: %w", visibilityErr)
	}
	outputSchema, outputErr := outputContractSchema(input.OutputType, input.Output)
	if outputErr != nil {
		return nil, fmt.Errorf("compile MCP tool %q output schema: %w", name, outputErr)
	}
	return &Plan{
		compilerInput: input, strictArguments: strictArguments, associations: associations, primitivePairs: pairs, hiddenAssociationMembers: hidden,
		metadata: schema.Tool{Meta: metadata, Name: name, Description: &description, InputSchema: inputSchema, OutputSchema: outputSchema},
		target:   exec.ComponentTarget{Component: input.Component, Route: input.Contract.Route()},
		input:    input.Contract, args: arguments, binding: binding, caseFormat: input.CaseFormat,
	}, nil
}

func outputContractSchema(source reflect.Type, plan *output.Plan) (*schema.ToolOutputSchema, error) {
	if source != nil {
		explicit := reflect.TypeFor[invocation.TypedToolResult]()
		if source.Implements(explicit) || (source.Kind() != reflect.Pointer && reflect.PointerTo(source).Implements(explicit)) {
			// The envelope is protocol content, not the structuredContent schema.
			// Explicit result components may return text/resources or typed structured
			// content per operation; an envelope schema would misdescribe both.
			return nil, nil
		}
	}

	if source == nil && plan == nil {
		return nil, nil
	}
	if plan == nil {
		var err error
		plan, err = (output.Compiler{}).Compile(output.CompileInput{Type: source})
		if err != nil {
			return nil, err
		}
	}
	document, err := plan.JSONSchema()
	if errors.Is(err, output.ErrSchemaUnavailable) {
		// Output schemas are optional. Never advertise an invented shape for
		// opaque encoders or colliding wire names, nor block existing execution.
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	// A non-object result is transported as text by the MCP invoker and cannot
	// truthfully be advertised as structuredContent.
	if document["type"] != "object" {
		return nil, nil
	}
	data, err := json.Marshal(document)
	if err != nil {
		return nil, err
	}
	result := &schema.ToolOutputSchema{}
	if err := json.Unmarshal(data, result); err != nil {
		return nil, err
	}
	return result, nil
}

func (c *Compiler) compileExternal(inputField registry.InputField, field reflect.StructField) (Argument, bool, error) {
	binding := inputField.Binding()
	publicName, aliases, hidden, err := publicFieldName(binding.Name, binding.Location.In, field)
	if err != nil {
		return Argument{}, false, err
	}
	required := binding.Required != nil && *binding.Required
	if hidden {
		if required {
			return Argument{}, false, fmt.Errorf("required field %q is hidden from MCP", inputField.Path())
		}
		return Argument{}, false, nil
	}
	if publicName == "" {
		return Argument{}, false, fmt.Errorf("field %q has no canonical public name", inputField.Path())
	}
	argument := Argument{
		representation: inputField.Representation(),
		bodyCodec:      binding.Transformer != nil,
		publicName:     publicName, aliases: aliases, path: inputField.Path(),
		sourceKind: strings.ToLower(strings.TrimSpace(binding.Location.Kind)), sourceName: binding.Location.In,
		sourceType: inputField.SourceType(), destinationType: inputField.DestinationType(),
		wireSchema: inputField.WireSchema(), wireSchemas: inputField.WireSchemas(), wireType: inputField.WireType(), required: required, bodyNullPolicy: binding.BodyNullPolicy,
	}
	policy, err := tagformat.Parse(field.Tag)
	if err != nil {
		return Argument{}, false, err
	}
	if argument.bodyNullPolicy == "" && argument.wireType == nil && !wireSchemaReplacesShape(argument.wireSchema) && !hasWireRepresentation(argument.wireSchemas) {
		argument.nullable = policy.Nullable
		if policy.Nullable != nil {
			projected := xshape.JSONField{Field: xshape.Field{Name: field.Name, ReflectedType: argument.sourceType, Tag: field.Tag, Index: field.Index, Exported: field.IsExported()}, Name: publicName}
			argument.schemaField = &projected
		}
	}
	argument.acceptScalar, err = scalarAdmission(field)
	if err != nil {
		return Argument{}, false, err
	}
	argument.acceptText, err = textAdmission(field)
	if err != nil {
		return Argument{}, false, err
	}
	if (argument.acceptScalar || argument.acceptText) && (argument.wireSchema != nil || len(argument.wireSchemas) != 0 || argument.wireType != nil) {
		admission := "scalar"
		if argument.acceptText {
			admission = "text"
		}
		return Argument{}, false, fmt.Errorf("MCP argument %q %s admission conflicts with explicit wire representation", publicName, admission)
	}
	if argument.sourceKind == "body" && binding.Location.In == "" {
		argument.bodyInputTag = binding.BodyInputTag
	}
	if param, ok := binding.Extension.(*spec.Parameter); ok && param != nil {
		// Fields accepts HTTP-style CSV strings as well as native MCP arrays.
		// Use canonical selector metadata: relation-specific public names need not
		// be named Fields and unrelated string lists may contain literal commas.
		argument.querySelectorCSV = argument.sourceKind == "query" && param.QuerySelector != nil && param.QuerySelector.Property == spec.SelectorPropertyFields
		argument.description = strings.TrimSpace(param.Description)
		argument.example = strings.TrimSpace(param.Example)
	}
	// Public requiredness follows authored binding and field requirements.
	// Path identity remains required regardless of the Go value's nullability.
	enumeration, err := choice.ParseEnum(field.Tag, field.Type)
	if err != nil {
		return Argument{}, false, err
	}
	if enumeration == nil {
		enumeration, err = choice.ParseCollectionEnum(field.Tag, field.Type)
		if err != nil {
			return Argument{}, false, err
		}
	}
	if enumeration != nil {
		// Enum admission retains its native null domain and decoder ownership.
		argument.nullable = nil
		argument.enumeration = enumeration
		if enumeration.CollectionItems() == nil {
			nullable := field.Type.Kind() == reflect.Pointer
			if policy.Nullable != nil {
				nullable = *policy.Nullable
			}
			argument.wireSchema = registry.EnumInputSchema(enumeration, nullable)
		} else {
			projected := xshape.JSONField{Field: xshape.Field{Name: field.Name, ReflectedType: field.Type, Tag: field.Tag, Index: field.Index, Exported: field.IsExported()}, Name: publicName}
			argument.schemaField = &projected
		}
	}
	argument.schemaRequired = required || argument.sourceKind == "path" || fieldname.Required(field)
	if memberRequired, associated := wholeBodyMemberSchemaRequired(argument); associated && !required {
		argument.schemaRequired = memberRequired
	}
	if effective, ok := inputField.EffectiveRequired(); ok {
		argument.schemaRequired = effective
	}
	return argument, true, nil
}

func registerPublicArgument(names map[string]bool, argument Argument) error {
	if names[argument.publicName] {
		return fmt.Errorf("duplicate public argument %q", argument.publicName)
	}
	names[argument.publicName] = true
	for _, alias := range argument.aliases {
		if names[alias] {
			return fmt.Errorf("duplicate public argument %q", alias)
		}
		names[alias] = true
	}
	return nil
}

func (c *Compiler) compileHeader(inputField registry.InputField, field reflect.StructField) (Argument, bool, error) {
	if strings.EqualFold(strings.TrimSpace(inputField.Binding().Location.In), "Authorization") {
		return Argument{}, false, nil
	}
	return c.compileExternal(inputField, field)
}

func (c *Compiler) compileHTTPRequest(inputField registry.InputField, _ reflect.StructField) (Argument, bool, error) {
	binding := inputField.Binding()
	if binding.Required != nil && *binding.Required {
		return Argument{}, false, fmt.Errorf("required http_request field %q cannot be supplied by MCP", inputField.Path())
	}
	return Argument{}, false, nil
}

func validateToolName(name string) error {
	if name == "" {
		return fmt.Errorf("MCP tool name is required")
	}
	if len(name) > 128 {
		return fmt.Errorf("MCP tool name %q exceeds 128 characters", name)
	}
	// Protocol compatibility tools already use names such as skills/list.
	// Authored catalog tools follow the same hierarchical naming contract.
	if strings.Contains(name, "/") {
		for _, segment := range strings.Split(name, "/") {
			if segment == "" || segment == "." || segment == ".." {
				return fmt.Errorf("MCP tool name %q contains an invalid namespace segment", name)
			}
		}
	}
	for _, char := range name {
		if char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9' || char == '_' || char == '-' || char == '.' || char == '/' {
			continue
		}
		return fmt.Errorf("MCP tool name %q contains unsupported character %q", name, char)
	}
	return nil
}
