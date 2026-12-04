package spec

import (
	"bytes"
	"encoding/json"
	"strings"
)

type DeclarationKind string

const (
	DeclarationKindDefine DeclarationKind = "define"
	DeclarationKindSet    DeclarationKind = "set"
)

type BindSource struct {
	Kind string `json:"kind,omitempty"`
	Name string `json:"name,omitempty"`
}

// RouteActivation limits a parameter to an exact authored path or the original
// Datly relative placeholder suffix (for example /{id}).
type RouteActivation struct {
	URI string `json:"uri"`
}

func (a *RouteActivation) Matches(path string) bool {
	if a == nil {
		return true
	}
	uri := strings.TrimSpace(a.URI)
	path = strings.TrimSpace(path)
	if strings.HasPrefix(uri, "/{") {
		return strings.HasSuffix(path, uri)
	}
	return path == uri
}

type Predicate struct {
	// Boundary marks a physical fill-only predicate excluded from normal reads and cache identity.
	Boundary bool `json:"boundary,omitempty"`
	// Auth marks this occurrence as an authorization restriction.
	Auth            bool     `json:"auth,omitempty"`
	Group           int      `json:"group,omitempty"`
	Name            string   `json:"name,omitempty"`
	Args            []string `json:"args,omitempty"`
	ApplyWhenAbsent bool     `json:"applyWhenAbsent,omitempty"`
	// HandlerArgs contains trusted scalar configuration for variadic handlers.
	HandlerArgs []any `json:"handlerArgs,omitempty"`
}

type Codec struct {
	Body       string   `json:"body,omitempty"`
	Args       []string `json:"args,omitempty"`
	OutputType string   `json:"outputType,omitempty"`
}

// WireSchema is discovery-only metadata for a public wire contract. Runtime
// binding continues to use the compiled source and destination types.
type WireSchema struct {
	Description string `json:"description,omitempty"`
	// Wrapper is compiled JSON input-policy metadata, not an authored wire
	// schema keyword. Its object alternative contains the reflected array.
	Wrapper   string        `json:"-"`
	Minimum   *json.Number  `json:"minimum,omitempty"`
	Maximum   *json.Number  `json:"maximum,omitempty"`
	AnyOf     []*WireSchema `json:"anyOf,omitempty"`
	Pattern   string        `json:"pattern,omitempty"`
	MinLength *int          `json:"minLength,omitempty"`
	MaxLength *int          `json:"maxLength,omitempty"`
	Enum      []any         `json:"enum,omitempty"`
	Type      string        `json:"type,omitempty"`
	Format    string        `json:"format,omitempty"`
	Nullable  bool          `json:"nullable,omitempty"`
	// Required advertises presence of this nested member. An empty Type retains
	// the reflected shape (including array items) while adding this constraint.
	// On Items, Required excludes null elements when Nullable is false.
	Required bool `json:"required,omitempty"`
	MinItems int  `json:"minItems,omitempty"`
	MaxItems int  `json:"maxItems,omitempty"`
	// Object and item constraints augment the reflected public shape when Type is empty.
	AdditionalProperties *bool       `json:"additionalProperties,omitempty"`
	RequiredFields       []string    `json:"requiredFields,omitempty"`
	Items                *WireSchema `json:"items,omitempty"`
}

func (s *WireSchema) Clone() *WireSchema {
	if s == nil {
		return nil
	}
	result := *s
	result.Enum = append([]any(nil), s.Enum...)
	result.RequiredFields = append([]string(nil), s.RequiredFields...)
	result.Items = s.Items.Clone()
	if s.AdditionalProperties != nil {
		value := *s.AdditionalProperties
		result.AdditionalProperties = &value
	}
	if s.Minimum != nil {
		value := *s.Minimum
		result.Minimum = &value
	}
	if s.Maximum != nil {
		value := *s.Maximum
		result.Maximum = &value
	}
	if s.AnyOf != nil {
		result.AnyOf = make([]*WireSchema, len(s.AnyOf))
		for i, child := range s.AnyOf {
			result.AnyOf[i] = child.Clone()
		}
	}
	if s.MinLength != nil {
		value := *s.MinLength
		result.MinLength = &value
	}
	if s.MaxLength != nil {
		value := *s.MaxLength
		result.MaxLength = &value
	}
	return &result
}

// UnmarshalJSON retains integer enum identity across component persistence.
func (s *WireSchema) UnmarshalJSON(data []byte) error {
	type plain WireSchema
	var value plain
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		return err
	}
	*s = WireSchema(value)
	return nil
}

type ResolutionGroupSpec struct {
	Name      string   `json:"name,omitempty"`
	Mode      string   `json:"mode,omitempty"`
	After     []string `json:"after,omitempty"`
	DependsOn []string `json:"dependsOn,omitempty"`
}

type Parameter struct {
	PresenceOnly    *bool                `json:"presenceOnly,omitempty"`
	ResolutionGroup *ResolutionGroupSpec `json:"resolutionGroup,omitempty"`
	Name            string               `json:"name,omitempty"`
	Declaration     DeclarationKind      `json:"declaration,omitempty"`
	Source          BindSource           `json:"source,omitempty"`
	BodyNullPolicy  string               `json:"bodyNullPolicy,omitempty"`
	QueryListCSV    bool                 `json:"queryListCSV,omitempty"`
	TypeExpr        string               `json:"typeExpr,omitempty"`
	// WireTypeExpr names an authored discovery representation; binding retains TypeExpr.
	WireTypeExpr   string `json:"wireTypeExpr,omitempty"`
	OutputTypeExpr string `json:"outputTypeExpr,omitempty"`
	// DeclarationSQL preserves the `/* ... */` SQL/comment body attached to a
	// declaration as an authored input to later transcribe stages.
	DeclarationSQL    string                 `json:"declarationSQL,omitempty"`
	Tag               string                 `json:"tag,omitempty"`
	Cardinality       string                 `json:"cardinality,omitempty"`
	Required          *bool                  `json:"required,omitempty"`
	MinAllowedRecords *int                   `json:"minAllowedRecords,omitempty"`
	MaxAllowedRecords *int                   `json:"maxAllowedRecords,omitempty"`
	ExpectedReturned  *int                   `json:"expectedReturned,omitempty"`
	Cacheable         *bool                  `json:"cacheable,omitempty"`
	When              string                 `json:"when,omitempty"`
	Scope             string                 `json:"scope,omitempty"`
	With              string                 `json:"with,omitempty"`
	Activation        *RouteActivation       `json:"activation,omitempty"`
	MCP               *bool                  `json:"mcp,omitempty"`
	PathMCP           *bool                  `json:"pathMcp,omitempty"`
	ResourceRef       string                 `json:"resourceRef,omitempty"`
	Value             *string                `json:"value,omitempty"`
	Async             bool                   `json:"async,omitempty"`
	ErrorStatusCode   int                    `json:"errorStatusCode,omitempty"`
	ErrorMessage      string                 `json:"errorMessage,omitempty"`
	Description       string                 `json:"description,omitempty"`
	Example           string                 `json:"example,omitempty"`
	EmitOutput        bool                   `json:"emitOutput,omitempty"`
	Predicates        []*Predicate           `json:"predicates,omitempty"`
	Codec             *Codec                 `json:"codec,omitempty"`
	QuerySelector     *QuerySelectorBinding  `json:"querySelector,omitempty"`
	FormatSelector    bool                   `json:"formatSelector,omitempty"`
	WireSchema        *WireSchema            `json:"wireSchema,omitempty"`
	WireSchemas       map[string]*WireSchema `json:"wireSchemas,omitempty"`
	Raw               string                 `json:"raw,omitempty"`
}
