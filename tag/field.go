package tag

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/viant/bindly"
	"github.com/viant/datly/spec"
)

const (
	SQLName         = "sql"
	RelationName    = "on"
	SourceName      = "source"
	SQLOutputName   = "sqlOutput"
	SelectorAlias   = "selectorAlias"
	GroupableName   = "groupable"
	DescriptionName = "desc"
	ExampleName     = "example"
)

const SelectorVisibility = "selectorVisibility"

type SQL struct {
	Text string
	URI  string
}

// Field is the parsed Datly metadata for one Go field. Generic binding and
// SQLX metadata remain represented by their owning packages.
type Field struct {
	QueryListCSV   bool
	Component      *Component
	View           *View
	Self           *SelfReference
	Codec          *Codec
	SQL            *SQL
	Binding        *bindly.BindingSpec
	Relation       []*RelationLink
	Predicates     []*spec.Predicate
	QuerySelector  *QuerySelector
	FormatSelector bool
	SQLOutput      string
	Source         string
	SelectorAlias  string
	Description    string
	Example        string
	Groupable      bool
	MCP            *bool
	PathMCP        *bool
	Invariant      string
	WireType       string
}

func ParseField(field reflect.StructField) (*Field, error) {
	return parseField(field, true)
}

// ParseFieldDeclaration reads contract metadata without admitting its executable
// view source. It is used when an authoritative source replaces that view.
func ParseFieldDeclaration(field reflect.StructField) (*Field, error) {
	return parseField(field, false)
}

func parseField(field reflect.StructField, executable bool) (*Field, error) {
	field.Tag = reflect.StructTag(CanonicalFieldTag(string(field.Tag)))
	result := &Field{
		WireType:      strings.TrimSpace(field.Tag.Get("wireType")),
		Source:        strings.TrimSpace(field.Tag.Get(SourceName)),
		SQLOutput:     strings.TrimSpace(field.Tag.Get(SQLOutputName)),
		SelectorAlias: strings.TrimSpace(field.Tag.Get(SelectorAlias)),
		Description:   strings.TrimSpace(field.Tag.Get(DescriptionName)),
		Example:       strings.TrimSpace(field.Tag.Get(ExampleName)),
	}
	if value, ok := field.Tag.Lookup("queryList"); ok {
		if value != "csv" {
			return nil, fmt.Errorf("queryList must be csv")
		}
		result.QueryListCSV = true
	}
	var err error
	if value, ok := field.Tag.Lookup(InvariantName); ok {
		result.Invariant, err = ParseInvariant(value)
		if err != nil {
			return nil, err
		}
	}
	for name, destination := range map[string]**bool{"mcpEnabled": &result.MCP, "pathMcpEnabled": &result.PathMCP} {
		if value, ok := field.Tag.Lookup(name); ok {
			parsed, parseErr := parseBool(name, value)
			if parseErr != nil {
				return nil, parseErr
			}
			*destination = &parsed
		}
	}
	if value, ok := field.Tag.Lookup(RelationName); ok {
		result.Relation, err = ParseRelation(value)
		if err != nil {
			return nil, err
		}
	}
	component, ok, err := ParseComponent(field.Tag)
	if err != nil {
		return nil, err
	}
	if ok {
		result.Component = &component
	}
	if value, ok := field.Tag.Lookup(ViewName); ok && executable {
		result.View, err = ParseView(value)
		if err != nil {
			return nil, err
		}
	}
	if value, ok := field.Tag.Lookup(SelfName); ok {
		result.Self, err = ParseSelf(value)
		if err != nil {
			return nil, err
		}
	}
	if value, ok := field.Tag.Lookup(CodecName); ok {
		result.Codec, err = ParseCodec(value)
		if err != nil {
			return nil, err
		}
	}
	result.Predicates, err = ParsePredicates(field.Tag)
	if err != nil {
		return nil, err
	}
	if value, ok := field.Tag.Lookup(QuerySelectorName); ok {
		result.QuerySelector, err = ParseQuerySelector(value)
		if err != nil {
			return nil, err
		}
	}
	if value, ok := field.Tag.Lookup("formatSelector"); ok {
		result.FormatSelector, err = parseBool("formatSelector", strings.TrimSpace(value))
		if err != nil {
			return nil, err
		}
	}
	if value, ok := field.Tag.Lookup(SQLName); ok && executable {
		result.SQL = ParseSQL(value)
	}
	if value, ok := field.Tag.Lookup(GroupableName); ok && strings.TrimSpace(value) != "" {
		result.Groupable, err = parseBool(GroupableName, strings.TrimSpace(value))
		if err != nil {
			return nil, err
		}
	}
	binding, ok, err := bindly.BindingSpecFromField(field)
	if err != nil {
		return nil, err
	}
	if ok {
		// Legacy Datly linked fields carry defaults in a separate value tag.
		// An explicit binding default retains precedence, including an empty value.
		if binding.DefaultValue == nil {
			if value, present := field.Tag.Lookup("value"); present {
				binding.DefaultValue = value
			}
		}
		result.Binding = &binding
	}
	return result, nil
}

func ParseSQL(value string) *SQL {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil
	}
	if key, uri, ok := strings.Cut(value, "="); ok && strings.EqualFold(strings.TrimSpace(key), "uri") {
		return &SQL{URI: strings.TrimSpace(uri)}
	}
	return &SQL{Text: value}
}
