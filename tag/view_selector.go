package tag

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/viant/datly/spec"
	"github.com/viant/sqlparser"
	tagly "github.com/viant/tagly/tags"
)

func (v *View) applySelectorOption(key, value string) (bool, error) {
	switch key {
	case "selectorfieldselection":
		mode := spec.FieldSelectionMode(value)
		if err := mode.Validate(); err != nil {
			return true, err
		}
		v.ensureSelector().FieldSelection = mode
	case "selectorwindowafterrelation":
		parsed, err := parseBool(key, value)
		if err != nil {
			return true, err
		}
		v.ensureSelector().WindowAfterRelation = parsed
	case "selectornamespace":
		v.ensureSelector().Namespace = value
	case "selectorprojection", "selectororderby", "selectorcriteria", "selectorlimit", "selectoroffset", "selectorpage":
		parsed, err := parseBool(key, value)
		if err != nil {
			return true, err
		}
		propertyName := strings.TrimPrefix(key, "selector")
		if propertyName == "projection" {
			propertyName = "fields"
		}
		property, _ := spec.SelectorPropertyForParam(propertyName)
		return true, v.ensureSelector().SetPermission(property, parsed)
	case "selectorfilterable":
		paths, err := parseFieldPaths(value)
		v.ensureSelector().Filterable = paths
		return true, err
	case "selectorsqlmethods":
		methods, err := parseSQLMethods(value)
		v.ensureSelector().SQLMethods = methods
		return true, err
	case "selectororderable":
		paths, err := parseFieldPaths(value)
		v.ensureSelector().Orderable = paths
		return true, err
	case "selectordefaultorder":
		v.ensureSelector().DefaultOrder = value
	case "selectorordertiebreaker":
		tieBreaker, err := ParseOrderTieBreaker(value)
		if err != nil {
			return true, err
		}
		v.ensureSelector().OrderTieBreaker = tieBreaker
	case "selectordefaultlimit":
		parsed, err := strconv.Atoi(strings.TrimSpace(value))
		if err != nil || parsed < 0 {
			return true, fmt.Errorf("selector default limit must be a non-negative integer")
		}
		v.ensureSelector().DefaultLimit = parsed
	case "selectornolimit":
		parsed, err := parseBool(key, value)
		v.ensureSelector().NoLimit = parsed
		return true, err
	case "selectorrequirelimitforoffset":
		parsed, err := parseBool(key, value)
		v.ensureSelector().RequireLimitForOffset = parsed
		return true, err
	case "selectororderbycolumns":
		aliases, err := parseFieldPathMap(value)
		v.ensureSelector().OrderAliases = aliases
		return true, err
	default:
		return false, nil
	}
	return true, nil
}

// ParseOrderTieBreaker parses the same projected-field pair in DQL and Go tags.
func ParseOrderTieBreaker(value string) (*spec.OrderTieBreaker, error) {
	when, tie, ok := strings.Cut(value, ":")
	if !ok {
		return nil, fmt.Errorf("selector order tie-breaker requires when-column:tie-breaker-column")
	}
	whenParts, whenErr := sqlparser.TableIdentifierParts(strings.TrimSpace(when))
	tieParts, tieErr := sqlparser.TableIdentifierParts(strings.TrimSpace(tie))
	if whenErr != nil || tieErr != nil || len(whenParts) != 1 || len(tieParts) != 1 || strings.EqualFold(whenParts[0], tieParts[0]) {
		return nil, fmt.Errorf("selector order tie-breaker requires two distinct projected output names")
	}
	return &spec.OrderTieBreaker{WhenColumn: spec.FieldPath(whenParts[0]), Column: spec.FieldPath(tieParts[0])}, nil
}

func (v *View) ensureSelector() *spec.Selector {
	if v.Selector == nil {
		v.Selector = &spec.Selector{}
	}
	return v.Selector
}

func parseFieldPaths(value string) ([]spec.FieldPath, error) {
	value = strings.Trim(strings.TrimSpace(value), "{}")
	if value == "" {
		return nil, nil
	}
	var result []spec.FieldPath
	err := tagly.Values(value).Match(func(item string) error {
		item = strings.TrimSpace(item)
		if item == "" {
			return fmt.Errorf("selector field path is required")
		}
		result = append(result, spec.FieldPath(item))
		return nil
	})
	return result, err
}

func parseFieldPathMap(value string) (map[string]spec.FieldPath, error) {
	value = strings.Trim(strings.TrimSpace(value), "{}")
	if value == "" {
		return nil, nil
	}
	result := map[string]spec.FieldPath{}
	err := tagly.Values(value).Match(func(item string) error {
		alias, field, ok := strings.Cut(strings.TrimSpace(item), ":")
		alias = strings.TrimSpace(alias)
		field = strings.TrimSpace(field)
		if !ok || alias == "" || field == "" || strings.Contains(field, ":") {
			return fmt.Errorf("invalid selector order alias %q", item)
		}
		if _, exists := result[alias]; exists {
			return fmt.Errorf("duplicate selector order alias %q", alias)
		}
		result[alias] = spec.FieldPath(field)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}
