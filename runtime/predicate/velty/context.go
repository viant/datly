package velty

import (
	"context"
	"fmt"
	dexec "github.com/viant/datly/exec"
	"github.com/viant/datly/internal/predicatereplay"
	xhandler "github.com/viant/xdatly/handler"
	xpredicate "github.com/viant/xdatly/predicate"
	"reflect"
	"strings"
)

type Context struct {
	program  *Program
	ctx      context.Context
	input    reflect.Value
	append   func(...any)
	binder   xhandler.Binder
	handlers map[int]any
}

func newContext(program *Program, ctx context.Context, input any, appendArgs func(...any)) *Context {
	return &Context{program: program, ctx: ctx, input: dereferencePredicateValue(reflect.ValueOf(input)), append: appendArgs}
}

func (c *Context) Expand(group int) (string, error) {
	return c.expandGroup(group, "AND")
}

func (c *Context) ExpandWith(group int, operator string) (string, error) {
	return c.expandGroup(group, operator)
}

func (c *Context) FilterGroup(group int, operator string) (string, error) {
	return c.expandGroup(group, operator)
}

func (c *Context) Builder() *Builder {
	return &Builder{}
}

func (c *Context) expandGroup(group int, operator string) (string, error) {
	if c == nil || c.program == nil {
		return "", nil
	}
	fragments := make([]string, 0)
	for _, index := range c.program.groups[group] {
		predicate := c.program.predicates[index]
		occurrence := &c.program.predicates[index]
		if fragment, args, replay, err := predicatereplay.Lookup(c.ctx, occurrence, predicate.definition); replay {
			if err != nil {
				return "", err
			}
			if fragment != "" {
				fragments = append(fragments, fragment)
				if c.append != nil {
					c.append(args...)
				}
			}
			continue
		}
		value, present, err := predicateValue(c.input, predicate)
		if err != nil {
			return "", err
		}
		if !predicate.applyWhenAbsent && !present {
			predicatereplay.Record(c.ctx, occurrence, predicate.definition, "", nil)
			continue
		}
		var fragment string
		var args []any
		if predicate.handlerType != nil {
			var criteria *xpredicate.Criteria
			var err error
			if predicate.definition != nil && predicate.definition.Boundary {
				boundary, err := predicatereplay.ResolveBoundary(c.ctx, occurrence, func() (*dexec.WarmupBoundary, error) {
					handler, err := c.handler(index, predicate.handlerType)
					if err != nil {
						return nil, err
					}
					return handler.(dexec.WarmupBoundaryPredicate).ComputeBoundary(c.ctx, value, predicate.handlerArgs...)
				})
				if err != nil {
					return "", fmt.Errorf("compute warmup boundary: %w", err)
				}
				if err = predicatereplay.RecordBoundary(c.ctx, boundary); err != nil {
					return "", err
				}
				criteria = &boundary.Criteria
			} else {
				handler, bindErr := c.handler(index, predicate.handlerType)
				if bindErr != nil {
					return "", bindErr
				}
				if variadic, ok := handler.(xpredicate.VariadicHandler); ok {
					criteria, err = variadic.Compute(c.ctx, value, append([]any(nil), predicate.handlerArgs...)...)
				} else {
					criteria, err = handler.(xpredicate.Handler).Compute(c.ctx, value)
				}

			}
			if err != nil {
				return "", err
			}
			if criteria != nil {
				fragment = criteria.Expression
				args = criteria.Placeholders
			}
		} else {
			fragment, args, err = predicate.evaluator.evaluate(c.ctx, value, present)
			if err != nil {
				return "", err
			}
		}
		fragment = strings.TrimSpace(fragment)
		predicatereplay.Record(c.ctx, occurrence, predicate.definition, fragment, args)
		if fragment == "" {
			continue
		}
		fragments = append(fragments, fragment)
		if c.append != nil {
			c.append(args...)
		}
	}
	return joinFragments(fragments, operator), nil
}

func predicateValue(input reflect.Value, predicate compiledPredicate) (any, bool, error) {
	if !input.IsValid() || input.Kind() != reflect.Struct {
		return nil, false, fmt.Errorf("predicate input must be a struct")
	}
	value, err := input.FieldByIndexErr(predicate.fieldIndex)
	if err != nil {
		return nil, false, fmt.Errorf("read predicate field %s: %w", predicate.fieldName, err)
	}
	actual := value.Interface()
	if predicate.marker != nil {
		present, err := markerPresence(input, predicate.marker)
		return actual, present, err
	}
	return actual, !isUnsetPredicateValue(actual), nil
}

func markerPresence(input reflect.Value, compiled *compiledMarker) (bool, error) {
	marker, err := input.FieldByIndexErr(compiled.holderIndex)
	if err != nil {
		return false, fmt.Errorf("read predicate presence marker: %w", err)
	}
	marker = dereferencePredicateValue(marker)
	if !marker.IsValid() {
		return false, nil
	}
	if marker.Kind() != reflect.Struct {
		return false, fmt.Errorf("compiled predicate presence holder is %s, want struct", marker.Kind())
	}
	flag, err := marker.FieldByIndexErr(compiled.flagIndex)
	if err != nil {
		return false, fmt.Errorf("read compiled predicate presence flag: %v", err)
	}
	if flag.Kind() != reflect.Bool {
		return false, fmt.Errorf("compiled predicate presence flag is %s, want bool", flag.Kind())
	}
	return flag.Bool(), nil
}

func dereferencePredicateValue(value reflect.Value) reflect.Value {
	for value.IsValid() && (value.Kind() == reflect.Pointer || value.Kind() == reflect.Interface) {
		if value.IsNil() {
			return reflect.Value{}
		}
		value = value.Elem()
	}
	return value
}

func joinFragments(fragments []string, operator string) string {
	if operator = strings.TrimSpace(operator); operator == "" {
		operator = "AND"
	}
	parts := make([]string, 0, len(fragments))
	for _, fragment := range fragments {
		if fragment = strings.TrimSpace(fragment); fragment != "" {
			parts = append(parts, "( "+fragment+" )")
		}
	}
	if len(parts) == 0 {
		return ""
	}
	if len(parts) == 1 {
		return parts[0]
	}
	return "( " + strings.Join(parts, " "+operator+" ") + " )"
}

func (c *Context) handler(index int, typ reflect.Type) (any, error) {
	if handler := c.handlers[index]; handler != nil {
		return handler, nil
	}
	if c.binder == nil {
		return nil, fmt.Errorf("custom predicate requires an invocation binder")
	}
	handler := reflect.New(typ).Interface()
	if err := c.binder.Bind(c.ctx, handler); err != nil {
		return nil, fmt.Errorf("bind predicate %v: %w", typ, err)
	}
	if c.handlers == nil {
		c.handlers = map[int]any{}
	}
	c.handlers[index] = handler
	return handler, nil
}
