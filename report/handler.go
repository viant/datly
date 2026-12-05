package report

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"strings"

	"github.com/viant/bindly/locator"
	"github.com/viant/datly/exec"
	rhandler "github.com/viant/datly/runtime/handler"
	handlerprovider "github.com/viant/datly/runtime/handler/provider"
	xhandler "github.com/viant/xdatly/handler"
	xstate "github.com/viant/xdatly/state"
)

// Handler translates one typed report input into selector and filter providers,
// then delegates to the exact source component.
type Handler struct {
	plan *Plan
}

func NewHandler(plan *Plan) *Handler {
	return &Handler{plan: plan}
}

func (h *Handler) Execute(ctx context.Context, invocation rhandler.Invocation) (any, error) {
	if h == nil || h.plan == nil {
		return nil, fmt.Errorf("report handler is not initialized")
	}
	input, err := reportInput(invocation.Input, h.plan.inputType)
	if err != nil {
		return nil, err
	}
	fields, err := h.plan.selectedFields(input)
	if err != nil {
		return nil, err
	}
	if len(fields) == 0 {
		return nil, fmt.Errorf("report requires at least one dimension or measure")
	}
	selector, err := h.plan.selector(input, fields)
	if err != nil {
		return nil, err
	}
	providers, err := h.plan.providers(input, selector)
	if err != nil {
		return nil, err
	}
	value, ok, err := invocation.Binder.Lookup(ctx, exec.ComponentInvokerKey)
	if err != nil {
		return nil, err
	}
	invoker, ok := value.(exec.ComponentInvoker)
	if !ok || invoker == nil {
		return nil, fmt.Errorf("report component invoker is unavailable")
	}
	if err := admitSourceContract(ctx, invoker, h.plan.target, providers, fields); err != nil {
		return nil, err
	}
	return invokeSource(ctx, invoker, exec.ComponentRequest{
		Target: h.plan.target, Providers: providers,
		ReportOrdering: exec.NewReportOrdering(h.plan.target, h.plan.view, h.plan.orderingFields(fields)...),
	})
}

// ReadFixedSource serves adapters whose source reader owns the complete result
// grain. It keeps the reader's authored projection and binds its ordinary
// inputs and authorization through the scoped invoker. The native reader and
// SQLX own cache-only and per-key publication coverage.
// Adapters with a legacy column contract can project the result after reading.
func ReadFixedSource(ctx context.Context, invoker exec.ComponentInvoker, target exec.ComponentTarget, scope exec.ProviderScope, options *exec.ReaderOptions) (any, error) {
	if invoker == nil {
		return nil, fmt.Errorf("report component invoker is unavailable")
	}
	request := exec.ComponentRequest{Target: target, ReaderOptions: options}
	if scope != nil {
		request.Providers = scope.Providers()
	}
	return invokeSource(ctx, invoker, request)
}

func invokeSource(ctx context.Context, invoker exec.ComponentInvoker, request exec.ComponentRequest) (any, error) {
	if request.ReportOrdering == nil {
		return invoker.InvokeComponent(ctx, request)
	}
	childContext := exec.CaptureChildOutputSelection(ctx)
	result, err := invoker.InvokeComponent(childContext, request)
	if err == nil {
		exec.PublishOutputSelection(ctx, result, exec.SelectedOutputFields(childContext, result))
	}
	return result, err
}

func (p *Plan) orderingFields(fields []string) []string {
	var result []string
	for _, selections := range [][]selection{p.dimensions, p.measures} {
		for _, item := range selections {
			for _, selected := range fields {
				if item.name == selected {
					result = append(result, selected)
					break
				}
			}
		}
	}
	return result
}

// SelectFields resolves native scalar selections and their complete-key relation
// holders without executing the source component. Names use the same identities
// as Definition.Dimensions and Definition.Measures; holders are never caller
// selectable. An empty list returns an empty selection without error, as with
// native selectedFields. The returned slice is detached from the immutable plan.
func (p *Plan) SelectFields(names []string) ([]string, error) {
	if p == nil || p.inputType == nil {
		return nil, fmt.Errorf("report plan is required")
	}
	input := reflect.New(p.inputType).Elem()
	selections := make(map[string]selection, len(p.dimensions)+len(p.measures))
	for _, item := range append(append([]selection(nil), p.dimensions...), p.measures...) {
		selections[item.name] = item
	}
	for _, name := range names {
		item, ok := selections[name]
		if !ok {
			return nil, fmt.Errorf("unknown report selection %q", name)
		}
		value := input
		for _, index := range item.index {
			for value.Kind() == reflect.Pointer {
				if value.IsNil() {
					value.Set(reflect.New(value.Type().Elem()))
				}
				value = value.Elem()
			}
			value = value.Field(index)
		}
		for value.Kind() == reflect.Pointer {
			if value.IsNil() {
				value.Set(reflect.New(value.Type().Elem()))
			}
			value = value.Elem()
		}
		value.SetBool(true)
	}
	return p.selectedFields(input)
}

func (p *Plan) selectedFields(input reflect.Value) ([]string, error) {
	seen := map[string]bool{}
	result := make([]string, 0, len(p.dimensions)+len(p.measures))
	appendSelection := func(item selection) error {
		value, present := fieldValue(input, item.index)
		if !present {
			return nil
		}
		value = indirect(value)
		if !value.IsValid() || value.Kind() != reflect.Bool {
			return fmt.Errorf("report selection %s is not boolean", item.name)
		}
		if !value.Bool() || seen[item.name] {
			return nil
		}
		seen[item.name] = true
		result = append(result, item.name)
		return nil
	}
	for _, item := range append(append([]selection(nil), p.dimensions...), p.measures...) {
		if err := appendSelection(item); err != nil {
			return nil, err
		}
	}
	// A lookup cannot enrich a coarser grain unless every part of its key was
	// selected. Adding a composite holder for one key would silently load the
	// other keys and split the requested aggregate into finer groups.
	selected := append([]string(nil), result...)
	result = result[:0]
	for _, name := range selected {
		result = append(result, name)
		for _, holder := range p.holderByName[name] {
			complete := true
			for dimension, holders := range p.holderByName {
				for _, candidate := range holders {
					if candidate == holder && !seen[dimension] {
						complete = false
					}
				}
			}
			if complete && !seen[holder] {
				seen[holder] = true
				result = append(result, holder)
			}
		}
	}
	return result, nil
}

func (p *Plan) selector(input reflect.Value, fields []string) (xstate.Selectors, error) {
	order, err := stringSlice(input, p.orderIndex)
	if err != nil {
		return nil, err
	}
	limit, err := optionalInt(input, p.limitIndex)
	if err != nil {
		return nil, err
	}
	offset, err := optionalInt(input, p.offsetIndex)
	if err != nil {
		return nil, err
	}
	return xstate.Selectors{&xstate.NamedSelector{
		Name: p.view,
		Selector: xstate.Selector{
			Fields: append([]string(nil), fields...), OrderBy: strings.Join(order, ", "),
			Limit: limit, Offset: offset,
		},
	}}, nil
}

func (p *Plan) providers(input reflect.Value, selectors xstate.Selectors) ([]locator.Provider, error) {
	result := []locator.Provider{handlerprovider.Static(xhandler.SelectorsKey, selectors)}
	byKind := map[string]map[string]typedValue{}
	for _, item := range p.filters {
		values := byKind[item.location.Kind]
		if values == nil {
			values = map[string]typedValue{}
			byKind[item.location.Kind] = values
		}
		marker, marked := fieldValue(input, item.presenceIndex)
		marked = marked && len(item.presenceIndex) > 0 && marker.Kind() == reflect.Bool
		if marked && !marker.Bool() {
			continue
		}
		value, present, err := filterSourceValue(input, item.index, item.sourceType)
		if err != nil {
			return nil, fmt.Errorf("report filter %s: %w", item.name, err)
		}
		if !present {
			if marked && marker.Bool() {
				// Null is omitted, not a present value that activates a predicate.
				values[item.location.In] = typedValue{typeOf: item.sourceType, owns: true}
			}
			continue
		}
		values[item.location.In] = typedValue{typeOf: item.sourceType, value: value.Interface(), owns: true, found: true}
	}
	kinds := make([]string, 0, len(byKind))
	for kind := range byKind {
		kinds = append(kinds, kind)
	}
	sort.Strings(kinds)
	for _, kind := range kinds {
		result = append(result, newTypedValueProvider(kind, byKind[kind]))
	}
	return result, nil
}
