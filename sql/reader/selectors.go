package reader

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"

	"github.com/viant/datly/data"
	"github.com/viant/datly/internal/sqlanalysis"
	"github.com/viant/datly/spec"
	dsql "github.com/viant/datly/sql"
	xhandler "github.com/viant/xdatly/handler"
	legacyresponse "github.com/viant/xdatly/handler/response"
	xresponse "github.com/viant/xdatly/response"
	xstate "github.com/viant/xdatly/state"
)

type invocationSelectors map[*data.View]*xstate.Selector

func resolveInvocationSelectors(ctx context.Context, session *Session, input reflect.Value, binder xhandler.Binder) (invocationSelectors, error) {
	if err := session.prepareSelectorPresentation(ctx); err != nil {
		return nil, err
	}
	result := invocationSelectors{}
	var companion reflect.Value
	if plan := session.Artifact.selectorCompanion; plan != nil {
		var err error
		companion, err = plan.Value(binder, input.Interface())
		if err != nil {
			return nil, err
		}
	}
	for index, binding := range session.Artifact.SelectorBindings {
		source := input
		if session.Artifact.companionSelectors[index] {
			source = companion
			if session.Artifact.selectorCompanion.RawPageField(binding.FieldIndex) {
				continue
			}
		}
		field, ok := selectorField(source, binding.FieldIndex)
		if !ok {
			continue
		}
		selector := result[binding.View]
		if selector == nil {
			selector = &xstate.Selector{}
			result[binding.View] = selector
		}
		if session.Artifact.selectorCompanion != nil && session.Artifact.selectorCompanion.DeferredNumeric() && binding.Property == spec.SelectorPropertyFields {
			// Validate only the final merged Fields; an explicit root selector can
			// replace this query list before its names acquire execution authority.
			selector.Fields = make([]string, field.Len())
			for i := range selector.Fields {
				selector.Fields[i] = field.Index(i).String()
			}
		} else if err := applySelectorBinding(selector, binding, field); err != nil {
			return nil, err
		}
		if session.outputAccessors != nil && session.outputAccessors.selectorOwner != nil &&
			binding.View == session.outputAccessors.selectorOwner.view && binding.Property == spec.SelectorPropertyFields && field.Len() > 0 {
			session.selectorOwned = true
		}
	}
	selectors, err := lookupSelectors(ctx, binder)
	if err != nil {
		return nil, err
	}
	rootOverride := false
	overrides := map[*data.View]bool{}
	for _, named := range selectors {
		if named == nil {
			continue
		}
		view, err := session.Artifact.ViewIndex.Resolve(named.Name)
		if err != nil {
			return nil, fmt.Errorf("query selector: %w", err)
		}
		result[view] = named.Selector.Clone()
		overrides[view] = true
		if session.Artifact.Root != nil && view == session.Artifact.Root.View {
			rootOverride = true
		}
		if session.outputAccessors != nil && session.outputAccessors.selectorOwner != nil && view == session.outputAccessors.selectorOwner.view {
			session.selectorOwned = false
		}
	}
	if len(result) == 0 && (session.Artifact.selectorCompanion == nil || !session.Artifact.selectorCompanion.HasPageSources()) {
		return nil, nil
	}
	for view, selector := range result {
		if session.Artifact.selectorCompanion != nil && session.Artifact.selectorCompanion.DeferredNumeric() {
			for _, name := range append(append([]string(nil), selector.Fields...), selector.Columns...) {
				if strings.TrimSpace(name) != "" {
					continue
				}
				cause := &dsql.UnknownProjectionColumnError{Column: name, RequestedColumn: name}
				if owned := session.selectorError(view, cause, session.selectorOwned); owned != nil {
					return nil, owned
				}
				return nil, invalidSelectorFieldCause(name, "empty field name", cause)
			}
		}
		selector.Fields = append([]string(nil), selector.Fields...)
		selector.Columns = append([]string(nil), selector.Columns...)
		var responseFields []string
		for kind, names := range [][]string{selector.Fields, selector.Columns} {
			if root := session.selectorOutputRoot; root != nil && kind == 0 {
				if view != session.Artifact.Root.View && len(names) > 0 {
					return nil, invalidSelectorField(strings.Join(names, ","), "converted output supports root Fields only")
				}
				for _, name := range names {
					field, exists, err := root.Resolve(name)
					if err != nil {
						if owned := session.selectorError(view, err, session.selectorOwned); owned != nil {
							return nil, owned
						}
						return nil, invalidSelectorFieldCause(name, "ambiguous public field", err)
					}
					if !exists {
						cause := &dsql.UnknownProjectionColumnError{Column: name, RequestedColumn: name}
						if owned := session.selectorError(view, cause, session.selectorOwned); owned != nil {
							return nil, owned
						}
						return nil, invalidSelectorFieldCause(name, "unknown public output field", cause)
					}
					session.publicOutputIndexes = append(session.publicOutputIndexes, field.Index)
				}
				continue
			}
			for i, name := range names {
				presentedName := session.presentedSelectorName(view, name)
				resolved, ambiguous := resolveSelectorField(view, presentedName)
				if kind == 0 && len(view.ContractSelectorFields) != 0 {
					field, restricted, conflict := session.contractSelectorField(view, name)
					ambiguous = ambiguous || conflict || (field != nil && resolved != nil)
					if field != nil && !ambiguous {
						// Output-only Fields affect the same stored row's mask.
						canonical := strings.TrimSpace(name)
						if effectiveFieldSelection(view, session.fieldSelection.forView(view)) != spec.FieldSelectionOutputOnly {
							canonical = field.Column
						}
						names[i] = canonical
						session.selectContractField(view, canonical, field.Index)
						continue
					}
					if restricted && resolved == nil && !ambiguous {
						cause := &dsql.UnknownProjectionColumnError{Column: name, RequestedColumn: name}
						if owned := session.selectorError(view, cause, session.selectorOwned); owned != nil {
							return nil, owned
						}
						return nil, invalidSelectorFieldCause(name, "unknown field in the declared source projection", cause)
					}
				}
				name = presentedName
				names[i] = name
				if ambiguous {
					failure := invalidSelectorField(name, "ambiguous public field").(*xresponse.Error)
					if owned := session.selectorError(view, failure.Cause, session.selectorOwned); owned != nil {
						return nil, owned
					}
					return nil, failure
				}

				// A later computed field can require the complete view. Retain
				// unresolved names until the view's read mode is known so the
				// same projection validation runs regardless of field order.
				if kind == 0 && resolved == nil {
					responseFields = append(responseFields, name)
				}

				if resolved != nil && resolved.OutputOnly && view.IsGroupable() {
					return nil, invalidSelectorField(name, "output-only selection is not supported for grouped views")
				}
				if kind == 0 && resolved != nil && resolved.OutputOnly && session.fieldSelection.invocation == spec.FieldSelectionQuery {
					if session.fieldSelection.computed == nil {
						session.fieldSelection.computed = make(map[*data.View]bool)
					}
					session.fieldSelection.computed[view] = true
				}
				if resolved != nil && (resolved.Holder || (dsql.ProjectionNames{resolved.PublicName, resolved.GoName}).Matches(name)) {
					// Keep the encoder-approved field identity after resolving a
					// public alias. Reusing that alias as raw SQL vocabulary can
					// collide with a hidden column (e.g. name -> DisplayName
					// alongside an internal NAME column).
					names[i] = resolved.GoName
				}
			}
		}
		if len(responseFields) > 0 && effectiveFieldSelection(view, session.fieldSelection.forView(view)) == spec.FieldSelectionOutputOnly {
			if planned := session.Artifact.ViewPlanFor(view); planned != nil && planned.responseMembership != nil {
				if _, projectionErr := planned.responseMembership.Columns(responseFields); projectionErr != nil {
					if owned := session.selectorError(view, projectionErr, session.selectorOwned); owned != nil {
						return nil, owned
					}
					return nil, invalidSelectorFieldCause(strings.Join(responseFields, ","), "unknown field in the declared source projection", projectionErr)
				}
			} else {
				if session.responseFields == nil {
					session.responseFields = map[*data.View]*dsql.ResponseFieldSelection{}
				}
				session.responseFields[view] = dsql.NewResponseFieldSelection(responseFields)
			}
		}
		if (len(selector.Fields) > 0 || len(selector.Columns) > 0) && view.Spec.Selector != nil && !view.Spec.Selector.AllowFields {
			failure := invalidSelectorField(strings.Join(selector.Fields, ","), "projection is not allowed").(*xresponse.Error)
			if owned := session.selectorError(view, failure.Cause, session.selectorOwned); owned != nil {
				return nil, owned
			}
			return nil, failure
		}
	}
	resolveNumeric := func() error {
		if plan := session.Artifact.selectorCompanion; plan != nil && plan.HasPageSources() {
			for _, parameter := range plan.PageParameters() {
				property := parameter.QuerySelector.Property
				if property == spec.SelectorPropertyPage {
					continue
				}
				view, err := session.Artifact.ViewIndex.Resolve(parameter.QuerySelector.View)
				if err != nil {
					return err
				}
				if overrides[view] {
					continue
				}
				value, err := plan.ResolvePageParameter(ctx, binder, input.Interface(), parameter)
				if err != nil {
					return err
				}
				selector := result[view]
				if selector == nil {
					selector = &xstate.Selector{}
					result[view] = selector
				}
				if property == spec.SelectorPropertyLimit {
					selector.Limit = value
				} else {
					selector.Offset = value
				}
			}
		}
		return nil
	}
	if plan := session.Artifact.selectorCompanion; plan != nil && (!plan.DeferredPage() || session.Artifact.staticProjection == nil) {
		if plan.DeferredNumeric() {
			root := session.Artifact.Root.View
			fields := viewProjection(root, result[root], session.fieldSelection.forView(root))
			if len(fields) > 0 && root.Spec.Source != nil {
				// Use the normal projection owner only when checked source analysis can
				// prove membership without evaluating a template. Uncertain membership
				// remains the builder's responsibility and never rejects a SQL shape here.
				if source, _, analysisErr := sqlanalysis.Checked(root.Spec.Source.SQL, nil); analysisErr == nil {
					_, projectionErr := (dsql.SelectorProjection{SQL: source, View: root}).Columns(fields)
					var unknown *dsql.UnknownProjectionColumnError
					if errors.As(projectionErr, &unknown) {
						if owned := session.selectorError(root, unknown, session.selectorOwned); owned != nil {
							return nil, owned
						}
						return nil, invalidSelectorFieldCause("Fields", "unknown field in the declared source projection", unknown)
					}
				}
			}
		}
		if err := resolveNumeric(); err != nil {
			return nil, err
		}
	}
	if plan := session.Artifact.selectorCompanion; plan != nil && plan.HasPageSources() && !plan.DeferredPage() {
		for _, parameter := range plan.PageParameters() {
			if parameter.QuerySelector.Property != spec.SelectorPropertyPage {
				continue
			}
			view, err := session.Artifact.ViewIndex.Resolve(parameter.QuerySelector.View)
			if err != nil {
				return nil, err
			}
			if overrides[view] {
				continue
			}
			selector := result[view]
			if selector == nil {
				selector = &xstate.Selector{}
				result[view] = selector
			}
			// Resolve Page even with an Offset: original Datly applies Page last.
			// A NoLimit policy suppresses the default window only; an explicit
			// positive client/source limit still gives Page execution authority.
			policy := view.Spec.Selector
			limit := selector.Limit
			if limit <= 0 && view.Spec.Source != nil && view.Spec.Source.Controls != nil && view.Spec.Source.Controls.Limit != nil {
				limit = *view.Spec.Source.Controls.Limit
			}
			if policy != nil && policy.NoLimit && limit <= 0 {
				continue
			}
			selector.Page, err = plan.ResolvePageParameter(ctx, binder, input.Interface(), parameter)
			if err != nil {
				return nil, err
			}
		}
	}
	if plan := session.Artifact.selectorCompanion; plan != nil && plan.DeferredPage() {
		root := session.Artifact.Root.View
		finalFields := viewProjection(root, result[root], session.fieldSelection.forView(root))
		if session.Artifact.staticProjection != nil {
			selection, err := session.Artifact.staticProjection.Select(finalFields)
			if err != nil {
				if owned := session.selectorError(root, err, session.selectorOwned); owned != nil {
					return nil, owned
				}
				return nil, invalidSelectorFieldCause("Fields", "unknown field in the declared source projection", err)
			}
			if err := resolveNumeric(); err != nil {
				return nil, err
			}
			session.staticSelection = selection
			session.staticFields = finalFields
		}
		if !rootOverride && plan.DeferredPage() {
			page, err := plan.ResolvePage(ctx, binder, input.Interface())
			if err != nil {
				session.selectorFailure = err
				return nil, err
			}
			selector := result[root]
			if selector == nil {
				selector = &xstate.Selector{}
				result[root] = selector
			}
			selector.Page = page
		}
	}
	if index := session.Artifact.ViewIndex; index != nil {
		for _, view := range index.explicitOffsetLimit {
			selector := result[view]
			if selector != nil && selector.Offset > 0 && selector.Limit == 0 && selector.Page == 0 {
				return nil, offsetWithoutLimit(view.Spec.Name)
			}
		}
	}
	return result, nil
}

var errOffsetWithoutLimit = errors.New("can't use offset without limit")

func offsetWithoutLimit(view string) error {
	const code = http.StatusBadRequest
	cause := fmt.Errorf("%w - view: %s", errOffsetWithoutLimit, strings.ToLower(view))
	payload := struct {
		legacyresponse.Status
		Data []any `json:"data"`
	}{
		Status: legacyresponse.Status{
			Status: "error", Message: cause.Error(),
			Errors: []legacyresponse.Error{{Code: code, Message: cause.Error()}},
		},
		Data: []any{},
	}
	return &xresponse.Error{Code: code, Payload: payload, Cause: cause}
}

func lookupSelectors(ctx context.Context, binder xhandler.Binder) (xstate.Selectors, error) {
	if binder == nil {
		return nil, nil
	}
	value, ok, err := binder.Lookup(ctx, xhandler.SelectorsKey)
	if err != nil || !ok || value == nil {
		return nil, err
	}
	selectors, ok := value.(xstate.Selectors)
	if !ok {
		return nil, fmt.Errorf("selector capability must be state.Selectors, got %T", value)
	}
	return selectors, nil
}

func (s invocationSelectors) forView(view *data.View) *xstate.Selector {
	if s == nil {
		return nil
	}
	return s[view]
}

func selectorField(input reflect.Value, index []int) (reflect.Value, bool) {
	if input.Kind() == reflect.Ptr {
		if input.IsNil() {
			return reflect.Value{}, false
		}
		input = input.Elem()
	}
	for _, fieldIndex := range index {
		for input.Kind() == reflect.Ptr {
			if input.IsNil() {
				return reflect.Value{}, false
			}
			input = input.Elem()
		}
		if input.Kind() != reflect.Struct || fieldIndex < 0 || fieldIndex >= input.NumField() {
			return reflect.Value{}, false
		}
		input = input.Field(fieldIndex)
	}
	for input.Kind() == reflect.Ptr {
		if input.IsNil() {
			return reflect.Value{}, false
		}
		input = input.Elem()
	}
	return input, input.IsValid()
}

func applySelectorBinding(selector *xstate.Selector, binding SelectorBindingPlan, value reflect.Value) error {
	switch binding.Property {
	case spec.SelectorPropertyFields:
		fields := make([]string, value.Len())
		for i := range fields {
			fields[i] = value.Index(i).String()
			// Original field selectors validate every supplied name. An empty
			// string is a valid list item but cannot name a projected column.
			if strings.TrimSpace(fields[i]) == "" {
				return invalidSelectorFieldCause(fields[i], "empty field name", &dsql.UnknownProjectionColumnError{Column: fields[i], RequestedColumn: fields[i]})
			}
		}
		selector.Fields = fields
	case spec.SelectorPropertyOrderBy:
		if value.Kind() == reflect.Slice {
			parts := make([]string, value.Len())
			for i := range parts {
				parts[i] = value.Index(i).String()
			}
			selector.OrderBy = strings.Join(parts, ",")
		} else {
			selector.OrderBy = value.String()
		}
	case spec.SelectorPropertyCriteria:
		selector.Criteria = value.String()
	case spec.SelectorPropertyOffset:
		selector.Offset = int(value.Int())
	case spec.SelectorPropertyLimit:
		selector.Limit = int(value.Int())
	case spec.SelectorPropertyPage:
		selector.Page = int(value.Int())
	default:
		return fmt.Errorf("unsupported query selector property %q", binding.Property)
	}
	return nil
}

func invalidSelectorField(name, reason string) error {
	return invalidSelectorFieldCause(name, reason, nil)
}
func invalidSelectorFieldCause(name, reason string, cause error) error {
	message := fmt.Sprintf("Fields %q: %s", name, reason)
	if cause == nil {
		cause = fmt.Errorf("%s", message)
	}
	return &xresponse.Error{Code: 400, Payload: xresponse.Status{Status: "error", Message: message}, Cause: cause}
}

// resolveSelectorField is shared by scalar selectors and trusted relation-only
// selection so public/Go/SQL identities retain one ambiguity policy.
func resolveSelectorField(view *data.View, name string) (*data.SelectorField, bool) {
	var resolved *data.SelectorField
	for at := range view.SelectorFields {
		field := &view.SelectorFields[at]
		if !(dsql.ProjectionNames{field.PublicName, field.GoName, field.Column}).Matches(name) {
			continue
		}
		if resolved != nil && resolved.GoName != field.GoName {
			return nil, true
		}
		resolved = field
	}
	return resolved, false
}
