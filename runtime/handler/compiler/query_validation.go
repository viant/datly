package compiler

import (
	"context"
	"fmt"
	"net/http"
	"reflect"

	"github.com/viant/bindly"
	bindinput "github.com/viant/bindly/input"
	"github.com/viant/bindly/locator"
	"github.com/viant/bindly/xform/conv"
	xshape "github.com/viant/x/shape"
)

// An input type can declare validation for a named scalar int query field.
// The method runs while compiling the binding plan. The returned validator
// checks raw query text before conversion and must be safe for concurrent use.
// A nil validator leaves the field on the ordinary binding path.
type integerQueryValidation interface {
	DatlyIntegerQueryValidator(field string) (validate func(context.Context, string) error, message string)
}

func applyIntegerQueryValidation(inputType reflect.Type, bindings []bindly.BindingSpec) error {
	if !reflect.PointerTo(inputType).Implements(reflect.TypeFor[integerQueryValidation]()) {
		return nil
	}
	owner := reflect.New(inputType).Interface().(integerQueryValidation)
	for i := range bindings {
		binding := &bindings[i]
		if binding.Location.Kind != "query" {
			continue
		}
		validate, message := owner.DatlyIntegerQueryValidator(binding.Path)
		if validate == nil {
			continue
		}
		field, err := xshape.Linked(inputType).StructField(binding.Path)
		if err != nil {
			return err
		}
		if field.Type != reflect.TypeFor[int]() || binding.Location.In == "" ||
			binding.PresenceOnly || binding.Transformer != nil || binding.SourceType != nil || message == "" {
			return fmt.Errorf("integer query validation for %s requires a named int query without a codec and a public error message", binding.Path)
		}
		binding.SourceType = reflect.TypeFor[any]()
		binding.Transformer = &integerQueryValidator{validate: validate}
		binding.ErrorCode = http.StatusBadRequest
		binding.ErrorMessage = message
	}
	return nil
}

type integerQueryValidator struct {
	validate func(context.Context, string) error
}

func (t *integerQueryValidator) WireSourceType() reflect.Type { return reflect.TypeFor[int]() }

func (t *integerQueryValidator) Transform(ctx context.Context, _ locator.Resolver, value any) (any, error) {
	// Bindly yields raw occurrences for an any source. Keep the scalar query
	// behavior of using the first occurrence and interpreting a lone empty
	// occurrence that survives the route's query policy as a present zero.
	if occurrences, ok := value.([]string); ok && len(occurrences) > 0 {
		if len(occurrences) == 1 && occurrences[0] == "" {
			return 0, nil
		}
		value = occurrences[0]
	}
	if raw, ok := value.(string); ok {
		if err := t.validate(ctx, raw); err != nil {
			return nil, &bindinput.Error{Cause: err}
		}
	}
	converted, err := (conv.ValueConverter{}).Convert(value, reflect.TypeFor[int]())
	if err != nil {
		return nil, &bindinput.Error{Cause: err}
	}
	return converted, nil
}
