package http

import (
	"context"
	"encoding"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strconv"
	"strings"

	"github.com/viant/bindly"
	bindinput "github.com/viant/bindly/input"
	dexec "github.com/viant/datly/exec"
	"github.com/viant/datly/internal/inputvisibility"
	"github.com/viant/tagly/format/text"
	"github.com/viant/x/shape"
)

func (h *Handler) bodyTypeMismatchMessage(ctx context.Context, target dexec.ComponentTarget, effective *dexec.EffectiveContract, status int, cause error) string {
	// Only native failures of the route's own named JSON body binding qualify.
	owner, ok := cause.(*bindly.BindingError)
	if status != http.StatusBadRequest || effective == nil || !ok || owner == nil ||
		owner.Kind != "body" || owner.In == "" || owner.Message != "" || (owner.Code != 0 && owner.Code != status) {
		return ""
	}
	inputErr, ok := owner.Unwrap().(*bindinput.Error)
	if !ok || inputErr == nil || (inputErr.Code != 0 && inputErr.Code != status) {
		return ""
	}
	mismatch, ok := inputErr.Cause.(*json.UnmarshalTypeError)
	if !ok || mismatch == nil || mismatch.Offset <= 0 {
		return ""
	}
	switch mismatch.Value {
	case "string", "number", "bool", "object", "array":
	default:
		// The decoder can include a submitted numeric literal in an overflow
		// error. A simple expected-type message would also misdescribe it.
		return ""
	}
	// A caller-specific body representation can decode each row separately,
	// leaving only the member name in the native error.
	member, rowIndex, index := mismatch.Field, "", -1
	if prefix, suffix, indexed := strings.Cut(member, "."); indexed {
		position, err := strconv.Atoi(prefix)
		if err != nil || position < 0 {
			return ""
		}
		member, rowIndex, index = suffix, strconv.Itoa(position), position
	}
	if member == "" || strings.Contains(member, ".") {
		return ""
	}

	entry, err := h.runtime.LoadComponent(ctx, target.Component)
	if err != nil || entry == nil || entry.Input == nil {
		return ""
	}
	input, ok := entry.Input.ForRoute(target.Route)
	if !ok {
		return ""
	}
	fields := input.Fields()
	if effective.InputRepresentation != nil {
		fields, err = input.MetadataRepresentation(effective.InputRepresentation, fields)
	} else if effective.Input != nil && effective.Input != input.Type() {
		fields, err = input.MetadataFields(effective.Input, fields)
	}
	if err != nil {
		return ""
	}
	for _, field := range fields {
		if field.Path() != owner.Path {
			continue
		}
		binding := field.Binding()
		hidden, err := field.Internal()
		if err != nil || hidden || binding.Name != owner.Name || binding.Location.Kind != "body" ||
			binding.Location.In != owner.In || binding.Transformer != nil || field.SourceType() != field.DestinationType() {
			return ""
		}
		name, expected := publicBodyMemberType(field.DestinationType(), field.Representation(), index, member, mismatch.Type)
		if expected != "" {
			return fmt.Sprintf("failed to unmarshal %s[%s].%s, expected %s", binding.Location.In, rowIndex, name, expected)
		}
	}
	return ""
}

func publicBodyMemberType(body reflect.Type, metadata *shape.Representation, index int, member string, decodedType reflect.Type) (name, expected string) {
	collection := (shape.Runtime{}).Indirect(body)
	if collection == nil || (collection.Kind() != reflect.Slice && collection.Kind() != reflect.Array) ||
		(collection.Kind() == reflect.Array && index >= collection.Len()) || ownsJSONInput(collection) {
		return "", ""
	}
	row := (shape.Runtime{}).Indirect(collection.Elem())
	if row.Kind() != reflect.Struct || ownsJSONInput(row) {
		return "", ""
	}
	for metadata != nil && metadata.Original().Kind() == reflect.Pointer {
		metadata = metadata.Elem()
	}
	var fields []shape.JSONField
	var err error
	if metadata != nil {
		metadata = metadata.Elem()
		if metadata == nil || (shape.Runtime{}).Indirect(metadata.Original()) != row {
			return "", ""
		}
		fields, err = metadata.JSONFields()
	} else {
		fields, err = shape.Linked(row).JSONFields()
	}
	if err != nil {
		return "", ""
	}
	var selected *shape.JSONField
	for i := range fields {
		field := &fields[i]
		if member != field.Name && member != field.Field.Name {
			continue
		}
		if selected != nil || field.Quoted || inputvisibility.InternalRepresentation(row, field.Field.Index, metadata) {
			return "", ""
		}
		selected = field
	}
	if selected == nil {
		return "", ""
	}
	typ := (shape.Runtime{}).Indirect(selected.Field.ReflectedType)
	if typ != decodedType || ownsJSONInput(typ) {
		return "", ""
	}
	name = selected.Name
	if tag, _, _ := strings.Cut(selected.Field.Tag.Get("json"), ","); tag == "" {
		name = text.FormatName(name, "lc")
	}
	return name, jsonInputTypeName(typ)
}

func ownsJSONInput(typ reflect.Type) bool {
	pointer := reflect.PointerTo(typ)
	return pointer.Implements(reflect.TypeFor[json.Unmarshaler]()) || pointer.Implements(reflect.TypeFor[encoding.TextUnmarshaler]())
}

func jsonInputTypeName(typ reflect.Type) string {
	switch typ.Kind() {
	case reflect.Bool:
		return "boolean"
	case reflect.String:
		return "string"
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return "integer"
	case reflect.Float32, reflect.Float64:
		return "number"
	case reflect.Array, reflect.Slice:
		if typ.Elem().Kind() != reflect.Uint8 {
			return "array"
		}
	}
	return ""
}
