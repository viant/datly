package registry

import (
	"github.com/viant/datly/constant"
	docs "github.com/viant/datly/documentation"
	"github.com/viant/datly/internal/inputvisibility"
	"github.com/viant/datly/spec"
	xshape "github.com/viant/x/shape"
	"reflect"
)

// WithDocumentation clones metadata only. The canonical immutable Bindly plans
// and value projection remain the same, without invoking or rewriting binding.
func (c *InputContract) WithDocumentation(snapshot *docs.Snapshot) *InputContract {
	return c.WithMetadata(snapshot, c.Constants())
}

// Constants returns the immutable instance and component defaults prepared at bootstrap.
func (c *InputContract) Constants() *constant.Values {
	if c == nil {
		return nil
	}
	return c.constants
}

// WithMetadata binds the compiled values and documentation to the same input generation.
func (c *InputContract) WithMetadata(snapshot *docs.Snapshot, values *constant.Values) *InputContract {
	if c == nil {
		return nil
	}
	copy := *c
	copy.constants = values
	copy.routes = make(map[string]*RouteInputContract, len(c.routes))
	for key, route := range c.routes {
		item := *route
		item.contract = &copy
		item.fields = append([]InputField(nil), route.fields...)
		for i := range item.fields {
			item.fields[i].documentation = snapshot
		}
		copy.routes[key] = &item
	}
	return &copy
}
func (f InputField) Documentation() *docs.Snapshot { return f.documentation }
func (f InputField) Origin() spec.RouteRef         { return f.origin }
func (f InputField) StructField() (reflect.StructField, error) {
	if f.metadataField != nil {
		field := *f.metadataField
		field.Index = append([]int(nil), field.Index...)
		return field, nil
	}
	return xshape.Linked(f.owner).StructField(f.path)
}

// Internal reports public-metadata visibility using the field's retained owner.
// It does not affect request binding or authorization.
func (f InputField) Internal() (bool, error) {
	field, err := f.StructField()
	if err != nil {
		return false, err
	}
	return inputvisibility.InternalRepresentation(f.owner, field.Index, f.ownerRepresentation), nil
}
