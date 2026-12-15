package provider

import (
	"context"
	"reflect"

	"github.com/viant/bindly/locator"
	rhandler "github.com/viant/datly/runtime/handler"
)

// Capabilities adapts present invocation capabilities to canonical Bindly
// providers. Absent values are omitted so parent-scope defaults remain visible.
func Capabilities(capabilities rhandler.InvocationCapabilities) []locator.Provider {
	result := make([]locator.Provider, 0, 5)
	if hasValue(capabilities.Differ) {
		result = append(result, Static(rhandler.DifferCapabilityKey, capabilities.Differ))
	}
	if hasValue(capabilities.Logger) {
		result = append(result, Static(rhandler.LoggerCapabilityKey, capabilities.Logger))
	}
	if hasValue(capabilities.Validator) {
		result = append(result, Static(rhandler.ValidatorCapabilityKey, capabilities.Validator))
	}
	if bus := capabilities.MessageBus; hasValue(bus) {
		result = append(result, Named(string(rhandler.MessageBusCapabilityKey), func(_ context.Context, _ reflect.Type, name string) (any, bool, error) {
			if name == "" {
				return bus, true, nil
			}
			resolver, ok := bus.(interface {
				Destination(string) (rhandler.MessageBusService, bool)
			})
			if !ok {
				return nil, false, nil
			}
			destination, found := resolver.Destination(name)
			return destination, found && hasValue(destination), nil
		}))
	}
	if hasValue(capabilities.Connector) {
		result = append(result, Static(rhandler.ConnectorCapabilityKey, capabilities.Connector))
	}
	return result
}
