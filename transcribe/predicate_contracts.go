package transcribe

import (
	"fmt"
	"github.com/viant/datly/exec"
	"reflect"
	"strings"

	readerpredicate "github.com/viant/datly/runtime/predicate/velty"
	"github.com/viant/datly/spec"
	"github.com/viant/datly/typecatalog"
	"github.com/viant/x/shape"
	xpredicate "github.com/viant/xdatly/predicate"
)

// compilePredicateContracts validates generation-time package authority. Source
// contracts may precede generated inputs; executable materialization still
// requires the real compiled handlers through the strict runtime compiler.
func compilePredicateContracts(component *spec.Component, catalog *typecatalog.Catalog, context *typecatalog.ResolutionContext) error {
	if component == nil {
		return nil
	}
	references, err := readerpredicate.References(component, context)
	if err != nil {
		return err
	}
	type accepted struct{ handler, variadic, boundary bool }
	handlers := make(map[string]accepted, len(references))
	if len(references) != 0 {
		if catalog == nil {
			return fmt.Errorf("compile predicate: type authority is required")
		}
		resolver, err := typecatalog.NewResolver(catalog, typecatalog.PackageAuthority, context)
		if err != nil {
			return err
		}
		for _, name := range references {
			descriptor, found, err := catalog.Resolve(typecatalog.PackageAuthority, name)
			if err != nil {
				return fmt.Errorf("compile predicate %q: %w", name, err)
			}
			if !found || descriptor == nil {
				return fmt.Errorf("compile predicate: handler predicate type %q was not found; add it to a linked package, run datly link sync and rebuild the binary", name)
			}
			if descriptor.Type == nil && (descriptor.SynteticType == nil || descriptor.SynteticType.TypeSpec == nil) {
				return fmt.Errorf("compile predicate: handler predicate type %q has no source declaration authority", name)
			}
			implements, err := shape.New(descriptor, resolver.Descriptor).Implements(reflect.TypeFor[xpredicate.Handler](), true)
			if err != nil {
				return fmt.Errorf("compile predicate: inspect handler predicate %q: %w", name, err)
			}
			variadic, err := shape.New(descriptor, resolver.Descriptor).Implements(reflect.TypeFor[xpredicate.VariadicHandler](), true)
			if err != nil {
				return err
			}
			boundary, err := shape.New(descriptor, resolver.Descriptor).Implements(reflect.TypeFor[exec.WarmupBoundaryPredicate](), true)
			if err != nil {
				return err
			}
			handlers[name] = accepted{handler: implements, variadic: variadic, boundary: boundary}
		}
	}
	if err := (readerpredicate.DefinitionCompiler{Context: context}).Compile(component); err != nil {
		return err
	}
	for _, parameter := range component.Parameters {
		if parameter == nil {
			continue
		}
		for _, definition := range parameter.Predicates {
			if definition == nil || len(definition.Args) == 0 {
				continue
			}
			name := definition.Args[0]
			types, found := handlers[name]
			if !found || !strings.EqualFold(definition.Name, "handler") {
				continue
			}
			if definition.Boundary {
				if !types.boundary {
					return fmt.Errorf("compile predicate: handler predicate type %q does not implement exec.WarmupBoundaryPredicate", name)
				}
				continue
			}
			if !types.handler && !types.variadic {
				return fmt.Errorf("compile predicate: handler predicate type %q does not implement predicate.Handler", name)
			}
			if !types.variadic && (len(definition.Args) > 1 || len(definition.HandlerArgs) > 0) {
				return fmt.Errorf("handler predicate %q requires predicate.VariadicHandler to accept arguments", definition.Args[0])
			}
		}
	}
	return nil
}
