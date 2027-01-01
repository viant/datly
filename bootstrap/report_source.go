package bootstrap

import (
	"github.com/viant/bindly/resource"
	"github.com/viant/datly/data"
	"github.com/viant/datly/spec"
	readercompiler "github.com/viant/datly/sql/reader/compiler"
	"github.com/viant/datly/typecatalog"
	"github.com/viant/x"
	"reflect"
	"strings"
)

// ReportSourceComponent returns detached projection metadata for report
// derivation. Relation tags are resolved by the reader compiler, not necessarily
// present in the authored spec. This snapshot does not replace execution plans.
func (a *Artifact) ReportSourceComponent() *spec.Component {
	if a == nil || a.Component == nil {
		return nil
	}
	if a.reportSource != nil {
		return a.reportSource.Clone()
	}
	result := a.Component.Clone()
	if result.RootView == nil || a.Reader == nil || a.Reader.Root == nil {
		return result
	}
	return reportComponentWithView(result, a.Reader.Root.View)
}

func reportComponentWithView(result *spec.Component, root *data.View) *spec.Component {
	result.RootView.Source = root.Spec.Source.Clone()
	// Reflected tags own the generated reader's dimension/measure role, including
	// explicit false. Preserve the same roles for static and dynamic facades.
	for _, column := range result.RootView.Columns {
		if column == nil {
			continue
		}
		for _, typed := range root.Columns {
			if typed != nil && (strings.EqualFold(column.Name, typed.Name) || column.Source != "" && strings.EqualFold(column.Source, typed.Column)) {
				groupable := typed.Groupable
				column.Groupable = &groupable
				break
			}
		}
	}
	result.RootView.Relations = readerReportRelations(root)
	return result
}

func readerReportRelations(root *data.View) []*spec.Relation {
	var relations []*spec.Relation
	for _, relation := range root.Relations {
		if relation.IsOutput() {
			continue
		}
		projected := &spec.Relation{
			Name: relation.Name, Kind: relation.Kind, Holder: relation.Holder,
			Cardinality: relation.Cardinality, View: relation.Of.View.Spec.Clone(),
		}
		for i, parent := range relation.On {
			child := relation.Of.On[i]
			projected.On = append(projected.On, &spec.RelationLink{
				ParentNamespace: parent.Namespace, ParentColumn: parent.OutputColumn(),
				ChildNamespace: child.Namespace, ChildColumn: child.OutputColumn(),
			})
		}
		relations = append(relations, projected)
	}
	return relations
}

func (c *artifactCompiler) compileHandlerReportSource(component *spec.Component) (*spec.Component, error) {
	// Resolve output declarations only on the detached report snapshot. The
	// handler's component, output binding and execution ownership stay untouched.
	source, err := (ContractResolver{Component: component, OutputType: linkedContractType(c.input.OutputType)}).Resolve()
	if err != nil {
		return nil, err
	}
	if source.RootView == nil {
		return source, nil
	}
	if err = c.compileOutputColumns(source); err != nil {
		return nil, err
	}
	view, err := readercompiler.CompileViewMetadata(readercompiler.Input{
		Component: source, OutputType: c.input.OutputType, DirectViewField: c.input.DirectViewField,
		Const: c.input.Const, Resources: c.input.Resources,
	})
	if err != nil {
		return nil, err
	}
	return reportComponentWithView(source, view), nil
}

// ResolveReportSource resolves typed view and relation metadata without
// compiling executable SQL templates, codecs, collectors, or opening a DB.
// It is shared by authoring-time facade emission and runtime derivation.
func ResolveReportSource(component *spec.Component, output reflect.Type, resources *resource.Store) (*spec.Component, error) {
	return ResolveReportSourceWithContracts(component, nil, output, resources)
}

// ResolveReportSourceWithContracts preserves canonical input and output authority
// when resolving detached report metadata for a reader with selector companions.
func ResolveReportSourceWithContracts(component *spec.Component, input, output reflect.Type, resources *resource.Store) (*spec.Component, error) {
	return resolveReportSourceContracts(component, input, output, resources, ContractResolver{Component: component, InputType: linkedContractType(input), OutputType: linkedContractType(output)})
}

// ResolveReportSourceFromDeclarations retains prospective canonical identity in
// authoring. The supplied reflected shapes remain metadata materializations.
func ResolveReportSourceFromDeclarations(component *spec.Component, input, output reflect.Type, resources *resource.Store, inputContract, outputContract *x.Type, types *typecatalog.Resolver) (*spec.Component, error) {
	return resolveReportSourceContracts(component, input, output, resources, ContractResolver{Component: component, InputType: inputContract, OutputType: outputContract, Types: types})
}

func resolveReportSourceContracts(component *spec.Component, input, output reflect.Type, resources *resource.Store, resolver ContractResolver) (*spec.Component, error) {
	compiler := &artifactCompiler{input: ArtifactInput{Component: component, InputType: input, OutputType: output, Resources: resources}}
	source, err := resolver.Resolve()
	if err != nil {
		return nil, err
	}
	if source.RootView == nil {
		return source, nil
	}
	if err := compiler.compileOutputColumns(source); err != nil {
		return nil, err
	}
	view, err := readercompiler.CompileViewMetadata(readercompiler.Input{Component: source, OutputType: output, Resources: resources})
	if err != nil {
		return nil, err
	}
	return reportComponentWithView(source, view), nil
}
