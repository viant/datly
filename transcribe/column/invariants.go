package column

import (
	"fmt"
	"io/fs"
	"reflect"
	"strings"

	"github.com/viant/datly/internal/sqlanalysis"
	"github.com/viant/datly/spec"
	dsql "github.com/viant/datly/sql"
	"github.com/viant/datly/tag"
	"github.com/viant/datly/typecatalog"
)

// ValidateProjectionAnnotations checks authored projection annotations. The
// compiler retains its closed-projection policy here; discovery validates actual
// SQL results separately using resolved vendor identities.
func ValidateProjectionAnnotations(view *spec.View, projected []string) error {
	return validateAnnotations(view, projected, nil)
}

// validateResultAnnotations applies SQL-result authority separately from the
// compiler's authored outer projection and its closed-projection guards.
func validateResultAnnotations(view *spec.View, projected []string, identities resultSourceIdentity) error {
	return validateAnnotations(view, projected, identities)
}

func validateAnnotations(view *spec.View, projected []string, identities resultSourceIdentity) error {
	if view == nil {
		return nil
	}
	for _, column := range view.Columns {
		if column == nil {
			continue
		}
		value, annotated := reflect.StructTag(column.Tag).Lookup(tag.InvariantName)
		label := "invariant"
		if annotated {
			if _, err := tag.ParseInvariant(value); err != nil {
				return err
			}
		} else if column.DeleteMarker {
			label = "delete_marker"
		} else if column.ConcurrencyToken {
			label = "concurrency_token"
		} else if column.ExplicitType {
			if computedMapColumn(view, column) {
				continue
			}
			label = "CAST"
		} else {
			continue
		}
		matches := 0
		for _, output := range projected {
			name := normalizedName(output)
			if identities != nil {
				if name == normalizedName(identities[column]) {
					matches++
				}
			} else if (!column.NameInferred && name == normalizedName(column.Name)) || (column.Source != "" && name == normalizedName(column.Source)) {
				matches++
			}
		}
		if matches == 0 {
			return fmt.Errorf("%s target %s.%s is absent from the SQL projection", label, view.Namespace, column.Name)
		}
		if matches > 1 {
			return fmt.Errorf("%s target %s.%s matches multiple projected columns", label, view.Namespace, column.Name)
		}
	}
	return nil
}

// ValidateSourceProjections checks a representative SQL projection without a
// database. An unresolved wildcard needs discovery; authored annotations are
// not evidence of outputs. Conditional result shapes are the author's contract.
// An optional resolver validates input member paths using source or linked types.
func (r *Refiner) ValidateSourceProjections(component *spec.Component, resources fs.FS, resolvers ...*typecatalog.Resolver) error {
	if component == nil {
		return fmt.Errorf("transcribe column: component is required")
	}
	visited := map[*spec.View]bool{}
	var resolver *typecatalog.Resolver
	if len(resolvers) != 0 {
		resolver = resolvers[0]
	}
	inputs := newAnalysisInputs(component, resolver)
	var validate func(*spec.View) error
	validate = func(view *spec.View) error {
		if view == nil || visited[view] {
			return nil
		}
		visited[view] = true
		annotated := false
		for _, column := range view.Columns {
			if column != nil {
				if _, ok := reflect.StructTag(column.Tag).Lookup(tag.InvariantName); ok || column.ExplicitType || column.DeleteMarker || column.ConcurrencyToken {
					annotated = true
					break
				}
			}
		}
		if annotated && view.Source != nil {
			source := view.Source.Clone()
			if err := dsql.ResolveSource(view.Name, source, resources); err != nil {
				return err
			}
			SQL := strings.TrimSpace(source.SQL)
			if SQL == "" && source.Table != "" {
				SQL = "SELECT * FROM " + source.Table
			}
			if SQL != "" {
				representative, err := sqlanalysis.RepresentativeSQL(SQL, inputs.validate)
				if err != nil {
					return fmt.Errorf("static projection for view %s: %w", view.Namespace, err)
				}
				if strings.TrimSpace(representative) == "" {
					return fmt.Errorf("conditional projection for view %s has no SELECT alternative", view.Namespace)
				}
				analysis, parsed, parseErr := sqlanalysis.Parse(representative, inputs.validate)
				// Template analysis errors return no safe SQL. Plain dialect SQL
				// may still have a readable SELECT list without table lineage.
				if parseErr != nil && analysis == "" {
					return fmt.Errorf("static projection for view %s: %w", view.Namespace, parseErr)
				}
				columns, err := (dsql.SelectorProjection{SQL: analysis}).Columns(nil)
				if err != nil {
					return fmt.Errorf("invariant projection for view %s requires column discovery: %w", view.Namespace, err)
				}
				names := make([]string, 0, len(columns))
				for _, column := range columns {
					names = append(names, column.OutputName())
				}
				table := source.Table
				if table == "" && parseErr == nil {
					table = directSourceTableFromQuery(parsed)
				}
				lineage := &projectionLineage{}
				if strings.TrimSpace(table) != "" {
					if parseErr != nil {
						return fmt.Errorf("parse table projection lineage: %w", parseErr)
					}
					lineage, err = (projectionLineageResolver{table: table}).query(parsed)
					if err != nil {
						return err
					}
				}
				resultView := sqlResultView(view)
				identities, err := lineage.resolveResultSources(resultView.Columns)
				if err != nil {
					return err
				}
				if err := validateResultAnnotations(resultView, names, identities); err != nil {
					return err
				}
			}
		}
		for _, relation := range view.Relations {
			if relation != nil {
				if err := validate(relation.View); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := validate(component.RootView); err != nil {
		return err
	}
	for _, view := range component.Views {
		if err := validate(view); err != nil {
			return err
		}
	}
	return nil
}
