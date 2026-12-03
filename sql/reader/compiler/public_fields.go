package compiler

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/viant/datly/data"
	"github.com/viant/datly/output"
	dsql "github.com/viant/datly/sql"
	"github.com/viant/datly/tag"
	sqlxio "github.com/viant/sqlx/io"
)

func (b *planCompiler) compilePublicFields(views *viewSet, rootPath string) error {
	presentation, err := (output.Compiler{Lookup: b.input.TypeLookup}).Compile(output.CompileInput{Component: b.input.Component, Type: b.input.OutputType, DataField: rootPath})
	if err != nil {
		return err
	}
	visited := map[*data.View]bool{}
	var visit func(*data.View, string) error
	visit = func(view *data.View, path string) error {
		if view == nil || visited[view] {
			return nil
		}
		visited[view] = true
		rowType := views.rowTypes[view]
		for rowType != nil && (rowType.Kind() == reflect.Ptr || rowType.Kind() == reflect.Slice) {
			rowType = rowType.Elem()
		}
		names, err := presentation.SelectorFieldNames(rowType, path)
		if err != nil {
			return err
		}
		var typedColumns []*data.Column
		authoritative := b.input.Component != nil && b.input.Component.ReaderGraph != nil
		if authoritative {
			typedColumns, err = columnsFromType(rowType)
			if err != nil {
				return err
			}
		}
		columns := make(map[string][]*data.Column, len(view.Columns))
		for _, column := range view.Columns {
			if column == nil {
				continue
			}
			goName := column.Name
			if authoritative {
				layout, err := readerGraphColumnMatch(typedColumns, column)
				if err != nil {
					return err
				}
				if layout == nil {
					continue
				}
				goName = layout.Name
			}
			columns[goName] = append(columns[goName], column)
		}
		view.SelectorFieldsBound = names != nil
		for _, field := range names {
			matched := false
			for _, column := range columns[field.GoName] {
				matched = true
				source := selectorResultName(column, authoritative)
				alternatives, verified := selectorColumnAliases(rowType, field.Index, source)
				alias, aliasColumns := selectorSourceAlias(rowType, field.Index)
				view.SelectorFields = append(view.SelectorFields, data.SelectorField{GoName: field.GoName, PublicName: field.PublicName, Column: source, ColumnAliases: alternatives, VerifiedColumnAliases: verified, SourceAlias: alias, SourceAliasColumns: aliasColumns, Index: field.Index})
			}
			for _, relation := range view.Relations {
				if relation != nil && relation.Holder == field.GoName {
					matched = true
					view.SelectorFields = append(view.SelectorFields, data.SelectorField{GoName: field.GoName, PublicName: field.PublicName, Holder: true, Index: field.Index})
				}
			}

			if !matched && rowType != nil && len(field.Index) > 0 {
				metadata := sqlxio.ParseTag(rowType.FieldByIndex(field.Index).Tag)
				if metadata != nil && metadata.Transient && rowType.FieldByIndex(field.Index).Tag.Get("internal") != "true" {
					view.SelectorFields = append(view.SelectorFields, data.SelectorField{GoName: field.GoName, PublicName: field.PublicName, Index: field.Index, OutputOnly: true})
				}
			}
		}
		if err := compileContractSelectorFields(view, rowType, columns, authoritative); err != nil {
			return err
		}
		for _, relation := range view.Relations {
			if relation == nil || relation.Of == nil {
				continue
			}
			childPath := relation.Holder
			if path != "" && !relation.IsOutput() {
				childPath = path + "." + childPath
			}
			if err := visit(relation.Of.View, strings.Trim(childPath, ".")); err != nil {
				return err
			}
		}
		return nil
	}
	return visit(views.root, rootPath)
}

func selectorResultName(column *data.Column, authoritative bool) string {
	if authoritative || column.Column == "" {
		return column.Name
	}
	return column.Column
}

// Bind tagged fields even when the default output encoder omits them. Keep
// their storage identities separate from the ordinary SQL selector vocabulary.
func compileContractSelectorFields(view *data.View, row reflect.Type, columns map[string][]*data.Column, authoritative bool) error {
	if row == nil || row.Kind() != reflect.Struct {
		return nil
	}
	for _, field := range reflect.VisibleFields(row) {
		if !field.IsExported() || field.Tag.Get(tag.SelectorVisibility) != "contract" {
			continue
		}
		jsonName, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		matches := columns[field.Name]
		if jsonName != "-" || len(matches) != 1 {
			return fmt.Errorf("view %s field %s: selectorVisibility contract requires a stored field with json:\"-\"", view.Spec.Name, field.Name)
		}
		column := matches[0]
		source := selectorResultName(column, authoritative)
		aliases, _ := selectorColumnAliases(row, field.Index, source)
		storage := append([]string{field.Name, source, column.Column, column.Name, column.Output, field.Tag.Get(tag.SourceName)}, aliases...)
		names := dsql.ProjectionNames(storage)
		for _, mapping := range view.Spec.Columns {
			if mapping != nil && !mapping.NameInferred && names.Matches(mapping.Source) {
				storage = append(storage, mapping.Name)
			}
		}
		view.ContractSelectorFields = append(view.ContractSelectorFields, data.ContractSelectorField{GoName: field.Name, Column: source, Index: field.Index, StorageNames: storage})
	}
	return nil
}

// Only an explicit source tag preserves the legacy distinction between SQL
// selection and the requested public field mask. SQLX alternatives alone do not.
func selectorSourceAlias(rowType reflect.Type, index []int) (string, []string) {
	if rowType == nil || len(index) == 0 {
		return "", nil
	}
	field := rowType.FieldByIndex(index)
	alias := strings.TrimSpace(field.Tag.Get("source"))
	if alias == "" || field.Tag.Get("internal") == "true" {
		return "", nil
	}
	// Include hidden declarations in collision checks. A visible field cannot
	// acquire another field's identity merely because that field is excluded.
	for _, other := range reflect.VisibleFields(rowType) {
		if reflect.DeepEqual(other.Index, index) {
			continue
		}
		names := []string{other.Name, strings.Split(other.Tag.Get("json"), ",")[0], other.Tag.Get("source")}
		if metadata := sqlxio.ParseTag(other.Tag); metadata != nil {
			names = append(names, strings.Split(metadata.Column, "|")...)
		}
		// Use the same identifier equivalence as projection membership. A
		// quoted source must not bypass a plain hidden or duplicate identity.
		if dsql.ProjectionNames(names).Matches(alias) {
			return "", nil
		}
	}
	metadata := sqlxio.ParseTag(field.Tag)
	if metadata == nil || metadata.Transient {
		return "", nil
	}
	var verified []string
	for _, name := range strings.Split(metadata.Column, "|") {
		name = strings.TrimSpace(name)
		matched, err := sqlxio.NewMatcher(nil).Match(rowType, sqlxio.NamesToColumns([]string{name}))
		if name != "" && err == nil && len(matched) == 1 && reflect.DeepEqual(matched[0].FieldIndex(), index) {
			verified = append(verified, name)
		}
	}
	if len(verified) == 0 {
		return "", nil
	}
	return alias, verified
}

// Read alternatives from the actual output-visible field once, during compilation.
// They resolve the public field to a projected SQL result without changing its
// primary SQLX mapping or admitting the alternatives as public field names.
func selectorColumnAliases(rowType reflect.Type, index []int, primary string) ([]string, []string) {
	if rowType == nil || len(index) == 0 {
		return nil, nil
	}
	metadata := sqlxio.ParseTag(rowType.FieldByIndex(index).Tag)
	if metadata == nil {
		return nil, nil
	}
	seen := map[string]bool{primary: true}
	var result, verified []string
	for _, name := range strings.Split(metadata.Column, "|") {
		name = strings.TrimSpace(name)
		if name != "" && !seen[name] {
			seen[name] = true
			result = append(result, name)
			matched, err := sqlxio.NewMatcher(nil).Match(rowType, sqlxio.NamesToColumns([]string{name}))
			if err == nil && len(matched) == 1 && reflect.DeepEqual(matched[0].FieldIndex(), index) {
				verified = append(verified, name)
			}
		}
	}
	return result, verified
}
