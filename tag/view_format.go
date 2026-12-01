package tag

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/viant/datly/spec"
)

// Value formats view metadata using the same grammar accepted by ParseView.
func (v View) Value() (string, error) {
	if err := v.ExecutionOptions.Validate(); err != nil {
		return "", err
	}
	if v.BatchConcurrency < 0 {
		return "", fmt.Errorf("view option batchConcurrency must be a non-negative integer")
	}
	if v.MutationPredicateGroup != nil && *v.MutationPredicateGroup < 0 {
		return "", fmt.Errorf("mutationPredicate must be a non-negative group")
	}
	if v.NestedNullPolicy != "" && v.NestedNullPolicy != "initial-validation" {
		return "", fmt.Errorf("nestedNullPolicy must be initial-validation")
	}
	if v.RootNullPolicy != "" && v.RootNullPolicy != "initial-validation" {
		return "", fmt.Errorf("rootNullPolicy must be initial-validation")
	}
	if v.OnDeleteNotFound != "" && v.OnDeleteNotFound != "error" && v.OnDeleteNotFound != "ignore" {
		return "", fmt.Errorf("onDeleteNotFound must be error or ignore")
	}
	if v.QueueContract != "" && v.QueueContract != "source-row" && v.QueueContract != "source-slice" {
		return "", fmt.Errorf("queueContract requires source-row or source-slice")
	}
	if v.WriterActionPolicy != "" && v.WriterActionPolicy != "insert-delete" && v.WriterActionPolicy != "update" {
		return "", fmt.Errorf("writerActionPolicy must be insert-delete or update")
	}
	if v.WriterIdentityPolicy != "" && v.WriterIdentityPolicy != "assigned-update" {
		return "", fmt.Errorf("writerIdentity must be assigned-update")
	}
	var values []string
	if name := strings.TrimSpace(v.Name); name != "" {
		if err := validateTagToken("view name", name); err != nil {
			return "", err
		}
		values = append(values, name)
	}
	appendPair := func(name, value string) error {
		value = strings.TrimSpace(value)
		if value == "" {
			return nil
		}
		if name == "table" {
			if strings.ContainsAny(value, "\n\r") {
				return fmt.Errorf("view table contains an unsupported delimiter")
			}
		} else {
			if err := validateTagToken("view "+name, value); err != nil {
				return err
			}
		}
		values = append(values, name+"="+encodeScalarValue(value))
		return nil
	}
	for _, item := range []struct{ name, value string }{
		{"rootNullPolicy", v.RootNullPolicy}, {"nestedNullPolicy", v.NestedNullPolicy}, {"writerIdentity", v.WriterIdentityPolicy}, {"writerActionPolicy", v.WriterActionPolicy}, {"queueContract", v.QueueContract}, {"onDeleteNotFound", v.OnDeleteNotFound}, {"type", v.TypeName}, {"dest", v.Dest}, {"entityHooks", v.EntityHooks}, {"rowLock", v.RowLock}, {"rowLockOrder", v.RowLockOrder}, {"uri", v.URI}, {"connector", v.Connector}, {"table", v.Table},

		{"cache", v.Cache}, {"cacheWarmup", v.CacheWarmup},
		{"orderBy", v.OrderBy}, {"match", v.Match},
	} {
		if err := appendPair(item.name, item.value); err != nil {
			return "", err
		}
	}
	if v.InlineWarmups != nil {
		raw, err := json.Marshal(v.InlineWarmups)
		if err != nil {
			return "", err
		}
		values = append(values, "inlineWarmups="+base64.RawURLEncoding.EncodeToString(raw))
	}
	if v.Reconciliation != nil {
		raw, err := json.Marshal(v.Reconciliation)
		if err != nil {
			return "", err
		}
		if _, err = spec.ParseReconciliation(string(raw)); err != nil {
			return "", err
		}
		values = append(values, "finiteReconciliation="+base64.RawURLEncoding.EncodeToString(raw))
	}
	if v.Limit != nil {
		values = append(values, "limit="+strconv.Itoa(*v.Limit))
	}
	if v.Offset != nil {
		values = append(values, "offset="+strconv.Itoa(*v.Offset))
	}
	if options := v.ExecutionOptions; options != nil && options.MySQL != nil && options.MySQL.ConditionFanoutFilter != nil {
		values = append(values, "mysqlConditionFanoutFilter=false")
	}
	if v.Batch > 0 {
		values = append(values, "batch="+strconv.Itoa(v.Batch))
	}
	if v.BatchConcurrency > 0 {
		values = append(values, "batchConcurrency="+strconv.Itoa(v.BatchConcurrency))
	}
	if v.InsertValidationPresence {
		values = append(values, "insertValidationPresence=true")
	}
	if v.PublishParent {
		values = append(values, "publishParent=true")
	}
	if v.MutationPredicateGroup != nil {
		values = append(values, "mutationPredicate="+strconv.Itoa(*v.MutationPredicateGroup))
	}
	if v.Auxiliary {
		values = append(values, "auxiliary=true")
	}
	if v.RelationalConcurrency > 0 {
		values = append(values, "relationalConcurrency="+strconv.Itoa(v.RelationalConcurrency))
	}
	if v.AllowNulls != nil {
		values = append(values, "allowNulls="+strconv.FormatBool(*v.AllowNulls))
	}
	if v.Groupable != nil {
		values = append(values, "groupable="+strconv.FormatBool(*v.Groupable))
	}
	if v.Partitioning != nil {
		if err := appendPair("partitioner", v.Partitioning.Type); err != nil {
			return "", err
		}
		if v.Partitioning.Concurrency > 0 {
			values = append(values, "concurrency="+strconv.Itoa(v.Partitioning.Concurrency))
		}
	}
	if v.Selector != nil {
		if err := v.Selector.FieldSelection.Validate(); err != nil {
			return "", err
		}
		if err := appendPair("selectorFieldSelection", string(v.Selector.FieldSelection)); err != nil {
			return "", err
		}
		if v.Selector.WindowAfterRelation {
			values = append(values, "selectorWindowAfterRelation=true")
		}
		if err := appendPair("selectorNamespace", v.Selector.Namespace); err != nil {
			return "", err
		}
		appendFlag := func(name string, property spec.SelectorProperty, enabled bool) {
			if enabled || v.Selector.PermissionSpecified(property) {
				values = append(values, name+"="+strconv.FormatBool(enabled))
			}
		}
		appendFlag("selectorProjection", spec.SelectorPropertyFields, v.Selector.AllowFields)
		appendFlag("selectorOrderBy", spec.SelectorPropertyOrderBy, v.Selector.AllowOrderBy)
		appendFlag("selectorCriteria", spec.SelectorPropertyCriteria, v.Selector.AllowCriteria)
		appendFlag("selectorLimit", spec.SelectorPropertyLimit, v.Selector.AllowLimit)
		appendFlag("selectorOffset", spec.SelectorPropertyOffset, v.Selector.AllowOffset)
		appendFlag("selectorPage", spec.SelectorPropertyPage, v.Selector.AllowPage)
		if len(v.Selector.SQLMethods) > 0 {
			encoded, err := encodeSQLMethods(v.Selector.SQLMethods)
			if err != nil {
				return "", err
			}
			values = append(values, "selectorSQLMethods="+encodeScalarValue(encoded))
		}
		if len(v.Selector.Filterable) > 0 {
			items := make([]string, 0, len(v.Selector.Filterable))
			for _, item := range v.Selector.Filterable {
				items = append(items, string(item))
			}
			values = append(values, "selectorFilterable={"+strings.Join(items, ",")+"}")
		}
		if len(v.Selector.Orderable) > 0 {
			items := make([]string, 0, len(v.Selector.Orderable))
			for _, item := range v.Selector.Orderable {
				items = append(items, string(item))
			}
			values = append(values, "selectorOrderable={"+strings.Join(items, ",")+"}")
		}
		if err := appendPair("selectorDefaultOrder", v.Selector.DefaultOrder); err != nil {
			return "", err
		}
		if tie := v.Selector.OrderTieBreaker; tie != nil {
			if err := appendPair("selectorOrderTieBreaker", string(tie.WhenColumn)+":"+string(tie.Column)); err != nil {
				return "", err
			}
		}
		if v.Selector.DefaultLimit > 0 {
			values = append(values, "selectorDefaultLimit="+strconv.Itoa(v.Selector.DefaultLimit))
		}
		if v.Selector.NoLimit {
			values = append(values, "selectorNoLimit=true")
		}
		if v.Selector.RequireLimitForOffset {
			values = append(values, "selectorRequireLimitForOffset=true")
		}
		if len(v.Selector.OrderAliases) > 0 {
			aliases := make([]string, 0, len(v.Selector.OrderAliases))
			for alias, target := range v.Selector.OrderAliases {
				aliases = append(aliases, alias+":"+string(target))
			}
			sort.Strings(aliases)
			values = append(values, "selectorOrderByColumns={"+strings.Join(aliases, ",")+"}")
		}
	}
	return strings.Join(values, ","), nil
}

func validateTagToken(name, value string) error {
	if strings.ContainsAny(value, "\"`\n\r") {
		return fmt.Errorf("%s contains an unsupported delimiter", name)
	}
	return nil
}
