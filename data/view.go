package data

import (
	"github.com/viant/datly/spec"
	"github.com/viant/tagly/format/text"
)

// View owns a detached spec snapshot plus compiled reader metadata. Compilation
// may enrich the snapshot; after publication the entire graph is immutable.
// Columns and Relations are reader projections (SQL null fallbacks and paired
// field links), while all other structural metadata is owned by spec.View.
// Execution state, collectors, partitioners and native caches live in reader.
type SelectorField struct {
	// OutputOnly is a visible SQL-transient output field, never SQL authority.
	OutputOnly bool
	GoName     string
	PublicName string
	Column     string
	// ColumnAliases retain SQLX result alternatives, not extra public selector names.
	// Column remains the primary physical mapping used by SQLX and DML.
	ColumnAliases []string
	// VerifiedColumnAliases scan into this exact Go field using SQLX's matcher.
	// Keep unverified alternatives above so projection ambiguity stays visible.
	VerifiedColumnAliases []string
	// SourceAlias is explicit source-tag provenance, not a SQLX alternative.
	// SourceAliasColumns are exact SQL results verified to scan into this field.
	SourceAlias        string
	SourceAliasColumns []string
	Holder             bool
	Index              []int
}

// ContractSelectorField binds a transport-sensitive selector to its stored field.
type ContractSelectorField struct {
	GoName       string
	Column       string
	Index        []int
	StorageNames []string
}

type View struct {
	SelectorFieldsBound bool            `json:"-"`
	SelectorFields      []SelectorField `json:"-"`
	Spec                spec.View       `json:"spec"`
	Connector           string          `json:"connector,omitempty"`
	Columns             []*Column       `json:"columns,omitempty"`
	Cache               *Cache          `json:"cache,omitempty"`
	Relations           []*Relation     `json:"relations,omitempty"`
	CaseFormat          text.CaseFormat `json:"-"`

	ContractSelectorFields []ContractSelectorField `json:"-"`
}

// NullsAllowed resolves the absent authored setting to the reader default.
func (v *View) NullsAllowed() bool {
	return v != nil && boolValue(v.Spec.AllowNulls)
}

// IsGroupable resolves the absent authored setting to the reader default.
func (v *View) IsGroupable() bool {
	return v != nil && boolValue(v.Spec.Groupable)
}

type Cache struct {
	Name   string                    `json:"name,omitempty"`
	Warmup *spec.CacheWarmupSettings `json:"warmup,omitempty"`
	// Warmups holds additional warmup definitions; the singular Warmup, when set, is always first.
	Warmups []*spec.CacheWarmupSettings `json:"warmups,omitempty"`
	// SharedCases holds named reusable case sets referenced by warmup CaseRefs.
	SharedCases map[string][]*spec.CacheWarmupCase `json:"sharedCases,omitempty"`
	// WarmupPolicyRef records the logical host configuration actually selected
	// during native resolution. Empty means policies were supplied on the view.
	// This is resolved provenance, never an authored reference or storage address.
	WarmupPolicyRef string `json:"-"`
}

// WarmupPolicySource describes the effective policy collection. Native
// resolution replaces the collection as a whole; it does not merge host
// policies into an existing inline collection. Directly supplied view policies
// are inline unless the native host-resolution owner recorded their reference.
func (c *Cache) WarmupPolicySource() (origin, policyRef string) {
	if !c.HasWarmup() {
		return "", ""
	}
	if c.WarmupPolicyRef != "" {
		return "host", c.WarmupPolicyRef
	}
	return "inline", ""
}

// EffectiveWarmups returns every normalized warmup: singular first, then plural
// in declaration order, each owning an expanded, detached case list.
func (c *Cache) EffectiveWarmups() ([]*spec.CacheWarmupSettings, error) {
	if c == nil {
		return nil, nil
	}
	return spec.EffectiveCacheWarmups(c.Warmup, c.Warmups, c.SharedCases)
}

// HasWarmup reports whether the cache defines a singular or plural warmup.
func (c *Cache) HasWarmup() bool {
	if c == nil {
		return false
	}
	if c.Warmup != nil {
		return true
	}
	for _, item := range c.Warmups {
		if item != nil {
			return true
		}
	}
	return false
}

type Relation struct {
	Name        string            `json:"name,omitempty"`
	Kind        spec.RelationKind `json:"kind,omitempty"`
	Holder      string            `json:"holder,omitempty"`
	Cardinality spec.Cardinality  `json:"cardinality,omitempty"`
	On          Links             `json:"-"`
	Of          *RelationRef      `json:"-"`
}

// IsOutput reports whether the relation binds one top-level output holder
// rather than matching rows back to parent items.
func (r *Relation) IsOutput() bool {
	return r != nil &&
		r.Kind == spec.RelationKindDerived &&
		len(r.On) == 0 &&
		r.Of != nil &&
		len(r.Of.On) == 0 &&
		r.Of.View != nil &&
		r.Of.View.Spec.Source != nil
}

func FromComponent(component *spec.Component) *View {
	if component == nil || component.RootView == nil {
		return nil
	}
	return FromView(component, component.RootView)
}

// FromView resolves one canonical view graph with component-level defaults.
// It is used for both the route root and independent DI-backed view reads.
func FromView(component *spec.Component, source *spec.View) *View {
	if source == nil {
		return nil
	}
	var sharedCases map[string][]*spec.CacheWarmupCase
	if component != nil && component.Settings != nil && component.Settings.Cache != nil {
		sharedCases = component.Settings.Cache.SharedCases
	}
	ret := fromSpecView(source.Clone(), map[*spec.View]*View{}, sharedCases)
	if component == nil {
		return ret
	}
	if source.Source != nil && source.Source.Bindings != nil && source.Source.Bindings.Connector != "" {
		ret.Connector = source.Source.Bindings.Connector
	} else if component.Settings != nil {
		ret.Connector = component.Settings.DefaultConnector
	}
	if component.Settings != nil && component.Settings.Cache != nil {
		settings := component.Settings.Cache
		if ret.Cache == nil && (settings.Name != "" || settings.HasWarmup()) {
			ret.Cache = &Cache{}
		}
		if ret.Cache != nil {
			if ret.Cache.Name == "" {
				ret.Cache.Name = settings.Name
			}
			// The plural collection travels with the singular so an empty plural
			// value never shadows a valid singular warmup and vice versa.
			if !ret.Cache.HasWarmup() {
				ret.Cache.Warmup = settings.Warmup.Clone()
				for _, item := range settings.Warmups {
					ret.Cache.Warmups = append(ret.Cache.Warmups, item.Clone())
				}
			}
			if ret.Cache.SharedCases == nil {
				ret.Cache.SharedCases = spec.CloneSharedCases(settings.SharedCases)
			}
		}
	}
	return ret
}

func fromSpecView(source *spec.View, converted map[*spec.View]*View, sharedCases map[string][]*spec.CacheWarmupCase) *View {
	if source == nil {
		return nil
	}
	if existing := converted[source]; existing != nil {
		return existing
	}
	ret := &View{Spec: *source, Relations: []*Relation{}}
	ret.Columns = columnsFromSpec(source.Columns)
	converted[source] = ret
	if source.Source != nil && source.Source.Bindings != nil {
		ret.Connector = source.Source.Bindings.Connector
		if source.Source.Bindings.CacheName != "" || source.Source.Bindings.HasInlineWarmups() {
			ret.Cache = &Cache{Name: source.Source.Bindings.CacheName, Warmups: spec.CloneCacheWarmups(source.Source.Bindings.InlineWarmups)}
			if source.Source.Bindings.HasInlineWarmups() {
				ret.Cache.SharedCases = spec.CloneSharedCases(sharedCases)
			}
		}
	}
	for _, relation := range source.Relations {
		if relation == nil {
			continue
		}
		child := fromSpecView(relation.View, converted, sharedCases)
		// Keep shared targets and cycles pointed at the same owned snapshot that
		// reader compilation enriches, rather than retaining a second spec node.
		if child != nil {
			relation.View = &child.Spec
		}
		item := &Relation{
			Name: relation.Name, Kind: relation.Kind, Holder: relation.Holder,
			Cardinality: relation.Cardinality, On: Links{},
			Of: &RelationRef{View: child, On: Links{}, MatchStrategy: runtimeMatchStrategy(relation.MatchStrategy)},
		}
		for _, link := range relation.On {
			if link == nil {
				continue
			}
			item.On = append(item.On, &Link{Namespace: link.ParentNamespace, Column: link.ParentColumn, Field: link.ParentField, Output: link.ParentOutput})
			item.Of.On = append(item.Of.On, &Link{Namespace: link.ChildNamespace, Column: link.ChildColumn, Field: link.ChildField, Output: link.ChildOutput})
		}
		ret.Relations = append(ret.Relations, item)
	}
	return ret
}

func runtimeMatchStrategy(source spec.MatchStrategy) MatchStrategy {
	if source == spec.MatchReadAll {
		return MatchReadAll
	}
	return MatchSequential
}

func columnsFromSpec(source []*spec.Column) []*Column {
	if source == nil {
		return nil
	}
	result := make([]*Column, 0, len(source))
	for _, item := range source {
		if item == nil {
			continue
		}
		column := &Column{
			Name: item.Name, Column: item.Source, Output: item.Output, Expression: item.Expression,
			Groupable: boolValue(item.Groupable), DataType: item.DatabaseType, Tag: item.Tag,
		}
		column.ConfigureNullability(item.Nullable && !item.Required, item.Type.Name)
		if item.Type.Pointer {
			column.NullFallback = ""
		}
		column.Codec = item.Codec
		result = append(result, column)
	}
	return result
}

func boolValue(source *bool) bool {
	return source != nil && *source
}
