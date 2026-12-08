package link

import (
	"slices"
	"strings"

	"github.com/viant/datly/spec"
)

type settingsLoader struct {
	base        *spec.Settings
	authored    *spec.Settings
	dqlAuthored bool
}

func (l *settingsLoader) Load() *spec.Settings {
	if l.base == nil {
		return l.authored.Clone()
	}
	result := l.base.Clone()
	// DQL is the current authority for this opt-in grant, including omission.
	// Package-only loading has no DQL overlay and retains native authority.
	if l.dqlAuthored {
		result.LazyReadIndexes = false
		result.ProtectedFlushTables = nil
	}
	// A linked companion is generated publication metadata. Re-authoring DQL
	// must derive its own cube, even when package settings came from a build.
	if result.Report != nil {
		result.Report.LinkedFacade = false
	}
	if l.authored == nil {
		return result
	}
	// Package and DQL settings describe this same component. Explicit DQL
	// authority replaces the package allowlist; it never unions table grants.
	if l.authored.LazyReadIndexes {
		result.LazyReadIndexes = true
	}
	if l.authored.ProtectedFlushTables != nil {
		result.ProtectedFlushTables = slices.Clone(l.authored.ProtectedFlushTables)
	}
	if l.authored.ResponseCompression != nil {
		result.ResponseCompression = l.authored.ResponseCompression.Clone()
	}
	if l.authored.IndependentChildTransactions {
		result.IndependentChildTransactions = true
	}
	l.setString(&result.ComponentCallPolicy, l.authored.ComponentCallPolicy)
	l.setString(&result.SequenceStrategy, l.authored.SequenceStrategy)
	if l.authored.IgnoreEmptyQueryParameters != nil {
		value := *l.authored.IgnoreEmptyQueryParameters
		result.IgnoreEmptyQueryParameters = &value
	}
	if len(l.authored.MCPFolders) > 0 {
		result.MCPFolders = append([]spec.ResourceFolder(nil), l.authored.MCPFolders...)
		for i := range result.MCPFolders {
			result.MCPFolders[i] = result.MCPFolders[i].Clone()
		}
	}
	l.setString(&result.DefaultConnector, l.authored.DefaultConnector)
	result.Generation = l.mergeGeneration(result.Generation, l.authored.Generation)
	l.setString(&result.InputType, l.authored.InputType)
	l.setString(&result.OutputType, l.authored.OutputType)
	l.setString(&result.JSONMarshalType, l.authored.JSONMarshalType)
	l.setString(&result.JSONUnmarshalType, l.authored.JSONUnmarshalType)
	l.setString(&result.XMLUnmarshalType, l.authored.XMLUnmarshalType)
	l.setString(&result.Format, l.authored.Format)
	l.setString(&result.DateFormat, l.authored.DateFormat)
	l.setString(&result.CaseFormat, l.authored.CaseFormat)
	// Merge only this opt-in output policy; explicit "null" overrides an inherited
	// empty_array while absent policy preserves package-owned output settings.
	if l.authored.Output != nil && l.authored.Output.NilSlicePolicy != "" {
		if result.Output == nil {
			result.Output = &spec.OutputSettings{}
		}
		result.Output.NilSlicePolicy = l.authored.Output.NilSlicePolicy
	}
	if l.authored.Output != nil && l.authored.Output.PhysicalIdentityMissNullDataPath != "" {
		if result.Output == nil {
			result.Output = &spec.OutputSettings{}
		}
		result.Output.PhysicalIdentityMissNullDataPath = l.authored.Output.PhysicalIdentityMissNullDataPath
	}
	if l.authored.Output != nil && l.authored.Output.JWTBindingUnauthorizedEmptyDataPath != "" {
		if result.Output == nil {
			result.Output = &spec.OutputSettings{}
		}
		result.Output.JWTBindingUnauthorizedEmptyDataPath = l.authored.Output.JWTBindingUnauthorizedEmptyDataPath
	}
	result.Report = l.mergeReport(result.Report, l.authored.Report)
	result.Cache = l.mergeCache(result.Cache, l.authored.Cache)
	if len(l.authored.Const) > 0 {
		if result.Const == nil {
			result.Const = map[string]string{}
		}
		for key, value := range l.authored.Const {
			for inherited := range result.Const {
				if strings.EqualFold(strings.TrimSpace(inherited), strings.TrimSpace(key)) {
					delete(result.Const, inherited)
				}
			}
			result.Const[key] = value
		}
	}
	return result
}

func (l *settingsLoader) mergeGeneration(base, authored *spec.GenerationSettings) *spec.GenerationSettings {
	if authored == nil {
		return base
	}
	if base == nil {
		base = &spec.GenerationSettings{}
	} else {
		base = base.Clone()
	}
	if authored.WriterOmitEmpty {
		base.WriterOmitEmpty = true
	}
	if len(authored.SourceMembers) > 0 {
		base.SourceMembers = append([]spec.SourceMember(nil), authored.SourceMembers...)
	}
	l.setString(&base.SourceInput, authored.SourceInput)
	l.setString(&base.Template, authored.Template)
	l.setString(&base.DescriptionResource, authored.DescriptionResource)
	l.setString(&base.ViewFile, authored.ViewFile)
	l.setString(&base.InputFile, authored.InputFile)
	l.setString(&base.OutputFile, authored.OutputFile)
	l.setString(&base.RouterFile, authored.RouterFile)
	l.setString(&base.IndexesPackage, authored.IndexesPackage)
	l.setString(&base.FilePrefix, authored.FilePrefix)
	l.setString(&base.HandlerFile, authored.HandlerFile)
	l.setString(&base.LifecycleFile, authored.LifecycleFile)
	l.setString(&base.MutationFile, authored.MutationFile)
	l.setString(&base.ResourcesFile, authored.ResourcesFile)
	l.setString(&base.LinksFile, authored.LinksFile)
	l.setString(&base.TemplateFile, authored.TemplateFile)
	if len(authored.SupportFiles) > 0 {
		if base.SupportFiles == nil {
			base.SupportFiles = map[string]string{}
		}
		for role, file := range authored.SupportFiles {
			base.SupportFiles[role] = file
		}
	}
	// SQL destinations are authored generation settings just like support files.
	// Keep linked defaults while allowing DQL to retain its original SQL layout.
	if len(authored.SQLFiles) > 0 {
		if base.SQLFiles == nil {
			base.SQLFiles = map[string]string{}
		}
		for role, file := range authored.SQLFiles {
			base.SQLFiles[role] = file
		}
	}
	if base.IsZero() {
		return nil
	}
	return base
}

func (l *settingsLoader) setString(target *string, authored string) {
	if strings.TrimSpace(authored) != "" {
		*target = authored
	}
}

func (l *settingsLoader) mergeReport(base, authored *spec.ReportSettings) *spec.ReportSettings {
	if authored == nil {
		return base
	}
	if base == nil {
		base = &spec.ReportSettings{}
	} else {
		base = base.Clone()
	}
	// A cubeCompose-only DQL overlay configures composition and must not disable
	// a package-owned cube. DQL currently has no report-disable syntax.
	if authored.Enabled {
		base.Enabled = true
	}
	if authored.Compose != nil {
		base.Compose = authored.Compose.Clone()
	}
	if authored.MCP != nil {
		base.MCP = authored.MCP.Clone()
	}
	if authored.MCPTool != nil {
		enabled := *authored.MCPTool
		base.MCPTool = &enabled
	}
	// The authored report directive always carries its first positional argument.
	// An explicit empty value selects generated report input and must clear a
	// package-provided linked type.
	base.LinkedInputType = strings.TrimSpace(authored.LinkedInputType)
	base.InputLayout = l.mergeReportInputLayout(base.InputLayout, authored.InputLayout)
	return base
}

func (l *settingsLoader) mergeReportInputLayout(base, authored *spec.ReportInputLayout) *spec.ReportInputLayout {
	if authored == nil {
		return base
	}
	if base == nil {
		base = &spec.ReportInputLayout{}
	} else {
		base = base.Clone()
	}
	l.setString(&base.Dimensions, authored.Dimensions)
	l.setString(&base.Measures, authored.Measures)
	l.setString(&base.Filters, authored.Filters)
	l.setString(&base.OrderBy, authored.OrderBy)
	l.setString(&base.Limit, authored.Limit)
	l.setString(&base.Offset, authored.Offset)
	return base
}

func (l *settingsLoader) mergeCache(base, authored *spec.CacheSettings) *spec.CacheSettings {
	if authored == nil {
		return base
	}
	if !authored.Enabled {
		// Component case libraries remain usable by targeted views even when
		// this component has no enabled root storage.
		return &spec.CacheSettings{SharedCases: spec.CloneSharedCases(authored.SharedCases)}
	}
	if base == nil {
		base = &spec.CacheSettings{}
	} else {
		base = base.Clone()
	}
	base.Enabled = true
	l.setString(&base.Name, authored.Name)
	l.setString(&base.TTL, authored.TTL)
	l.setString(&base.Provider, authored.Provider)
	l.setString(&base.Location, authored.Location)
	if authored.TimeToLiveMs != 0 {
		base.TimeToLiveMs = authored.TimeToLiveMs
	}
	// Authored warmups replace as one unit so an authored singular never mixes
	// with a stale base plural collection, and vice versa.
	if authored.HasWarmup() {
		base.Warmup = authored.Warmup.Clone()
		base.Warmups = nil
		for _, item := range authored.Warmups {
			base.Warmups = append(base.Warmups, item.Clone())
		}
	}
	if authored.SharedCases != nil {
		base.SharedCases = spec.CloneSharedCases(authored.SharedCases)
	}
	return base
}
