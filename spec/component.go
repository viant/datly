package spec

import (
	graphModel "github.com/viant/datly/internal/readergraph/model"
	selectorModel "github.com/viant/datly/internal/selectorcompanion/model"
	"github.com/viant/sqlx/io/read/cache"
	xdocs "github.com/viant/xdatly/docs"
)

type Component struct {
	// ErrorOutputs contains linked, explicit public error payload declarations.
	// A Go component holder can declare them with DatlyErrorOutputs() []ErrorOutput.
	ErrorOutputs []ErrorOutput `json:"-"`
	// ReaderGraph is immutable checked native holder/resource authority, never a wire option.
	ReaderGraph *graphModel.Authority `json:"-"`
	// SelectorCompanion is transient immutable checked holder metadata. The native
	// generated holder method, never JSON or a runtime option, supplies it.
	SelectorCompanion *selectorModel.Association `json:"-"`
	Static            *StaticContent             `json:"static,omitempty"`
	Documentation     xdocs.Source               `json:"documentation,omitempty"`
	Key               Key                        `json:"key"`
	Name              string                     `json:"name,omitempty"`
	Description       string                     `json:"description,omitempty"`
	Example           string                     `json:"example,omitempty"`
	Settings          *Settings                  `json:"settings,omitempty"`
	TypeContext       *TypeContext               `json:"typeContext,omitempty"`
	Routes            []*Route                   `json:"routes,omitempty"`
	Parameters        []*Parameter               `json:"params,omitempty"`
	RootView          *View                      `json:"rootView,omitempty"`
	// Views contains independent DI-backed reads declared as view data points.
	// They are not root relations unless an authored relation explicitly links them.
	Views []*View `json:"views,omitempty"`
}

type TypeContext struct {
	// PackagePath is the destination explicitly authored by #package.
	PackagePath    string       `json:"packagePath,omitempty"`
	DefaultPackage string       `json:"defaultPackage,omitempty"`
	Imports        []ImportSpec `json:"imports,omitempty"`
}

type ImportSpec struct {
	Alias   string `json:"alias,omitempty"`
	Package string `json:"package,omitempty"`
}

type Settings struct {
	// LazyReadIndexes defers writer application index preparation until ReadIndexes is called.
	LazyReadIndexes bool `json:"lazyReadIndexes,omitempty"`
	// ProtectedFlushTables authorizes explicit protected prefix flushes for this
	// component's exact normalized tables. It is never inherited by child calls.
	ProtectedFlushTables []string `json:"protectedFlushTables,omitempty"`
	// ComponentCallPolicy defaults to buffered child calls. Imperative prefix
	// flushing requires an explicit policy; omitted descendants inherit it.
	ComponentCallPolicy string               `json:"componentCallPolicy,omitempty"`
	ResponseCompression *ResponseCompression `json:"responseCompression,omitempty"`
	// IndependentChildTransactions opts a source-less custom orchestrator into
	// separately completed generated child units. Default composition is shared.
	IndependentChildTransactions bool                `json:"independentChildTransactions,omitempty"`
	Mutation                     string              `json:"mutation,omitempty"`
	SequenceStrategy             string              `json:"sequenceStrategy,omitempty"`
	MCPFolders                   []ResourceFolder    `json:"mcpFolders,omitempty"`
	IgnoreEmptyQueryParameters   *bool               `json:"ignoreEmptyQueryParameters,omitempty"`
	DefaultConnector             string              `json:"defaultConnector,omitempty"`
	Report                       *ReportSettings     `json:"report,omitempty"`
	Cache                        *CacheSettings      `json:"cache,omitempty"`
	Generation                   *GenerationSettings `json:"generation,omitempty"`
	InputType                    string              `json:"inputType,omitempty"`
	OutputType                   string              `json:"outputType,omitempty"`
	JSONMarshalType              string              `json:"jsonMarshalType,omitempty"`
	JSONUnmarshalType            string              `json:"jsonUnmarshalType,omitempty"`
	XMLUnmarshalType             string              `json:"xmlUnmarshalType,omitempty"`
	Format                       string              `json:"format,omitempty"`
	DateFormat                   string              `json:"dateFormat,omitempty"`
	Output                       *OutputSettings     `json:"output,omitempty"`
	CaseFormat                   string              `json:"caseFormat,omitempty"`
	Const                        map[string]string   `json:"const,omitempty"`
	WarmupTarget                 *RouteRef           `json:"warmupTarget,omitempty"`
}

// OutputSettings describes presentation policy independently of the row shape.
type OutputSettings struct {
	// Headers are static HTTP headers for successfully encoded ordinary responses.
	Headers map[string]string `json:"headers,omitempty"`
	// NilSlicePolicy selects native JSON slice presentation: empty_array or null.
	// An empty value leaves the existing encoder selection and defaults unchanged.
	NilSlicePolicy string   `json:"nilSlicePolicy,omitempty"`
	Exclude        []string `json:"exclude,omitempty"`
	OmitEmpty      bool     `json:"omitEmpty,omitempty"`
	Title          string   `json:"title,omitempty"`

	// PhysicalIdentityMissNullDataPath selects one declared GET route whose
	// native, root-owned physical identity miss should encode a nil data slice.
	PhysicalIdentityMissNullDataPath string `json:"physicalIdentityMissNullDataPath,omitempty"`
	// JWTBindingUnauthorizedEmptyDataPath selects a public GET route whose
	// generic JSON JWT verification failure includes an empty data array.
	JWTBindingUnauthorizedEmptyDataPath string `json:"jwtBindingUnauthorizedEmptyDataPath,omitempty"`
}

// GenerationSettings contains transcription controls that are consumed while
// producing a Go package and are not part of runtime component behavior.
// SourceMember selects a direct declaration retained from the current Go source.
// The build-selected source declaration supplies type, tag and destination.
type SourceMember struct {
	Owner string `json:"owner"`
	Name  string `json:"name"`
}

type GenerationSettings struct {
	SourceMembers       []SourceMember    `json:"sourceMembers,omitempty"`
	SourceInput         string            `json:"sourceInput,omitempty"`
	BorrowedSQLRows     []BorrowedSQLRow  `json:"borrowedSQLRows,omitempty"`
	ClientInputType     string            `json:"clientInputType,omitempty"`
	WriterOmitEmpty     bool              `json:"writerOmitEmpty,omitempty"`
	IndexesPackage      string            `json:"indexesPackage,omitempty"`
	FilePrefix          string            `json:"filePrefix,omitempty"`
	Template            string            `json:"template,omitempty"`
	DescriptionResource string            `json:"descriptionResource,omitempty"`
	ViewFile            string            `json:"viewFile,omitempty"`
	InputFile           string            `json:"inputFile,omitempty"`
	OutputFile          string            `json:"outputFile,omitempty"`
	RouterFile          string            `json:"routerFile,omitempty"`
	HandlerFile         string            `json:"handlerFile,omitempty"`
	LifecycleFile       string            `json:"lifecycleFile,omitempty"`
	MutationFile        string            `json:"mutationFile,omitempty"`
	ResourcesFile       string            `json:"resourcesFile,omitempty"`
	LinksFile           string            `json:"linksFile,omitempty"`
	TemplateFile        string            `json:"templateFile,omitempty"`
	SupportFiles        map[string]string `json:"supportFiles,omitempty"`
	SQLFiles            map[string]string `json:"sqlFiles,omitempty"`
}

func (s GenerationSettings) IsZero() bool {
	return len(s.SourceMembers) == 0 && s.SourceInput == "" && len(s.BorrowedSQLRows) == 0 && s.ClientInputType == "" && !s.WriterOmitEmpty && s.IndexesPackage == "" && s.FilePrefix == "" && s.Template == "" && s.DescriptionResource == "" && s.ViewFile == "" &&
		s.InputFile == "" && s.OutputFile == "" && s.RouterFile == "" &&
		s.HandlerFile == "" && s.LifecycleFile == "" && s.MutationFile == "" &&
		s.ResourcesFile == "" && s.LinksFile == "" && s.TemplateFile == "" && len(s.SupportFiles) == 0 && len(s.SQLFiles) == 0
}

type ReportSettings struct {
	// LinkedFacade means transcription emitted a concrete cube component.
	LinkedFacade    bool                 `json:"linkedFacade,omitempty"`
	Compose         *CubeComposeSettings `json:"compose,omitempty"`
	Enabled         bool                 `json:"enabled,omitempty"`
	MCPTool         *bool                `json:"mcpTool,omitempty"`
	MCP             *MCPExposure         `json:"mcp,omitempty"`
	LinkedInputType string               `json:"linkedInputType,omitempty"`
	InputLayout     *ReportInputLayout   `json:"inputLayout,omitempty"`
}

// ReportInputLayout maps report semantics to input struct fields. Generated
// report inputs use canonical field names by default and require no layout.
type ReportInputLayout struct {
	Dimensions string `json:"dimensions,omitempty"`
	Measures   string `json:"measures,omitempty"`
	Filters    string `json:"filters,omitempty"`
	OrderBy    string `json:"orderBy,omitempty"`
	Limit      string `json:"limit,omitempty"`
	Offset     string `json:"offset,omitempty"`
}

type CacheSettings struct {
	SleepBetweenRetriesInMs int                  `json:"sleepBetweenRetriesInMs,omitempty"`
	MaxRetries              int                  `json:"maxRetries,omitempty"`
	TotalTimeoutInMs        int                  `json:"totalTimeoutInMs,omitempty"`
	SocketTimeoutInMs       int                  `json:"socketTimeoutInMs,omitempty"`
	FailedRequestLimit      int                  `json:"failedRequestLimit,omitempty"`
	ResetFailuresInMs       int                  `json:"resetFailuresInMs,omitempty"`
	Enabled                 bool                 `json:"enabled,omitempty"`
	Name                    string               `json:"name,omitempty"`
	TTL                     string               `json:"ttl,omitempty"`
	Provider                string               `json:"provider,omitempty"`
	Location                string               `json:"location,omitempty"`
	TimeToLiveMs            int                  `json:"timeToLiveMs,omitempty"`
	Warmup                  *CacheWarmupSettings `json:"warmup,omitempty"`
	// Warmups holds additional warmup definitions; the singular Warmup, when set, is always first.
	Warmups []*CacheWarmupSettings `json:"warmups,omitempty"`
	// SharedCases holds named reusable case sets referenced by CacheWarmupSettings.CaseRefs.
	SharedCases map[string][]*CacheWarmupCase `json:"sharedCases,omitempty"`
}

type CacheWarmupSettings struct {
	OnMissingGroup     cache.MissingGroupPolicy `json:"onMissingGroup,omitempty"`
	Name               string                   `json:"name,omitempty"`
	Priority           int                      `json:"priority,omitempty"`
	Limit              *int                     `json:"limit,omitempty"`
	ResultFetchWorkers *int                     `json:"resultFetchWorkers,omitempty"`
	MaxCases           *int                     `json:"maxCases,omitempty"`
	FieldNames         []string                 `json:"fieldNames,omitempty"`
	IndexColumn        string                   `json:"indexColumn,omitempty"`
	IndexParameter     string                   `json:"indexParameter,omitempty"`
	IndexMeta          bool                     `json:"indexMeta,omitempty"`
	Connector          string                   `json:"connector,omitempty"`
	CaseRefs           []string                 `json:"caseRefs,omitempty"`
	Cases              []*CacheWarmupCase       `json:"cases,omitempty"`
}

type CacheWarmupCase struct {
	Set        []*CacheWarmupParam `json:"set,omitempty"`
	FieldNames []string            `json:"fieldNames,omitempty"`
}

type CacheWarmupParam struct {
	Name           string   `json:"name,omitempty"`
	Values         []string `json:"values,omitempty"`
	ExcludeDefault bool     `json:"excludeDefault,omitempty"`
}

type Route struct {
	RequestBodyMode string         `json:"requestBodyMode,omitempty"`
	CORS            *CORS          `json:"cors,omitempty"`
	Method          string         `json:"method"`
	Path            string         `json:"path"`
	Name            string         `json:"name,omitempty"`
	Internal        bool           `json:"internal,omitempty"`
	Marshaller      string         `json:"marshaller,omitempty"`
	Handler         string         `json:"handler,omitempty"`
	APIKeyHeader    string         `json:"apiKeyHeader,omitempty"`
	APIKeyValue     string         `json:"apiKeyValue,omitempty"`
	MCP             []*MCPExposure `json:"mcp,omitempty"`
}

// IsZero reports whether any component settings are configured.
func (s *Settings) IsZero() bool {
	if s == nil {
		return true
	}
	return !s.LazyReadIndexes && s.ProtectedFlushTables == nil && s.ResponseCompression == nil && !s.IndependentChildTransactions && s.ComponentCallPolicy == "" && len(s.MCPFolders) == 0 && s.IgnoreEmptyQueryParameters == nil &&
		s.DefaultConnector == "" && s.SequenceStrategy == "" && s.Report == nil && s.Cache == nil &&
		(s.Generation == nil || s.Generation.IsZero()) && s.InputType == "" && s.OutputType == "" &&
		s.JSONMarshalType == "" && s.JSONUnmarshalType == "" && s.XMLUnmarshalType == "" &&
		s.Format == "" && s.DateFormat == "" && s.Output == nil && s.CaseFormat == "" && len(s.Const) == 0 && s.WarmupTarget == nil
}
