package http

import (
	"context"
	"fmt"
	"maps"
	stdhttp "net/http"
	"net/url"
	"os"
	"strings"
	"time"

	dexec "github.com/viant/datly/exec"
	druntime "github.com/viant/datly/runtime"
	"github.com/viant/datly/runtime/registry"
	"github.com/viant/datly/spec"
	xlogger "github.com/viant/xdatly/logger"
	"golang.org/x/net/http/httpguts"
)

// Config is the application HTTP policy. A nil CORS policy selects
// safe noncredentialed defaults; an explicit empty CORS policy remains empty.
type Config struct {
	Authorization          *AuthorizationConfig             `json:"Authorization,omitempty" yaml:"Authorization,omitempty"`
	AuthorizationProviders map[string]AuthorizationProvider `json:"-" yaml:"-"`
	// PathSemantics selects HTTP route segmentation. Empty or "escaped" preserves
	// native escaped segments; "decoded" uses the once-decoded URL.Path boundaries.
	// Original request URLs remain intact for security checks and observation.
	PathSemantics string `json:"PathSemantics,omitempty" yaml:"PathSemantics,omitempty"`
	// MethodMismatchPolicy controls unsupported methods on public component paths.
	// Empty or "method-not-allowed" returns 405; "not-found" returns 404.
	MethodMismatchPolicy string `json:"MethodMismatchPolicy,omitempty" yaml:"MethodMismatchPolicy,omitempty"`
	// MethodMismatchOverrides maps an exact "METHOD /path" to its rejection policy.
	MethodMismatchOverrides map[string]string `json:"MethodMismatchOverrides,omitempty" yaml:"MethodMismatchOverrides,omitempty"`

	// ServiceTimeHeader opts into execution-duration reporting under this name.
	// Empty disables generated timing. Use Datly-Service-Time or a dedicated custom
	// header, never a transport, CORS, cookie, or diagnostic metrics header.
	ServiceTimeHeader string `json:"ServiceTimeHeader,omitempty" yaml:"ServiceTimeHeader,omitempty"`

	// Metrics opts into diagnostic response headers. Nil disables them.
	Metrics *MetricsConfig `json:"Metrics,omitempty" yaml:"Metrics,omitempty"`
	Async   []AsyncRoute   `json:"Async,omitempty" yaml:"Async,omitempty"`
	// StaticLocalRoot is an optional caller-owned local filesystem authority.
	// Configured ContentURL paths beneath it must be relative and symlink-free.
	// Keep it open until all reloads finish. JSON configuration cannot grant it.
	StaticLocalRoot   *os.Root `json:"-"`
	StaticContent     []*spec.StaticContent
	ContentURL        string
	APIKeys           APIKeys                  `json:"APIKeys,omitempty" yaml:"APIKeys,omitempty"`
	DisableCors       bool                     `json:"DisableCors,omitempty" yaml:"DisableCors,omitempty"`
	CORS              *spec.CORS               `json:"CORS,omitempty" yaml:"CORS,omitempty"`
	APIPrefix         string                   `json:"APIPrefix,omitempty" yaml:"APIPrefix,omitempty"`
	Meta              Meta                     `json:"Meta,omitempty" yaml:"Meta,omitempty"`
	OpenAPI           *OpenAPIConfig           `json:"OpenAPI,omitempty" yaml:"OpenAPI,omitempty"`
	Warmup            *WarmupConfig            `json:"-" yaml:"-"`
	CacheInvalidation *CacheInvalidationConfig `json:"-" yaml:"-"`
	// Authorize applies application policy to every resolved component target
	// after route/API-key checks and before request binding or execution.
	Authorize func(context.Context, *stdhttp.Request, dexec.ComponentTarget) error `json:"-" yaml:"-"`
}

const DefaultCacheWarmURI = "/v1/api/cache/warmup"
const DefaultStatusURI = "/v1/api/meta/status"

// Meta preserves original Init semantics: empty selects the default URI;
// a nonempty whitespace value does not select the default.
type Meta struct {
	StatusURI string `json:"StatusURI,omitempty" yaml:"StatusURI,omitempty"`
	MetricURI string `json:"MetricURI,omitempty" yaml:"MetricURI,omitempty"`
	// AllowedSubnet retains original RemoteAddr prefix matching (not CIDR parsing).
	AllowedSubnet      []string `json:"AllowedSubnet,omitempty" yaml:"AllowedSubnet,omitempty"`
	OpenApiURI         string   `json:"OpenApiURI,omitempty" yaml:"OpenApiURI,omitempty"`
	DocURI             string   `json:"DocURI,omitempty" yaml:"DocURI,omitempty"`
	CacheWarmURI       string   `json:"CacheWarmURI,omitempty" yaml:"CacheWarmURI,omitempty"`
	CacheInvalidateURI string   `json:"CacheInvalidateURI,omitempty" yaml:"CacheInvalidateURI,omitempty"`
}

func (c Config) resolved() Config {
	c.Meta.AllowedSubnet = append([]string(nil), c.Meta.AllowedSubnet...)
	if c.Meta.StatusURI == "" {
		c.Meta.StatusURI = DefaultStatusURI
	}
	if c.DisableCors {
		c.CORS = nil
	} else if c.CORS == nil {
		c.CORS = spec.DefaultCORS()
	} else {
		c.CORS = c.CORS.Resolve(nil)
	}
	if c.Meta.OpenApiURI == "" {
		c.Meta.OpenApiURI = DefaultOpenAPIURI
	}
	if c.OpenAPI != nil && c.Meta.DocURI == "" {
		c.Meta.DocURI = DefaultDocURI
	}
	if c.Meta.CacheInvalidateURI == "" {
		c.Meta.CacheInvalidateURI = DefaultCacheInvalidateURI
	}
	if c.Meta.CacheWarmURI == "" {
		c.Meta.CacheWarmURI = DefaultCacheWarmURI
	}
	if c.Warmup != nil {
		policy := *c.Warmup
		policy.AdminHeaders = append([]string(nil), c.Warmup.AdminHeaders...)
		c.Warmup = &policy
	}
	return c
}

func (c Config) routeCORS(endpoint *spec.Route) *spec.CORS {
	if c.DisableCors {
		return nil
	}
	return endpoint.CORS.Resolve(c.CORS)
}

// WarmupConfig supplies server lifetime and explicit administration policy.
// Authorize must authorize this exact target; a successful component JWT alone
// does not grant cache administration. Lifetime must be server-owned.
type WarmupConfig struct {
	Lifetime  *WarmupLifetime
	Timeout   time.Duration
	Authorize func(context.Context, *stdhttp.Request, dexec.ComponentTarget) error
	// Plans are linked host operations for exact public reader routes that need
	// request preparation beyond declarative reader cases. The handler supplies
	// the generation's invoker and never passes the caller's inputs to a plan.
	Plans map[spec.RouteRef]WarmupPlan
	// InternalCredential, when set, supplies a server-owned JWT after administrator
	// authorization. It replaces caller JWT values only for this warmup invocation.
	InternalCredential func(context.Context) (string, error)
	// AdminHeaders are the extra request headers available to Authorize. API-key
	// and canonical JWT headers are copied automatically; bodies are never retained.
	AdminHeaders []string
	// Started observes authorized operations before credential creation and
	// preparation. Like Completed, it must support concurrent requests.
	Started func(WarmupResult)
	// Completed receives preparation failures and every dispatched operation outcome,
	// even after client cancellation. Callbacks must support concurrent requests.
	Completed func(WarmupResult, error)
}

type WarmupPlan func(context.Context, dexec.ComponentInvoker) (int, error)

// HandlerInput carries canonical registrations only during HTTP staging.
// They are consumed to freeze documents, never exposed as a mutable registry.
type HandlerInput struct {
	Async      AsyncAdmission
	Runtime    *druntime.Runtime
	Components []*registry.RegisteredComponent
	Logger     xlogger.Logger
	Version    string
	// StartTime is the immutable service start shared across handler rebuilds.
	// Zero selects the handler construction time for standalone gateway users.
	StartTime time.Time
}

func (c Config) NewHandler(rt *druntime.Runtime, log xlogger.Logger, version string) (*Handler, error) {
	return c.Build(context.Background(), HandlerInput{Runtime: rt, Logger: log, Version: version})
}

// Build validates policy and freezes configured metadata from the registrations
// used by Runtime. Call it while staging, before publishing the returned handler.
func (c Config) Build(ctx context.Context, input HandlerInput) (*Handler, error) {
	if ctx == nil {
		return nil, fmt.Errorf("HTTP staging context is required")
	}
	rt, log, version := input.Runtime, input.Logger, input.Version

	if rt == nil {
		return nil, fmt.Errorf("HTTP runtime is required")
	}
	if c.ServiceTimeHeader != "" && !httpguts.ValidHeaderFieldName(c.ServiceTimeHeader) {
		return nil, fmt.Errorf("ServiceTimeHeader must be a valid HTTP header name")
	}
	if err := c.ValidatePathSemantics(); err != nil {
		return nil, err
	}
	if err := c.ValidateMethodMismatchPolicy(); err != nil {
		return nil, err
	}
	c = c.resolved()
	keys, err := c.APIKeys.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	for _, endpoint := range rt.Routes() {
		if key := keys.match(endpoint.Path); key != nil && (endpoint.APIKeyHeader != key.Header || endpoint.APIKeyValue != key.Value) {
			return nil, fmt.Errorf("APIKeys must be staged on canonical routes through application.Manager")
		}
	}
	metricPrefix, err := c.metricPrefix(input)
	if err != nil {
		return nil, err
	}
	h := NewHandler(rt, log, version)
	h.statusURI = c.Meta.StatusURI
	if !input.StartTime.IsZero() {
		h.startTime = input.StartTime
	}
	h.metricPrefix = metricPrefix
	h.metricPrefixes, err = metricReportingPrefixes(input, metricPrefix)
	if err != nil {
		return nil, err
	}
	h.pathSemantics = c.PathSemantics
	h.methodMismatchPolicy = c.MethodMismatchPolicy
	h.methodMismatchOverrides = maps.Clone(c.MethodMismatchOverrides)
	h.serviceTimeHeader = c.ServiceTimeHeader
	h.authorize = c.Authorize
	h.authorization, err = c.authorizationGate()
	if err != nil {
		return nil, err
	}
	h.allowedSubnet = c.Meta.AllowedSubnet
	if c.Metrics != nil {
		policy := *c.Metrics
		h.metrics = &policy
	}
	h.cors = map[string]*corsPolicy{}
	for _, endpoint := range rt.Routes() {
		policy, err := newCORSPolicy(c.routeCORS(endpoint))
		if err != nil {
			return nil, fmt.Errorf("CORS %s %s: %w", endpoint.Method, endpoint.Path, err)
		}
		h.cors[(spec.RouteRef{Method: endpoint.Method, Path: endpoint.Path}).String()] = policy
	}
	if strings.TrimSpace(c.Meta.CacheWarmURI) != "" {
		warmup, err := newWarmupRoutes(rt, c)
		if err != nil {
			return nil, err
		}
		if warmup != nil && warmup.policy.Completed == nil && log == nil {
			return nil, fmt.Errorf("HTTP warmup requires a completion callback or logger")
		}
		h.warmup = warmup
		h.warmupPrefix = strings.TrimSuffix(c.Meta.CacheWarmURI, "/")
	}
	h.cacheInvalidation, err = newCacheRoutes(rt, c)
	if err != nil {
		return nil, err
	}
	h.async, err = h.newAsyncRoutes(c.Async, input)
	if err != nil {
		return nil, err
	}
	h.documents, err = c.documents(ctx, input)
	if err != nil {
		return nil, err
	}
	h.static, err = c.staticRoutes(ctx, input, keys)
	if err != nil {
		return nil, err
	}
	return h, nil
}

// Shutdown stops accepting warmups, cancels server operations, and waits for
// their completion up to ctx's deadline. Call alongside http.Server.Shutdown.
func (h *Handler) Shutdown(ctx context.Context) error {
	if h == nil || h.warmup == nil {
		return nil
	}
	return h.warmup.lifetime.Shutdown(ctx)
}

// ValidateMethodMismatchPolicy rejects unsupported routing policies before activation.
func (c Config) ValidateMethodMismatchPolicy() error {
	if c.MethodMismatchPolicy != "" && !validMismatchPolicy(c.MethodMismatchPolicy) {
		return fmt.Errorf("invalid MethodMismatchPolicy %q", c.MethodMismatchPolicy)
	}
	for key, policy := range c.MethodMismatchOverrides {
		method, path, _ := strings.Cut(key, " ")
		if !httpguts.ValidHeaderFieldName(method) || !strings.HasPrefix(path, "/") || strings.ContainsAny(path, " ?#\t\r\n") {
			return fmt.Errorf("invalid MethodMismatchOverrides key %q: expected METHOD /path", key)
		}
		if _, err := url.ParseRequestURI(path); err != nil {
			return fmt.Errorf("invalid MethodMismatchOverrides path %q: %w", path, err)
		}
		if !validMismatchPolicy(policy) {
			return fmt.Errorf("invalid MethodMismatchOverrides policy %q for %q", policy, key)
		}
	}
	return nil
}

func validMismatchPolicy(policy string) bool {
	return policy == "method-not-allowed" || policy == "not-found"
}
