package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/google/uuid"
	"github.com/viant/afs"
	ahttp "github.com/viant/afs/adapter/http"
	"github.com/viant/afs/storage"
	furl "github.com/viant/afs/url"
	"github.com/viant/cloudless/gateway/matcher"
	"github.com/viant/datly/gateway/router"
	"github.com/viant/datly/gateway/router/openapi/openapi3"
	"github.com/viant/datly/gateway/runtime/meta"
	"github.com/viant/datly/gateway/warmup"
	"github.com/viant/datly/internal/requesttrace"
	"github.com/viant/datly/repository"
	"github.com/viant/datly/repository/contract"
	"github.com/viant/datly/repository/locator/component/dispatcher"
	"github.com/viant/datly/repository/path"
	"github.com/viant/datly/service/operator"
	"github.com/viant/datly/service/session"
	"github.com/viant/datly/shared/logging"
	"github.com/viant/datly/view"
	vcontext "github.com/viant/datly/view/context"
	"github.com/viant/datly/view/state/kind/locator"
	"github.com/viant/gmetric"
	serverproto "github.com/viant/mcp-protocol/server"
	"github.com/viant/xdatly/handler/async"
	"github.com/viant/xdatly/handler/logger"
	hstate "github.com/viant/xdatly/handler/state"
	"time"

	"net/http"
	"net/url"
	"os"
	"strings"
)

type (
	Router struct {
		authorization           *authorizationGate
		authorizationDispatcher contract.Dispatcher
		routeMatcher            *matcher.Matcher
		apiKeyMatcher           *matcher.Matcher
		repository              *repository.Service
		operator                *operator.Service
		config                  *Config
		logger                  logger.Logger
		OpenAPIInfo             openapi3.Info
		metrics                 *gmetric.Service
		statusHandler           http.Handler
		paths                   []*contract.Path
		mcpRegistry             *serverproto.Registry
	}

	AvailableRoutesError struct {
		Message string
		Paths   []*contract.Path
	}

	ApiKeyWrapper struct {
		apiKey *path.APIKey
	}
)

func (a *ApiKeyWrapper) URI() string {
	return a.apiKey.URI
}

func (a *ApiKeyWrapper) Namespaces() []string {
	return []string{""}
}

func (a *AvailableRoutesError) Error() string {
	marshal, _ := json.Marshal(a)
	return string(marshal)
}

// NewRouter creates new router
func NewRouter(ctx context.Context, components *repository.Service, config *Config, metrics *gmetric.Service, statusHandler http.Handler, mcpRegistry *serverproto.Registry) (*Router, error) {
	r := &Router{
		config:        config,
		metrics:       metrics,
		statusHandler: statusHandler,
		repository:    components,
		operator:      operator.New(),
		apiKeyMatcher: newApiKeyMatcher(config.APIKeys),
		mcpRegistry:   mcpRegistry,
		logger:        logging.New(logging.INFO, nil),
		OpenAPIInfo: openapi3.Info{
			Title:   "Datly API",
			Version: config.Version,
		},
	}
	gate, err := config.authorizationGate()
	if err != nil {
		return nil, err
	}
	r.authorization = gate
	if gate != nil {
		r.authorizationDispatcher = dispatcher.New(components.Registry(), components.Auth())
	}
	if err := r.init(ctx); err != nil {
		return nil, err
	}
	if err := r.validateAuthorizationRoutes(); err != nil {
		return nil, err
	}
	return r, nil
}

func newApiKeyMatcher(keys path.APIKeys) *matcher.Matcher {
	matchables := make([]matcher.Matchable, 0, len(keys))
	for i := range keys {
		matchables = append(matchables,
			&ApiKeyWrapper{
				apiKey: keys[i],
			},
		)
	}
	return matcher.NewMatcher(matchables)
}

func (r *Router) Handle(writer http.ResponseWriter, request *http.Request) {
	r.handle(writer, request)
}

func (r *Router) handle(writer http.ResponseWriter, request *http.Request) {
	err := r.ensureRequestURL(request)
	if err != nil {
		r.handleErrorCode(writer, http.StatusInternalServerError, err)
		return
	}
	errStatusCode, err := r.handleRoute(writer, request)
	r.handleErrorCode(writer, errStatusCode, err)
}

func (r *Router) handleRoute(writer http.ResponseWriter, request *http.Request) (int, error) {
	if !meta.IsAuthorized(request, r.config.Meta.AllowedSubnet) {
		return http.StatusForbidden, nil
	}
	aRoute, err := r.match(request.Method, request.URL.Path, request)
	if r.authorization != nil {
		started := time.Now()
		if requesttrace.Current(request.Context()) == "" {
			request = request.WithContext(requesttrace.Ensure(request.Context(), uuid.NewString()))
		}
		authorized, authErr := r.authorizeHTTP(request, aRoute)
		if authErr != nil {
			code := authorizationErrorStatus(authErr)
			r.applyAuthorizationCORS(writer, request, aRoute)
			if r.logger != nil {
				r.logger.Warnc(request.Context(), "HTTP authorization failed", "phase", "authorization", "status", code, "elapsed", time.Since(started), "reqTraceId", requesttrace.Current(request.Context()))
			}
			return code, &authorizationFailure{code: code, cause: authErr}
		}
		request = authorized
	}
	if err != nil {
		return http.StatusNotFound, err
	}
	errorStatusCode := aRoute.Handle(writer, request)
	return errorStatusCode, nil
}

func (r *Router) applyAuthorizationCORS(writer http.ResponseWriter, request *http.Request, route *Route) {
	origin := request.Header.Get("Origin")
	if origin == "" || route == nil || !route.CanHandle(request) {
		return
	}
	cors := route.cors
	if cors == nil {
		cors = r.config.CORS
	}
	if cors == nil {
		return
	}
	writer.Header().Add("Vary", "Origin")
	allowed := cors.OriginMap()
	if allowed[origin] || allowed["*"] {
		router.CorsHandler(request, cors)(writer)
	}
}

var fs = afs.New()

func (r *Router) DispatchStorageEvent(ctx context.Context, object storage.Object) error {
	data, err := fs.Download(ctx, object)
	if err != nil {
		return err
	}
	job := &async.Job{}
	if err = json.Unmarshal(data, job); err != nil {
		return err
	}
	job.EventURL = object.URL()
	return r.HandleJob(ctx, job)
}

func (r *Router) HandleJob(ctx context.Context, aJob *async.Job) error {
	aPath := &contract.Path{
		URI:    aJob.URI,
		Method: aJob.Method,
	}
	registry := r.repository.Registry()
	aComponent, err := registry.Lookup(ctx, aPath)
	if err != nil {
		return err
	}
	URL, err := url.Parse("http://localhost/" + aPath.URI)
	if err != nil {
		return err
	}
	ctx = vcontext.WithValue(ctx, async.JobKey, aJob)
	ctx = vcontext.WithValue(ctx, async.InvocationTypeKey, async.InvocationTypeEvent)
	request := &http.Request{Method: aJob.Method, URL: URL, RequestURI: aPath.URI}
	unmarshal := aComponent.UnmarshalFunc(request)
	locatorOptions := append(aComponent.LocatorOptions(request, hstate.NewForm(), unmarshal))
	locatorOptions = append(locatorOptions, locator.WithLogger(r.logger))
	aSession := session.New(aComponent.View,
		session.WithAuth(r.repository.Auth()),
		session.WithLogger(r.logger),
		session.WithComponent(aComponent),
		session.WithLocatorOptions(locatorOptions...),
		session.WithOperate(r.operator.Operate))
	if err != nil {
		return err
	}
	if err = aSession.Unmarshal(aComponent.Input.Type.Parameters, []byte(aJob.State)); err != nil {
		return err
	}
	if _, err = r.operator.Operate(ctx, aSession, aComponent); err != nil {
		return err
	}
	return nil
}

func (r *Router) Match(method, URL string, req *http.Request) (*Route, error) {
	return r.match(method, URL, req)
}

func (r *Router) match(method string, URL string, req *http.Request) (*Route, error) {
	matched := r.routeMatcher.MatchAll(method, URL)
	switch len(matched) {
	case 0:
		return nil, r.availableRoutesErr(http.StatusNotFound, fmt.Errorf("not found route with Method: %v and URL: %v", method, URL))
	case 1:
		asRoute, ok := matched[0].(*Route)
		if !ok {
			return nil, r.unexpectedType(asRoute, matched[0])
		}
		return asRoute, nil
	default:
		//TODO how would we get here ?
		var routes []*contract.Path
		var lastMatched *Route
		for _, matchable := range matched {
			asRoute, ok := matchable.(*Route)
			if !ok {
				return nil, r.unexpectedType(asRoute, matched[0])
			}

			if req != nil && !asRoute.CanHandle(req) {
				continue
			}

			if asRoute.NewMultiRoute == nil {
				return nil, r.availableRoutesErr(http.StatusNotFound, fmt.Errorf("found more than one route with Method: %v and URL: %v", method, URL))
			}

			if lastMatched == nil {
				lastMatched = asRoute
				continue
			}

			if lastMatched.Kind != asRoute.Kind {
				return nil, r.availableRoutesErr(http.StatusNotFound, fmt.Errorf("found more than one route with Method: %v and URL: %v", method, URL))
			}

			routes = append(routes, asRoute.Path)
		}

		if len(routes) == 0 {
			return nil, r.availableRoutesErr(http.StatusForbidden, fmt.Errorf("forbidden"))
		}

		return lastMatched.NewMultiRoute(routes), nil
	}
}

func (r *Router) unexpectedType(asRoute *Route, expected interface{}) error {
	return fmt.Errorf("unexpected Matchable type, wanted %T got %T", asRoute, expected)
}

func (r *Router) handleErrorCode(writer http.ResponseWriter, errStatusCode int, err error) {
	if errStatusCode < http.StatusBadRequest {
		return
	}
	var message string
	if err != nil {
		switch actual := err.(type) {
		case StatusCodeError:
			errStatusCode = actual.StatusCode()
			message = actual.Message()
		default:
			message = err.Error()
		}
	}

	write(writer, errStatusCode, []byte(message))
}

func (r *Router) ensureRequestURL(request *http.Request) error {
	if request.URL != nil {
		return nil
	}

	URI := request.RequestURI
	if strings.Contains(URI, "://") {
		_, URI = furl.Base(URI, "https")
	}

	host := os.Getenv("FUNCTION_NAME")
	if host == "" {
		host = request.Host
	}

	if host == "" {
		host = "localhost"
	}

	URL := "https://" + host + "/" + URI
	var err error
	request.URL, err = url.Parse(URL)
	return err
}

func (r *Router) PreCacheables(ctx context.Context, method string, uri string) ([]*view.View, error) {
	route, err := r.Match(method, uri, nil)
	if err != nil {
		return nil, err
	}
	return r.extractCacheableViews(ctx, route.Providers...)(ctx, method, uri)
}

func (r *Router) availableRoutesErr(statusCode int, err error) error {
	if r == nil || r.config == nil || !r.config.ShouldShowAvailableRoutes() {
		return &HttpError{
			Code: statusCode,
			Err:  err,
		}
	}

	return &HttpError{
		Code: statusCode,
		Err: &AvailableRoutesError{
			Message: err.Error(),
			Paths:   r.paths,
		},
	}
}

func (r *Router) extractCacheableViews(ctx context.Context, providers ...*repository.Provider) warmup.PreCachables {
	return func(ctx context.Context, _, _ string) ([]*view.View, error) {
		var result []*view.View
		for _, provider := range providers {
			aComponent, err := provider.Component(ctx)
			if err != nil {
				return nil, err
			}
			views, err := router.ExtractCacheableViews(ctx, aComponent)
			if err != nil {
				return nil, err
			}
			result = append(result, views...)
		}
		return result, nil
	}
}

func (r *Router) init(ctx context.Context) (err error) {
	r.routeMatcher, r.paths, err = r.newMatcher(ctx)
	return err
}

func (r *Router) newMatcher(ctx context.Context) (*matcher.Matcher, []*contract.Path, error) {
	routes := make([]*Route, 0)
	paths := make([]*contract.Path, 0, len(routes))
	container := r.repository.Container()

	unique := map[string]bool{}
	var openAPIs = map[string][]*repository.Provider{}
	var allProviders []*repository.Provider
	var optionsPaths = map[string][]*path.Path{}
	authoredOptions := make(map[string]bool)
	for _, anItem := range container.Items {
		for _, published := range anItem.Paths {
			// Keep resolved route settings in this generation, separate from the
			// repository entries that will be read for the next router.
			current := *published
			aPath := &current
			if aPath.Internal {
				if aPath.ContentURL == "" {
					var apiKeys []*path.APIKey
					if matched := r.config.APIKeys.Match(aPath.URI); matched != nil {
						aPath.APIKey = matched
						apiKeys = append(apiKeys, matched)
					}
					offset := len(routes)
					provider, err := r.repository.Registry().LookupProvider(ctx, &aPath.Path)
					if err != nil {
						return nil, nil, fmt.Errorf("failed to locate component provider: %w", err)
					}
					routes = r.appendCacheWarmupRoute(routes, aPath, provider)
					routes = r.appendCacheInvalidationRoute(routes, aPath, provider)
					if len(apiKeys) > 0 {
						for i := offset; i < len(routes); i++ {
							routes[i].ApiKeys = apiKeys
						}
					}
				}
				continue
			}
			if aPath.Method == http.MethodOptions {
				authoredOptions[aPath.URI] = true
			}
			var apiKeys []*path.APIKey
			paths = append(paths, &aPath.Path)
			if matched := r.config.APIKeys.Match(aPath.URI); matched != nil {
				aPath.APIKey = matched
				apiKeys = append(apiKeys, matched)
			}
			offset := len(routes)

			if aPath.ContentURL != "" {
				routes = append(routes, r.NewContentRoute(aPath)...)
			} else {
				provider, err := r.repository.Registry().LookupProvider(ctx, &aPath.Path)
				if err != nil {
					return nil, nil, fmt.Errorf("failed to locate component provider: %w", err)
				}

				r.EnsureCors(aPath)
				aRoute := r.NewRouteHandler(router.New(aPath, provider, r.repository.Registry(), r.repository.Auth(), r.config.Version, r.config.Logging, r.logger))
				routes = append(routes, aRoute)
				if aPath.Cors != nil {
					optionsPaths[aPath.URI] = append(optionsPaths[aPath.URI], aPath)
				}

				if !strings.HasPrefix(aPath.URI, r.config.APIPrefix) {
					continue
				}

				//	name := component.View.Ref
				//	if name == "" {
				//		name = component.View.Name
				//	}
				//	description := component.Description
				//	if description == "" {
				//		if aPath.Method == http.MethodGet {
				//			description = "Query data from " + name + " view; source: " + component.View.Source()
				//		} else {
				//			description = "Modify data in " + name + " view; destination: " + component.View.Table
				//		}
				//	}

				if r.mcpRegistry != nil && aPath.HasMCPIntegration() {
					r.buildMCPIntegrations(ctx, anItem, aPath, aRoute, provider)
				}

				routes = append(routes, r.NewViewMetaHandler(r.routeURL(r.config.Meta.ViewURI, aPath.URI), provider))
				key := r.routeURL(r.config.Meta.OpenApiURI, aPath.URI)
				openAPIs[key] = append(openAPIs[key], provider)
				allProviders = append(allProviders, provider)

				if !unique[aPath.URI] {
					unique[aPath.URI] = true
					//				//routes = append(routes, r.NewOpenAPIRoute(r.routeURL(r.config.Build.OpenApiURI, aPath.URI), r.repository, provider))
					routes = append(routes, r.NewStructRoute(r.routeURL(r.config.Meta.StructURI, aPath.URI), provider))
					routes = append(routes, r.NewStateRoute(r.routeURL(r.config.Meta.StateURI, aPath.URI), provider))
					routes = append(routes, r.NewMetricRoute(r.metricURL(r.config.Meta.MetricURI, aPath.URI)))
				}

				routes = r.appendCacheWarmupRoute(routes, aPath, provider)
				routes = r.appendCacheInvalidationRoute(routes, aPath, provider)
			}
			if len(apiKeys) > 0 { //update keys to all path derived routes
				for i := offset; i < len(routes); i++ {
					routes[i].ApiKeys = apiKeys
				}
			}
			// ---
			// ---

		}
	}

	for key, providers := range openAPIs {
		routes = append(routes, r.NewOpenAPIRoute(key, r.repository, providers...))
	}

	if strings.TrimSpace(r.config.Meta.OpenApiURI) != "" {
		routes = append(routes, r.NewOpenAPIAggregateRoute(r.config.Meta.OpenApiURI, r.repository, allProviders...))
		if strings.TrimSpace(r.config.Meta.DocURI) != "" {
			routes = append(routes, r.NewOpenAPIDocRoute(r.config.Meta.DocURI, r.config.Meta.OpenApiURI))
		}
	}

	for uri, paths := range optionsPaths {
		if !authoredOptions[uri] {
			routes = append(routes, r.NewOptionsRoute(uri, paths))
		}
	}

	if r.statusHandler != nil {
		routes = append(routes, r.NewStatusRoute())
	}

	routes = append(
		routes,
		r.NewConfigRoute(),
	)
	if strings.TrimSpace(r.config.Meta.MetricURI) != "" {
		routes = append(routes, r.NewGlobalMetricRoutes(r.config.Meta.MetricURI)...)
	}

	matchables := make([]matcher.Matchable, 0, len(routes))
	for _, route := range routes {
		matchables = append(matchables, route)
	}
	return matcher.NewMatcher(matchables), paths, nil
}

// buildMCPIntegrations isolates component initialization failures to the MCP
// integration that depends on them. The HTTP route remains registered and can
// report its own datasource error when called, while unrelated routes and MCP
// tools remain available.
func (r *Router) buildMCPIntegrations(ctx context.Context, item *path.Item, aPath *path.Path, aRoute *Route, provider *repository.Provider) {
	build := func(kind string, enabled bool, register func() error) {
		if !enabled {
			return
		}
		if integrationErr := register(); integrationErr != nil && r.logger != nil {
			r.logger.Warnc(ctx, "skipping unavailable MCP integration", "kind", kind, "method", aPath.Method, "uri", aPath.URI, "error", integrationErr)
		}
	}

	build("resource", aPath.MCPResource, func() error {
		return r.buildResourceIntegration(item, aPath, aRoute, provider)
	})
	build("template_resource", aPath.MCPTemplateResource, func() error {
		return r.buildTemplateResourceIntegration(item, aPath, aRoute, provider)
	})
	build("tool", aPath.MCPTool || len(aPath.MCPRoutes) > 0, func() error {
		return r.buildToolsIntegration(item, aPath, aRoute, provider)
	})
}

func (r *Router) appendCacheWarmupRoute(routes []*Route, aPath *path.Path, provider *repository.Provider) []*Route {
	if aPath.Method != http.MethodGet {
		return routes
	}
	if strings.TrimSpace(r.config.Meta.CacheWarmURI) == "" {
		return routes
	}
	return append(routes, r.NewWarmupRoute(r.routeURL(r.config.Meta.CacheWarmURI, aPath.URI), provider))
}

func (r *Router) NewContentRoute(aPath *path.Path) []*Route {
	if !strings.HasSuffix(aPath.Path.URI, "/") && !strings.HasSuffix(aPath.Path.URI, "*") {
		aPath.Path.URI += "/"
	}
	var result []*Route

	pathURI := aPath.Path.URI
	if strings.HasSuffix(pathURI, "/") {
		pathURI = pathURI[:len(pathURI)-1]
	}

	if strings.HasSuffix(pathURI, "/*") {
		pathURI = pathURI[:len(pathURI)-2]
	}

	contentPath := furl.Join(r.config.ContentURL, aPath.ContentURL)
	fileSever := http.FileServer(ahttp.New(afs.New(), contentPath))

	indexContentURL := furl.Join(contentPath, "index.html")
	if _, err := fs.Exists(context.Background(), indexContentURL); err == nil {
		result = r.addIndexRoute(indexContentURL, result)
	}

	defaultRoute := &Route{Path: &aPath.Path,
		cors: aPath.Cors,
		MCP:  &aPath.ModelContextProtocol,
		Meta: &aPath.Meta,
		Handler: func(ctx context.Context, response http.ResponseWriter, req *http.Request) {
			request := req.Clone(ctx)
			if index := strings.Index(request.URL.Path, pathURI); index != -1 {
				URI := request.RequestURI[index+len(pathURI):]
				if strings.Index(URI, ".") == -1 {
					URI = furl.Join(URI, "index.html")
				}
				request.URL.Path = URI
				request.RequestURI = request.URL.RequestURI()
			}
			fileSever.ServeHTTP(response, request)
			if aPath.Cors != nil {
				// CORS configuration was already resolved at router initialisation time.
				// Re-use the existing configuration instead of rebuilding it for every request
				// to avoid unnecessary allocations that may look like a memory leak under load.
				router.CorsHandler(req, aPath.Cors)(response)
			}
		}}
	result = append(result, defaultRoute)
	aWildcardPath := wildcardPath(aPath)
	var cors *path.Cors
	if aPath.Cors != nil {
		cors = r.combineCors(aPath)
	}
	route := &Route{Path: &aWildcardPath.Path, cors: cors, Handler: func(ctx context.Context, response http.ResponseWriter, req *http.Request) {
		request := req.Clone(ctx)
		if index := strings.Index(request.URL.Path, pathURI); index != -1 {
			URI := request.RequestURI[index+len(pathURI)+1:]
			request.URL.Path = URI
			request.RequestURI = request.URL.RequestURI()
		}

		fileSever.ServeHTTP(response, request)
		if cors != nil {
			router.CorsHandler(req, cors)(response)
		}
	}}
	result = append(result, route)
	return result
}

func (r *Router) addIndexRoute(indexContentURL string, result []*Route) []*Route {
	if content, err := fs.DownloadWithURL(context.Background(), indexContentURL); err == nil {
		result = append(result, &Route{Path: contract.NewPath("GET", "/"), Handler: func(ctx context.Context, response http.ResponseWriter, req *http.Request) {
			response.Header().Set("Content-Type", "text/html")
			response.Write(content)
		}})
		result = append(result, &Route{Path: contract.NewPath("GET", "/index.html"), Handler: func(ctx context.Context, response http.ResponseWriter, req *http.Request) {
			response.Header().Set("Content-Type", "text/html")
			response.Write(content)
		}})
	}
	return result
}

func (r *Router) NewOptionsRoute(uri string, paths []*path.Path) *Route {
	cors := r.combineCors(paths...)
	return &Route{
		Path:               contract.NewPath(http.MethodOptions, uri),
		cors:               cors,
		generatedPreflight: true,
		Handler: func(_ context.Context, response http.ResponseWriter, req *http.Request) {
			router.CorsHandler(req, cors)(response)
		},
	}
}

func (r *Router) EnsureCors(paths ...*path.Path) *path.Cors {
	cors := r.combineCors(paths...)
	for _, aPath := range paths {
		aPath.Cors = cors
	}
	return cors
}

func (r *Router) combineCors(paths ...*path.Path) *path.Cors {
	allowedMethods := []string{}
	cors := &path.Cors{AllowMethods: &allowedMethods}
	seenMethods := map[string]bool{}
	for _, aPath := range paths {
		var settings path.Cors
		if aPath.Cors != nil {
			settings = *aPath.Cors
		}
		settings.Inherit(r.config.CORS)
		if settings.AllowCredentials != nil {
			cors.AllowCredentials = settings.AllowCredentials
		}
		if settings.AllowHeaders != nil {
			cors.AllowHeaders = settings.AllowHeaders
		}
		if settings.ExposeHeaders != nil {
			cors.ExposeHeaders = settings.ExposeHeaders
		}
		if settings.AllowMethods != nil {
			for _, method := range *settings.AllowMethods {
				if !seenMethods[method] {
					allowedMethods = append(allowedMethods, method)
					seenMethods[method] = true
				}
			}
		}
		if settings.AllowOrigins != nil {
			cors.AllowOrigins = settings.AllowOrigins
		}
	}
	return cors
}

func wildcardPath(aPath *path.Path) *path.Path {
	ret := *aPath
	if !strings.HasSuffix(ret.URI, "*") {
		if !strings.HasSuffix(ret.URI, "/") {
			ret.URI += "/"
		}
		aPath.URI += "*"
	}

	if strings.HasSuffix(ret.URI, "*") {
		ret.URI = ret.URI[:len(ret.URI)-1]
	}

	return &ret
}
