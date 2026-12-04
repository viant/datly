package http

import (
	"context"
	"encoding/json"
	"log"
	stdhttp "net/http"
	"strings"
	"time"

	dexec "github.com/viant/datly/exec"
	internallog "github.com/viant/datly/internal/logging"
	"github.com/viant/datly/internal/readerlookup"
	"github.com/viant/datly/output"
	druntime "github.com/viant/datly/runtime"
	"github.com/viant/datly/spec"
	xexec "github.com/viant/xdatly/exec"
	legacyresponse "github.com/viant/xdatly/handler/response"
	xlogger "github.com/viant/xdatly/logger"
	xresponse "github.com/viant/xdatly/response"
)

const (
	datlyRequestMetricsHeader  = "Datly-Show-Metrics"
	datlyDebugHeaderValue      = "debug"
	datlyResponseHeaderMetrics = "Datly-Metrics"
	datlyServiceTimeHeader     = "Datly-Service-Time"
)

type Handler struct {
	authorization           *authorizationGate
	methodMismatchPolicy    string
	methodMismatchOverrides map[string]string
	pathSemantics           string
	serviceTimeHeader       string
	metrics                 *MetricsConfig
	metricPrefix            string
	metricPrefixes          []string
	async                   *asyncRoutes
	allowedSubnet           []string
	statusURI               string
	startTime               time.Time
	documents               *documentRoutes
	static                  []*staticRoute
	cors                    map[string]*corsPolicy
	warmup                  *warmupRoutes
	cacheInvalidation       *cacheRoutes
	warmupPrefix            string
	runtime                 *druntime.Runtime
	logger                  xlogger.Logger
	version                 string
	authorize               func(context.Context, *stdhttp.Request, dexec.ComponentTarget) error
}

func NewHandler(rt *druntime.Runtime, log xlogger.Logger, version string) *Handler {
	h := &Handler{
		runtime:   rt,
		logger:    log,
		version:   version,
		startTime: time.Now(),
		cors:      map[string]*corsPolicy{},
	}
	for _, endpoint := range rt.Routes() {
		policy, _ := newCORSPolicy(endpoint.CORS.Resolve(nil))
		h.cors[(spec.RouteRef{Method: endpoint.Method, Path: endpoint.Path}).String()] = policy
	}
	return h
}

func (h *Handler) ServeHTTP(writer stdhttp.ResponseWriter, req *stdhttp.Request) {
	if h == nil || h.runtime == nil {
		writer.WriteHeader(stdhttp.StatusInternalServerError)
		return
	}
	if owner := h.runtime.Observability(); owner != nil && owner.Recorder != nil && (internallog.Enabled(owner.Recorder) || owner.Recorder.HasRequestMetrics()) && !internallog.HTTPObserved(req.Context()) {
		serveHTTPObserved(writer, req, h.version, h.serveHTTP, func(ctx context.Context, e *xexec.Context) { internallog.LogHTTP(owner.Recorder, ctx, e) })
		return
	}
	h.serveHTTP(writer, req)
}

func (h *Handler) serveHTTP(writer stdhttp.ResponseWriter, req *stdhttp.Request) {
	if owner := h.runtime.Observability(); owner != nil && owner.Recorder != nil {
		if route, ok := h.runtime.RouteByMethodPath(req.Method, h.routingPath(req)); ok {
			internallog.RegisterHTTPCompletion(req.Context(), func() func(time.Time, int, bool) {
				return owner.Recorder.BeginRequest(spec.RouteRef{Method: route.Method, Path: route.Path}, time.Now())
			})
		}
	}

	if !h.allowsRemote(req) {
		writer.WriteHeader(stdhttp.StatusForbidden)
		return
	}
	authorizedRequest, authorizationErr := h.authorizeHTTP(req)
	if authorizationErr != nil {
		recordHTTPError(req.Context(), authorizationErr)
		code := authorizationErrorStatus(authorizationErr)
		message := stdhttp.StatusText(code)
		writeJSON(writer, code, xresponse.Status{Status: "error", Message: message, Error: message})
		return
	}
	req = authorizedRequest
	if h.serveStatus(writer, req) {
		return
	}
	if h.serveMetricReporting(writer, req) {
		return
	}
	if h.documents != nil && h.serveDocuments(writer, req) {
		return
	}
	if h.cacheInvalidation != nil && h.serveCacheInvalidation(writer, req) {
		return
	}
	if h.warmup != nil && h.serveWarmup(writer, req) {
		return
	}
	if h.serveStatic(writer, req) {
		return
	}
	var handled bool
	writer, handled = h.serveCORS(writer, req)
	if handled {
		return
	}
	escapedPath := h.routingPath(req)
	if methods := h.runtime.AllowedMethodsForPath(escapedPath); len(methods) == 0 {
		if h.warmupPrefix != "" && (escapedPath == h.warmupPrefix || strings.HasPrefix(escapedPath, h.warmupPrefix+"/")) {
			writeWarmupNotFound(writer)
			return
		}
		writeJSON(writer, stdhttp.StatusNotFound, xresponse.Status{
			Status:  "error",
			Message: "not found",
			Error:   "not found",
		})
		return
	} else if _, ok := h.runtime.RouteByMethodPath(req.Method, escapedPath); !ok {
		policy := h.methodMismatchPolicy
		if override, ok := h.methodMismatchOverrides[req.Method+" "+escapedPath]; ok {
			policy = override
		}
		if policy == "not-found" {
			writeJSON(writer, stdhttp.StatusNotFound, xresponse.Status{Status: "error", Message: "not found", Error: "not found"})
			return
		}
		writer.Header().Set("Allow", strings.Join(methods, ", "))
		writeJSON(writer, stdhttp.StatusMethodNotAllowed, xresponse.Status{
			Status:  "error",
			Message: "method not allowed",
			Error:   "method not allowed",
		})
		return
	}
	if !h.canHandle(req) {
		writeJSON(writer, stdhttp.StatusForbidden, xresponse.Status{
			Status:  "error",
			Message: "forbidden",
			Error:   "forbidden",
		})
		return
	}
	if h.authorize != nil {
		target, ok := h.runtime.ComponentTargetByMethodPath(req.Method, escapedPath)
		if !ok {
			writeJSON(writer, stdhttp.StatusNotFound, xresponse.Status{Status: "error", Message: "not found", Error: "not found"})
			return
		}
		if err := h.authorize(req.Context(), req, target); err != nil {
			recordHTTPError(req.Context(), err)
			statusCode := xresponse.ErrorStatusCode(err, stdhttp.StatusForbidden)
			message := dexec.ErrorMessage(err, statusCode)
			writeJSON(writer, statusCode, xresponse.Status{Status: "error", Message: message, Error: message})
			return
		}
	}

	started := time.Now()
	ctx := req.Context()
	if !internallog.HTTPObserved(ctx) {
		ctx = context.WithValue(ctx, xexec.ContextKey, xexec.NewContext(req.Method, req.RequestURI, req.Header, h.version))
	}
	ctx = dexec.CaptureOutputSelection(ctx)
	ctx = dexec.CaptureContracts(ctx)
	asyncRoute := h.asyncRoute(req)
	var asyncService AsyncService
	if asyncRoute != nil {
		var release func()
		var err error
		ctx, asyncService, release, err = h.async.admission.Begin(ctx)
		if err != nil {
			writeJSON(writer, stdhttp.StatusServiceUnavailable, xresponse.Status{Status: "error", Message: err.Error(), Error: err.Error()})
			return
		}
		defer release()
		body := req.Body
		if body != nil {
			stop := context.AfterFunc(ctx, func() { _ = body.Close() })
			defer stop()
		}
	}
	pathParams, _ := h.runtime.MatchPathParams(req.Method, escapedPath)
	onDemand := false
	if route, ok := h.runtime.RouteByMethodPath(req.Method, escapedPath); ok && asyncRoute == nil {
		onDemand = route.RequestBodyMode == spec.RequestBodyOnDemand
	}
	requestScope, scopeErr := newHTTPRequestScope(req, pathParams, onDemand)
	if scopeErr != nil {
		recordHTTPError(ctx, scopeErr)
		if h.logger != nil {
			h.logger.Error("HTTP request preparation failed", "error", scopeErr)
		} else {
			log.Printf("HTTP request preparation failed: %+v", scopeErr)
		}
		code := classifyRequestError(scopeErr)
		message := stdhttp.StatusText(code)
		writeJSON(writer, code, xresponse.Status{Status: "error", Message: message, Error: message})
		return
	}
	defer func() {
		if err := requestScope.Close(); err != nil && h.logger != nil {
			h.logger.Error("failed to clean up HTTP request scope", "error", err)
		}
	}()
	target, found := h.runtime.ComponentTargetByMethodPath(req.Method, escapedPath)
	if !found {
		writeJSON(writer, stdhttp.StatusNotFound, xresponse.Status{Status: "error", Message: "not found"})
		return
	}
	effective, contractErr := h.runtime.ResolveContract(ctx, target, requestScope)
	if contractErr != nil {
		code := xresponse.ErrorStatusCode(contractErr, stdhttp.StatusInternalServerError)
		if body, declared := xresponse.ErrorBody(contractErr); declared {
			writeJSON(writer, code, body)
		} else {
			writeJSON(writer, code, xresponse.Status{Status: "error", Message: dexec.ErrorMessage(contractErr, code)})
		}
		return
	}
	dexec.PublishContract(ctx, target, effective)
	// Reject an unsupported representation before executing a reader or writer.
	// In particular, a JSON-only public projection must not be bypassed by
	// requesting CSV/XML/XLSX after a mutation has already been committed.
	contract, formatErr := h.runtime.ResolveOutputByRoute(ctx, req.Method, escapedPath)
	if formatErr != nil {
		h.writeOutputError(req.Context(), writer, formatErr)
		return
	}
	if !contract.TransportReady() {
		if source, ok := contract.FormatSelector(); ok && source.Kind == "header" {
			writer.Header().Add("Vary", "Accept")
		}
		format, selectedErr := h.outputFormatWithDefault(req, contract)
		if selectedErr == nil && format != "json" && format != "tabular" {
			_, selectedErr = contract.Wire(format)
		}
		if selectedErr != nil {
			code := xresponse.ErrorStatusCode(selectedErr, stdhttp.StatusNotAcceptable)
			message := stdhttp.StatusText(code)
			writeJSON(writer, code, xresponse.Status{Status: "error", Message: message, Error: message})
			return
		}
	}
	if asyncRoute == nil && contract.NativePhysicalMissNullData(target.Route) {
		ctx = readerlookup.WithHTTPRoot(ctx, target.Component, target.Route)
	}
	var actual any
	var execErr error
	if asyncRoute != nil {
		asyncRoute, execErr = h.prepareAsyncRoute(ctx, req, asyncRoute)
		if execErr == nil {
			actual, execErr = asyncRoute.execute(ctx, req, escapedPath, requestScope, asyncService)
		}
	} else {
		actual, execErr = h.runtime.ExecuteRoute(ctx, req.Method, escapedPath, requestScope)
	}
	recordHTTPError(ctx, execErr)
	if h.logger != nil {
		if execErr != nil {
			h.logger.Error("HTTP route execution failed", "error", execErr)
		} else {
			h.logger.Debug("HTTP route dispatched through handler engine")
		}
	} else if execErr != nil {
		log.Printf("HTTP route execution failed: %+v", execErr)
	}
	execCtx := xexec.GetContext(ctx)
	statusCode := stdhttp.StatusOK
	if execErr != nil {
		if explicit := xresponse.ErrorStatusCode(execErr, 0); explicit != 0 {
			statusCode = explicit
		} else if execCtx != nil && execCtx.StatusCode != 0 && execCtx.StatusCode != stdhttp.StatusInternalServerError {
			statusCode = execCtx.StatusCode
		} else {
			statusCode = classifyRequestError(execErr)
		}
	} else if execCtx != nil && execCtx.StatusCode != 0 {
		statusCode = execCtx.StatusCode
	}
	legacyEnvelopeTextType := false
	publicBody, hasPublicBody := xresponse.ErrorBody(execErr)
	if hasPublicBody {
		actual = publicBody
		if actual == nil {
			actual = json.RawMessage("null")
		}
	}
	if execErr != nil && !hasPublicBody {
		message := dexec.ErrorMessage(execErr, statusCode)
		legacy, applicable, err := contract.HTTPErrorEnvelopeForRoute(ctx, target.Route, message, statusCode, execErr)
		if err != nil {
			h.writeOutputError(ctx, writer, err)
			return
		}
		if applicable {
			legacyEnvelopeTextType = !isJSONReaderDenial(req.Method, execErr, statusCode)
			actual = legacy
		} else if fallback, owned := readerlookup.Fallback(execErr, statusCode); owned {
			actual = fallback
		} else {
			// Reuse typed binding provenance for responses without a declared envelope.
			if safe, ok := output.BindingFailureMessage(execErr, statusCode); ok {
				message = safe
			}
			actual = xresponse.Status{
				Status:  "error",
				Message: message,
				Error:   message,
			}
		}
	}
	if h.serviceTimeHeader != "" {
		writer.Header().Set(h.serviceTimeHeader, time.Since(started).String())
	}
	h.publishMetricsHeaders(writer, req, execCtx)
	if response, ok := actual.(xresponse.Response); ok {
		writeResponse(writer, statusCode, hasExplicitStatusCode(execCtx, execErr), response, req)
		return
	}
	if execErr != nil {
		if hasPublicBody && h.writeTypedErrorOutput(ctx, writer, req, target, statusCode, actual, contract) {
			return
		}
		h.writeHTTPErrorJSON(ctx, writer, req, statusCode, actual, contract, legacyEnvelopeTextType)
		return
	}
	h.writeEncoded(ctx, writer, req, statusCode, actual)
}

// Reader denials retain their JSON media type even when encoded using the
// component's legacy status envelope. Other synthesized errors keep text/plain.
func isJSONReaderDenial(method string, err error, statusCode int) bool {
	if _, classified := readerlookup.Fallback(err, statusCode); classified {
		return true
	}
	if (method != stdhttp.MethodGet && method != stdhttp.MethodHead) ||
		(statusCode != stdhttp.StatusForbidden && statusCode != stdhttp.StatusNotFound) {
		return false
	}
	// Match the direct public business error selected by the envelope encoder.
	explicit, ok := err.(*legacyresponse.Error)
	return ok && explicit != nil && explicit.Code == statusCode && explicit.Message != ""
}

func (h *Handler) canHandle(req *stdhttp.Request) bool {
	if h == nil || h.runtime == nil || req == nil {
		return false
	}
	route, ok := h.runtime.RouteByMethodPath(req.Method, h.routingPath(req))
	if !ok || route == nil {
		return true
	}
	if route.APIKeyHeader == "" {
		return true
	}
	return (APIKey{Value: route.APIKeyValue}).matchesValue(req.Header.Get(route.APIKeyHeader))
}
