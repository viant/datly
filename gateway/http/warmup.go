package http

import (
	"context"
	"fmt"
	stdhttp "net/http"
	"net/url"
	"strings"
	"time"

	dexec "github.com/viant/datly/exec"
	druntime "github.com/viant/datly/runtime"
	"github.com/viant/datly/runtime/route"
	"github.com/viant/datly/spec"
	xexec "github.com/viant/xdatly/exec"
)

func writeWarmupNotFound(writer stdhttp.ResponseWriter) {
	writeJSON(writer, stdhttp.StatusNotFound, map[string]string{
		"status":  "error",
		"message": "No warmup target is configured for this route.",
	})
}

type warmupRoute struct {
	ownerPath, strippedPrefix string
	template                  *route.PathTemplate
	target                    dexec.ComponentTarget
	operation                 *druntime.Warmup
	run                       func(context.Context) (int, error)
	credentials               []string
	cors                      *corsPolicy
	apiKeyHeader, apiKeyValue string
}

type warmupRoutes struct {
	prefix   string
	matches  []*warmupRoute
	routes   map[string]*warmupRoute
	policy   WarmupConfig
	lifetime *WarmupLifetime
}

type WarmupResult struct {
	Target string `json:"target"`
	Groups int    `json:"groups"`
	Status string `json:"status"`
	// TraceID and Elapsed describe the operation without changing the HTTP payload.
	TraceID string        `json:"-"`
	Elapsed time.Duration `json:"-"`
}

func newWarmupRoutes(rt *druntime.Runtime, c Config) (*warmupRoutes, error) {
	prefix := strings.TrimSuffix(c.Meta.CacheWarmURI, "/")
	apiPrefix := strings.TrimSuffix(c.APIPrefix, "/")
	for _, path := range []string{prefix, apiPrefix} {
		if path == "" {
			continue
		}
		parsed, err := url.Parse(path)
		if err != nil || !strings.HasPrefix(path, "/") || parsed.RawQuery != "" || parsed.Fragment != "" || strings.ContainsAny(path, "{}%*") {
			return nil, fmt.Errorf("invalid HTTP prefix %q", path)
		}
	}
	if prefix == "" || prefix == apiPrefix {
		return nil, fmt.Errorf("warmup prefix must be distinct")
	}
	result := &warmupRoutes{prefix: prefix, routes: map[string]*warmupRoute{}}
	owners := map[string]string{}
	for _, endpoint := range rt.WarmupRoutes() {
		if !strings.EqualFold(endpoint.Method, "GET") {
			continue
		}
		suffix := endpoint.Path
		strippedPrefix := ""
		if endpoint.Path == apiPrefix || strings.HasPrefix(endpoint.Path, apiPrefix+"/") {
			strippedPrefix = apiPrefix
			suffix = strings.TrimPrefix(endpoint.Path, apiPrefix)
		} else if !endpoint.Internal {
			continue
		}
		target, ok := rt.WarmupTarget(endpoint.Path)
		if !ok {
			continue
		}
		operation, err := rt.NewWarmup(target)
		if err != nil {
			return nil, err
		}
		credentials, err := operation.CredentialHeaders()
		if err != nil {
			return nil, err
		}
		policy, err := newCORSPolicy(c.routeCORS(endpoint))
		if err != nil {
			return nil, err
		}
		path := prefix + suffix
		template, err := route.CompilePathTemplate(path)
		if err != nil {
			return nil, err
		}
		shape := template.Shape()
		if previous, exists := owners[shape]; exists {
			return nil, fmt.Errorf("warmup path %s collides for GET %s and GET %s", shape, previous, endpoint.Path)
		}
		owners[shape] = endpoint.Path
		for _, previous := range result.matches {
			if previous.strippedPrefix != strippedPrefix && template.Overlaps(previous.template) {
				return nil, fmt.Errorf("overlapping warmup paths %s and %s for GET %s and GET %s", previous.template.Path(), path, previous.ownerPath, endpoint.Path)
			}
		}
		if len(rt.AllowedMethodsForPath(path)) > 0 {
			return nil, fmt.Errorf("warmup route collides with component route %s", path)
		}
		entry := &warmupRoute{ownerPath: endpoint.Path, strippedPrefix: strippedPrefix, template: template, target: target, operation: operation, credentials: credentials, cors: policy, apiKeyHeader: endpoint.APIKeyHeader, apiKeyValue: endpoint.APIKeyValue}
		result.routes[path] = entry
		result.matches = append(result.matches, entry)
	}
	if c.Warmup != nil {
		for owner, plan := range c.Warmup.Plans {
			if err := result.addPlan(rt, c, apiPrefix, owner, plan); err != nil {
				return nil, err
			}
		}
	}
	if len(result.routes) == 0 {
		return nil, nil
	}
	for _, endpoint := range rt.Routes() {
		if endpoint.Path == prefix || strings.HasPrefix(endpoint.Path, prefix+"/") {
			return nil, fmt.Errorf("warmup namespace collides with component route %s", endpoint.Path)
		}
	}
	if c.Warmup == nil || !c.Warmup.Lifetime.available() || c.Warmup.Authorize == nil || c.Warmup.Timeout <= 0 {
		return nil, fmt.Errorf("HTTP warmup requires server lifetime, positive timeout and administrator authorization")
	}
	result.policy = *c.Warmup
	result.lifetime = c.Warmup.Lifetime
	return result, nil
}

func (w *warmupRoutes) addPlan(rt *druntime.Runtime, c Config, apiPrefix string, owner spec.RouteRef, plan WarmupPlan) error {
	if plan == nil || owner.Method != "GET" || strings.ContainsAny(owner.Path, "{}%*") ||
		!strings.HasPrefix(owner.Path, apiPrefix+"/") {
		return fmt.Errorf("warmup plan requires an exact GET route within the API prefix: %s", owner.String())
	}
	target, ok := rt.ComponentTargetByMethodPath(owner.Method, owner.Path)
	if !ok || target.Route != owner {
		return fmt.Errorf("warmup plan route is not registered: %s", owner.String())
	}
	endpoint, _ := rt.RouteByMethodPath(owner.Method, owner.Path)
	path := w.prefix + strings.TrimPrefix(owner.Path, apiPrefix)
	template, err := route.CompilePathTemplate(path)
	if err != nil {
		return err
	}
	for _, native := range w.matches {
		if template.Overlaps(native.template) {
			return fmt.Errorf("warmup plan %s overlaps the reader warmup for %s", owner.String(), native.ownerPath)
		}
	}
	if w.routes[path] != nil || len(rt.AllowedMethodsForPath(path)) > 0 {
		return fmt.Errorf("warmup plan route collides at %s", path)
	}
	cors, err := newCORSPolicy(c.routeCORS(endpoint))
	if err != nil {
		return err
	}
	w.routes[path] = &warmupRoute{target: target, cors: cors, apiKeyHeader: endpoint.APIKeyHeader, apiKeyValue: endpoint.APIKeyValue,
		run: func(ctx context.Context) (int, error) {
			options := dexec.ReaderOptionsFromContext(ctx)
			options.RefreshCache = true
			return plan(options.Context(ctx), rt)
		},
	}
	return nil
}

func (h *Handler) serveWarmup(writer stdhttp.ResponseWriter, req *stdhttp.Request) bool {
	w := h.warmup
	path := h.routingPath(req)
	if path != w.prefix && !strings.HasPrefix(path, w.prefix+"/") {
		return false
	}
	endpoint := w.routes[path]
	if endpoint == nil {
		for _, candidate := range w.matches {
			if _, matched, err := candidate.template.MatchEscapedPath(path); err == nil && matched {
				// Respect exact component routes that shadow an eligible template.
				owner, ok := h.runtime.WarmupRoute(candidate.strippedPrefix + strings.TrimPrefix(path, w.prefix))
				if ok && owner.Path == candidate.ownerPath {
					endpoint = candidate
					break
				}
			}
		}
	}
	if endpoint == nil {
		writeWarmupNotFound(writer)
		return true
	}
	preflight := req.Method == "OPTIONS" && req.Header.Get("Origin") != "" && req.Header.Get("Access-Control-Request-Method") != ""
	if preflight {
		if req.Header.Get("Access-Control-Request-Method") == "POST" && endpoint.cors.apply(writer, req, "POST", true) {
			writer.WriteHeader(204)
		} else {
			writer.WriteHeader(403)
		}
		return true
	}
	endpoint.cors.apply(writer, req, "POST", false)
	if req.Method != "POST" {
		writer.Header().Set("Allow", "POST")
		writer.WriteHeader(405)
		return true
	}
	if req.Context().Err() != nil {
		writer.WriteHeader(408)
		return true
	}
	ctx, finish, accepted := w.lifetime.begin(w.policy.Timeout)
	if !accepted {
		writer.WriteHeader(503)
		return true
	}
	defer finish()
	// Accepted work owns its lifetime and mutable execution state. Do not retain
	// the caller's context, credentials, or cancellation through request tracing.
	execution := xexec.New(xexec.WithMethod(req.Method), xexec.WithURI(path), xexec.WithTraceResource("datly", h.version))
	ctx = xexec.WithContext(ctx, execution)
	snapshot := w.snapshot(ctx, req, endpoint)
	readSelection := func() ([]druntime.WarmupCaseSelector, error) {
		if req.Body == nil || req.Body == stdhttp.NoBody {
			return nil, nil
		}
		// A stalled upload must release the server-owned warmup lifetime on shutdown or timeout.
		done := make(chan struct{})
		stop := context.AfterFunc(ctx, func() {
			defer close(done)
			_ = stdhttp.NewResponseController(writer).SetReadDeadline(time.Now())
			_ = req.Body.Close()
		})
		defer func() {
			if !stop() {
				<-done
			}
		}()
		return decodeWarmupSelection(stdhttp.MaxBytesReader(writer, req.Body, 8192))
	}
	result, status, err := endpoint.execute(ctx, w.policy, snapshot, readSelection, h.logger)
	result.Elapsed = time.Since(execution.StartTime)
	if err != nil && h.logger != nil {
		h.logger.Error("HTTP cache warmup failed", "reqTraceId", result.TraceID, "target", result.Target, "error", err)
	}
	if w.policy.Completed != nil {
		w.policy.Completed(result, err)
	}
	writeJSON(writer, status, result)
	return true
}
