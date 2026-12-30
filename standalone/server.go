// Package standalone composes source-backed applications and owns their listeners.
package standalone

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/viant/bindly/locator"
	"github.com/viant/bindly/resource"
	"github.com/viant/datly/application"
	"github.com/viant/datly/bootstrap/connector"
	dexec "github.com/viant/datly/exec"
	gateway "github.com/viant/datly/gateway/http"
	"github.com/viant/datly/internal/httpserver"
	internallog "github.com/viant/datly/internal/logging"
	mcpserver "github.com/viant/datly/mcp/server"
	authprovider "github.com/viant/datly/runtime/auth/provider"
	handlerprovider "github.com/viant/datly/runtime/handler/provider"
	"github.com/viant/datly/spec"
	sqlreader "github.com/viant/datly/sql/reader"
	"github.com/viant/datly/standalone/config"
	"github.com/viant/mcp/server/auth"
	"github.com/viant/x"
	xmodule "github.com/viant/x/module"
	xshape "github.com/viant/x/shape"
	xauth "github.com/viant/xdatly/auth"
	xcodec "github.com/viant/xdatly/codec"
	xdiffer "github.com/viant/xdatly/differ"
	xexec "github.com/viant/xdatly/exec"
	xlogger "github.com/viant/xdatly/logger"
	xmbus "github.com/viant/xdatly/mbus"
	"maps"
)

type Options struct {
	// WarmupPlans adds linked operations to the configured Datly admin warmup
	// endpoint. Config.Warmup continues to own administrator authorization.
	WarmupPlans map[spec.RouteRef]gateway.WarmupPlan
	// AuthorizationProviders are trusted identity adapters referenced by HTTP policy configuration.
	AuthorizationProviders map[string]gateway.AuthorizationProvider
	// HTTPMiddleware is statically supplied by the embedding process. It wraps
	// every HTTP and MCP listener without changing component schemas or claims.
	HTTPMiddleware func(http.Handler) http.Handler
	// LinkedArtifact is trusted immutable executable provenance, supplied by the
	// deployment build. It is independent of Config.Version and reload counters.
	LinkedArtifact *dexec.LinkedArtifact
	// LinkedOutputRepresentations binds static metadata to linked output plans.
	// The exact route verifies component identity. Each binding applies to the
	// component's shared output plan across all its routes. Use the canonical
	// field types, options, and visibility tags when supplying field names.
	// A caller-selected output contract takes precedence over this static
	// representation under the runtime's existing presentation rules.
	LinkedOutputRepresentations map[dexec.ComponentTarget]*xshape.Representation
	// ReaderRelationDependencies supplies static sibling ordering to the
	// linked reader selected by each exact component and route. The reader
	// plan is shared by all routes of that component.
	ReaderRelationDependencies map[dexec.ComponentTarget][]sqlreader.RelationDependency
	// Deprecated: MCP calls do not require component wire metadata. Setting
	// this option fails MCP construction; use server-owned resource resolution.
	RequireComponentBinding bool
	// ToolMetadata supplies optional host annotations without replacing native
	// contracts. The former component wire-binding annotation is unsupported.
	ToolMetadata func(context.Context, dexec.ComponentTarget) (map[string]interface{}, error)
	// InvocationDiffer is the trusted host comparator bound to component contracts
	// and lifecycle hooks. Nil preserves the missing-capability behavior.
	InvocationDiffer xdiffer.Differ
	// InvocationLogger is the trusted host logger statically bound to component
	// contracts and lifecycle hooks. It is separate from bootstrap diagnostics.
	InvocationLogger xlogger.Logger
	// InvocationMessageBus is a trusted host capability. Components cannot
	// replace it through ordinary application providers.
	InvocationMessageBus xmbus.Service
	// Codecs supplies named application codec factories; built-in names are reserved.
	Codecs map[string]xcodec.Factory
	// Providers supplies immutable application-owned capabilities to every
	// linked component. The caller owns their lifecycle.
	Providers []locator.Provider
	// DefaultAuthenticator is the application-owned credential implementation.
	// It may invoke generated components through the current handler session.
	DefaultAuthenticator xauth.Authenticator
	// Async supplies trusted authorization and optional AFS callbacks for Config.Jobs.
	Async     *AsyncOptions
	Workspace *xmodule.Workspace
	// Holders are concrete component declarations emitted into a custom build.
	// Runtime package names still come exclusively from Config.GoBootstrap.
	Holders []any
	// RequireLinked rejects Go holder source that is absent from the executable's
	// runtime typelinks. Custom commands enable it; direct authoring tests may not.
	RequireLinked bool
	// MCPResourceAuthorizer uses the linked deployment's existing token/scope
	// verifier for protected embedded resources. Nil denies protected skill reads.
	MCPResourceAuthorizer auth.ResourceAuthorizer
	// MCPBackendForFrontend is a trusted host OAuth client. It is never loaded
	// from a component or exposed in the MCP catalog.
	MCPBackendForFrontend *auth.BackendForFrontend
	// Config is transferred to the server; callers must not mutate it after New.
	Config *config.Config
	// Registry supplies compiled package exports, including typed handler bridges.
	// Resources supplies immutable named filesystems for configured static mounts.
	Resources   *resource.Store
	Registry    *x.Registry
	Diagnostics io.Writer
}

type Server struct {
	httpMiddleware        func(http.Handler) http.Handler
	httpHandler           http.Handler
	mcpResourceAuthorizer auth.ResourceAuthorizer
	mcpBackendForFrontend *auth.BackendForFrontend
	ready                 chan struct{}
	addresses             []string
	manager               *application.Manager
	source                *source
	servers               []*http.Server
	listeners             []net.Listener
	running               atomic.Bool
	shutdown              sync.Once
	done                  chan struct{}
	shutdownErr           error
	requests              sync.WaitGroup
	serving               sync.WaitGroup
	cancel                context.CancelFunc
	mu                    sync.Mutex
	closed                bool
}

func New(ctx context.Context, options Options) (_ *Server, err error) {
	if ctx == nil {
		return nil, fmt.Errorf("standalone context is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	resolvedConfig, resolveErr := options.Config.ResolveConstants()
	if resolveErr != nil {
		return nil, resolveErr
	}
	options.Config = resolvedConfig
	if err := options.Config.Validate(); err != nil {
		return nil, err
	}
	if len(options.WarmupPlans) != 0 && options.Config.Warmup == nil {
		return nil, fmt.Errorf("linked warmup plans require Warmup configuration")
	}
	if len(options.Config.MessageBus) != 0 {
		if options.InvocationMessageBus != nil {
			return nil, fmt.Errorf("MessageBus configuration and InvocationMessageBus are mutually exclusive")
		}
		options.InvocationMessageBus, err = newAWSMessageBus(options.Config.MessageBus)
		if err != nil {
			return nil, err
		}
	}
	if options.Config.Jobs != nil && (options.Async == nil || options.Async.Authorize == nil) {
		return nil, fmt.Errorf("standalone Jobs requires linked Async.Authorize; no default authorization is installed")
	}
	if options.Config.Jobs == nil && options.Async != nil {
		return nil, fmt.Errorf("linked Async options require Jobs configuration")
	}
	providers := append([]locator.Provider(nil), options.Providers...)
	var jwtProvider *authprovider.Service
	if options.Config.JwtSigner != nil || options.Config.Cognito != nil || options.Config.Firebase != nil || options.DefaultAuthenticator != nil {
		service, authErr := authprovider.New(ctx, authprovider.Config{
			Default: options.DefaultAuthenticator, JWTValidator: options.Config.JWTValidator, JWTSigner: options.Config.JwtSigner,
			Cognito: options.Config.Cognito, Firebase: options.Config.Firebase,
		})
		if authErr != nil {
			return nil, authErr
		}
		jwtProvider = service
	} else if options.Config.JWTValidator != nil {
		service, authErr := authprovider.NewVerifier(ctx, options.Config.JWTValidator)
		if authErr != nil {
			return nil, authErr
		}
		jwtProvider = service
	}
	if options.LinkedArtifact != nil {
		artifact := *options.LinkedArtifact
		if err := artifact.Validate(); err != nil {
			return nil, err
		}
		options.LinkedArtifact = &artifact
	}
	s := &Server{httpMiddleware: options.HTTPMiddleware, source: &source{authorizationProviders: maps.Clone(options.AuthorizationProviders), Workspace: options.Workspace, config: options.Config, resources: options.Resources, holders: append([]any(nil), options.Holders...), invocationLogger: options.InvocationLogger, invocationDiffer: options.InvocationDiffer, invocationMessageBus: options.InvocationMessageBus, providers: providers, requireLinked: options.RequireLinked || options.Holders != nil,
		linkedArtifact: options.LinkedArtifact, linkedOutputRepresentations: maps.Clone(options.LinkedOutputRepresentations), readerRelationDependencies: cloneReaderRelationDependencies(options.ReaderRelationDependencies), requireComponentBinding: options.RequireComponentBinding, toolMetadata: options.ToolMetadata}, done: make(chan struct{}), ready: make(chan struct{}), mcpResourceAuthorizer: options.MCPResourceAuthorizer, mcpBackendForFrontend: options.MCPBackendForFrontend}
	s.source.warmupPlans = maps.Clone(options.WarmupPlans)
	s.source.codecFactories, err = normalizeCodecs(options.Codecs)
	if err != nil {
		return nil, err
	}
	types, err := s.source.init(ctx, options.Registry)
	if err != nil {
		return nil, err
	}
	if jwtProvider != nil {
		jwtProvider = jwtProvider.WithJWTVerification(s.source.jwtAuth.VerifyIdentity)
		s.source.providers = append(s.source.providers, handlerprovider.Static(xauth.ProviderKind, jwtProvider))
	}
	if options.Config.Const != nil {
		if err = s.source.validateConstants(ctx, types); err != nil {
			return nil, err
		}
	}
	connections, err := connector.Open(ctx, options.Config.Connectors, options.Config.Connector)
	if err != nil {
		return nil, err
	}
	s.source.connections = connections
	defer func() {
		if err != nil {
			if s.manager != nil {
				_ = s.manager.Shutdown(context.Background())
			}
			_ = s.source.caches.Close()
			_ = connections.Close()
		}
	}()
	logger := serviceLogger(options.Diagnostics)
	if options.Diagnostics != nil {
		s.source.logger = logger
	}
	async, err := s.source.async(ctx, options.Async, logger)
	if err != nil {
		return nil, err
	}
	observation, err := s.source.services(ctx, logger)
	if err != nil {
		return nil, err
	}
	managerOptions := []application.Option{application.WithObservability(observation)}
	if async != nil {
		managerOptions = append(managerOptions, application.WithAsync(*async))
	}
	s.manager, err = application.New(types, managerOptions...)
	if err != nil {
		if observation.OTel != nil {
			cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = observation.OTel.Exporter.Shutdown(cleanup)
		}
		return nil, err
	}
	s.httpHandler = s.manager
	if s.httpMiddleware != nil {
		s.httpHandler = s.httpMiddleware(s.httpHandler)
		if s.httpHandler == nil {
			return nil, fmt.Errorf("standalone HTTP middleware returned a nil handler")
		}
	}
	return s, nil
}

// Reload reads the full authored source set again. Only Manager publishes it.
// Endpoint, credentials, connectors and other startup options are lifetime-fixed.
func (s *Server) Reload(ctx context.Context, revision uint64) error {
	if s == nil {
		return fmt.Errorf("standalone server is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return application.ErrClosed
	}
	return s.manager.Reload(ctx, application.Request{Revision: revision, Compile: s.source.compile})
}

// Serve binds every endpoint, publishes a complete initial generation and then
// serves. Readiness output contains only listener addresses, never configuration.
// The caller supplies signal cancellation; this package installs no global handlers.
func (s *Server) Serve(ctx context.Context, output io.Writer) (err error) {
	if s == nil || ctx == nil {
		return fmt.Errorf("standalone server and context are required")
	}
	if !s.running.CompareAndSwap(false, true) {
		return fmt.Errorf("standalone server may only serve once")
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), s.source.config.Endpoint.ShutdownTimeout())
		defer cancel()
		err = errors.Join(err, s.Shutdown(shutdownCtx))
	}()
	if err = s.prepare(ctx); err != nil {
		return err
	}
	completed := make(chan error, len(s.servers))
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return application.ErrClosed
	}
	for index, server := range s.servers {
		listener := s.listeners[index]
		s.serving.Add(1)
		go func() { defer s.serving.Done(); completed <- server.Serve(listener) }()
		s.addresses = append(s.addresses, listener.Addr().String())
	}
	close(s.ready)
	s.mu.Unlock()
	if output != nil {
		for index, listener := range s.listeners {
			protocol := "HTTP"
			if index > 0 {
				protocol = "MCP"
			}
			if _, err = fmt.Fprintf(output, "%s listening on %s\n", protocol, listener.Addr()); err != nil {
				return err
			}
		}
	}
	select {
	case <-ctx.Done():
		return nil
	case err = <-completed:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

// WaitReady returns owned listener addresses only after successful publication.
// The first address is HTTP; callers never need to parse diagnostic output.
func (s *Server) WaitReady(ctx context.Context) ([]string, error) {
	if s == nil || ctx == nil {
		return nil, fmt.Errorf("server and readiness context are required")
	}
	select {
	case <-s.ready:
		return append([]string(nil), s.addresses...), nil
	case <-s.done:
		return nil, fmt.Errorf("server stopped before readiness")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Metadata snapshots the published application generation, not source files.
func (s *Server) Metadata(ctx context.Context) (*application.Metadata, error) {
	return s.manager.Metadata(ctx)
}

// InvokeComponent runs a linked component in the currently published
// generation without starting an HTTP listener. Reload must publish the first
// generation before an in-process caller invokes a component.
func (s *Server) InvokeComponent(ctx context.Context, request dexec.ComponentRequest) (any, error) {
	if s == nil || s.manager == nil {
		return nil, fmt.Errorf("standalone server is required")
	}
	return s.manager.InvokeComponent(ctx, request)
}

func (s *Server) prepare(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return application.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	requestCtx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	endpoint := s.source.config.Endpoint
	address, _ := endpoint.ListenAddress()
	s.servers = []*http.Server{{Addr: address, Handler: s.httpHandler, ReadHeaderTimeout: time.Duration(endpoint.ReadHeaderTimeoutMs) * time.Millisecond, IdleTimeout: time.Duration(endpoint.IdleTimeoutMs) * time.Millisecond, ReadTimeout: time.Duration(endpoint.ReadTimeoutMs) * time.Millisecond, WriteTimeout: time.Duration(endpoint.WriteTimeoutMs) * time.Millisecond, MaxHeaderBytes: endpoint.MaxHeaderBytes}}
	if policy := s.source.config.MCP; policy != nil {
		address, _ := policy.ListenAddress()
		protocol, createErr := mcpserver.New(mcpserver.Config{Source: s.manager, ToolsListTtlMs: policy.ToolsListTtlMs, ResourceAuthorizer: s.mcpResourceAuthorizer, BackendForFrontend: s.mcpBackendForFrontend, Transport: mcpserver.TransportConfig{
			Kind: mcpserver.TransportStreamable, Address: address,
			ReadHeaderTimeout:   time.Duration(endpoint.ReadHeaderTimeoutMs) * time.Millisecond,
			IdleTimeout:         time.Duration(endpoint.IdleTimeoutMs) * time.Millisecond,
			MaxRequestBodyBytes: policy.MaxRequestBodyBytes,
		}})
		if createErr != nil {
			return createErr
		}
		server, createErr := protocol.HTTP()
		if createErr != nil {
			return createErr
		}
		s.servers = append(s.servers, server)
	}
	for index, server := range s.servers {
		httpserver.Defaults(server)
		server.BaseContext = func(net.Listener) context.Context { return requestCtx }
		if index > 0 && s.httpMiddleware != nil {
			server.Handler = s.httpMiddleware(server.Handler)
			if server.Handler == nil {
				return fmt.Errorf("standalone HTTP middleware returned a nil handler")
			}
		}
		server.Handler = s.track(server.Handler)
		listener, listenErr := (&net.ListenConfig{}).Listen(ctx, "tcp", server.Addr)
		if listenErr != nil {
			return fmt.Errorf("standalone listener: %w", listenErr)
		}
		s.listeners = append(s.listeners, listener)
	}
	if err := s.manager.Reload(ctx, application.Request{Revision: 1, Compile: s.source.compile}); err != nil {
		return err
	}
	return s.exportDocuments(ctx)
}

func (s *Server) track(handler http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			if s.manager != nil && internallog.Enabled(s.manager) {
				internallog.ServeHTTPObserved(w, r, "", func(w http.ResponseWriter, r *http.Request) {
					internallog.RecordHTTPError(r.Context(), errors.New("application unavailable"))
					http.Error(w, "application unavailable", http.StatusServiceUnavailable)
				}, func(ctx context.Context, e *xexec.Context) { internallog.LogHTTP(s.manager, ctx, e) })
				return
			}
			http.Error(w, "application unavailable", http.StatusServiceUnavailable)
			return
		}
		s.requests.Add(1)
		s.mu.Unlock()
		defer s.requests.Done()
		handler.ServeHTTP(w, r)
	})
}

// Shutdown drains transport requests before releasing Manager services and DBs.
// A caller deadline bounds waiting; cleanup continues and later calls join it.
// Call after Serve has returned or cancel Serve's context to initiate shutdown.
func (s *Server) Shutdown(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if ctx == nil {
		return fmt.Errorf("shutdown context is required")
	}
	s.shutdown.Do(func() {
		s.mu.Lock()
		s.closed = true
		s.mu.Unlock()
		go func() {
			deadline, cancel := context.WithTimeout(context.Background(), s.source.config.Endpoint.ShutdownTimeout())
			defer cancel()
			for _, server := range s.servers {
				if err := server.Shutdown(deadline); err != nil {
					s.shutdownErr = errors.Join(s.shutdownErr, err)
					_ = server.Close()
				}
			}
			for _, listener := range s.listeners {
				_ = listener.Close()
			}
			if s.cancel != nil {
				s.cancel()
			}
			s.serving.Wait()
			s.requests.Wait()
			s.shutdownErr = errors.Join(s.shutdownErr, s.manager.Shutdown(context.Background()), s.source.caches.Close(), s.source.connections.Close())
			close(s.done)
		}()
	})
	select {
	case <-s.done:
		return s.shutdownErr
	default:
	}
	select {
	case <-s.done:
		return s.shutdownErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ServeHTTP serves the published generation. Reload must succeed before serving.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.track(s.httpHandler).ServeHTTP(w, r)
}

// JobCredential signs only inside a live jobs.Service execution. Application
// code validates ownership and supplies its claims. No transport exposes this method.
func (s *Server) JobCredential(ctx context.Context, tenantID string, claims map[string]any) (context.Context, string, error) {
	if s == nil || s.source == nil || s.source.jwtAuth == nil {
		return nil, "", errors.New("job authentication is unavailable")
	}
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return nil, "", application.ErrClosed
	}
	return s.source.jwtAuth.JobCredential(ctx, tenantID, claims)
}
