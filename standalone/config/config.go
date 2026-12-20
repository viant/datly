// Package config loads standalone configuration without opening listeners or databases.
package config

import (
	"fmt"
	"github.com/viant/datly/constant"
	"github.com/viant/datly/observability"
	"net"
	"strconv"
	"time"

	"github.com/viant/datly/bootstrap/connector"
	gateway "github.com/viant/datly/gateway/http"
	"github.com/viant/datly/gateway/openapi/openapi3"
	"github.com/viant/datly/mcp/resource"
	"github.com/viant/datly/runtime/auth"
	"github.com/viant/datly/spec"
	"github.com/viant/mcp-protocol/authorization"
	"github.com/viant/scy/auth/cognito"
	"github.com/viant/scy/auth/firebase"
	"github.com/viant/scy/auth/jwt/signer"
	"github.com/viant/scy/auth/jwt/verifier"
)

type Config struct {
	// ConstURL identifies one trusted flat YAML/JSON instance constant mapping.
	ConstURL string
	Const    *constant.Values `json:"-"`
	gateway.Config
	// HTTP optionally groups transport configuration; do not mix with flat transport fields.
	HTTP              *gateway.Config `json:"HTTP,omitempty"`
	URL               string          `json:"-"`
	Version           string
	Endpoint          Endpoint
	Info              *openapi3.Info
	GoBootstrap       *Packages
	Warmup            *Warmup
	CacheInvalidation *CacheInvalidation
	Observation       *Observation
	Logging           *observability.Logging
	// BaseDir and ModuleDirs locate trusted local source modules. Package selection
	// retains original GoBootstrap names; discovery is owned by transcribe.
	BaseDir    string
	ModuleDirs []string
	Connector  string
	Connectors []connector.Config
	// Caches supplies named reader services. CacheProviders accepts legacy dependency documents.
	Caches         map[string]*spec.CacheSettings
	CacheProviders []*CacheProvider
	// MessageBus maps trusted logical names to AWS publish destinations.
	MessageBus   map[string]MessageBusDestination
	JWTValidator *verifier.Config
	JwtSigner    *signer.Config
	Cognito      *cognito.Config
	Firebase     *firebase.Config
	JWTClaims    *auth.ClaimPolicy
	// JWTRetainFailedCredential allows trusted legacy error finalizers to access
	// failed credentials privately. The safe default does not retain them.
	JWTRetainFailedCredential bool
	MCP                       *MCP
	RouteURL                  string
	PluginsURL                string
	DependencyURL             string
	Jobs                      *Jobs
	JobURL                    string
	FailedJobURL              string
	MaxJobs                   int
}

type Packages struct {
	Packages, Exclude []string
	// LinkedOnly uses linked Go contracts and embedded resources to build the
	// lazy route index without accessing source modules. DQL overlays and source
	// reloads require the default source-backed mode.
	LinkedOnly bool
	// EagerComponents explicitly opts into compiling every selected component
	// at startup, for example when exporting complete OpenAPI schemas.
	EagerComponents bool
}

type Endpoint struct {
	Port int
	// Address is an explicit listener override, including port zero for OS allocation.
	Address             string
	ReadTimeoutMs       int
	ReadHeaderTimeoutMs int
	IdleTimeoutMs       int
	WriteTimeoutMs      int
	MaxHeaderBytes      int
	ShutdownTimeoutMs   int
}

type MCP struct {
	EnableDescribeTool bool
	// Nil defaults to five minutes; explicit zero disables tool catalog reuse.
	ToolsListTtlMs *int64
	// Zero keeps the native MCP transport request-body limit.
	MaxRequestBodyBytes int64
	StrictArguments     bool
	Folders             []resource.Folder
	Port                *int
	Address             string
	Authorization       *authorization.Policy
}

func (e Endpoint) ListenAddress() (string, error) {
	if e.Port < 0 || e.Port > 65535 || e.ShutdownTimeoutMs < 0 {
		return "", fmt.Errorf("invalid endpoint port, timeout or header limit")
	}
	const maxMs = int64((1<<63 - 1) / int64(time.Millisecond))
	for _, value := range []int{e.ReadHeaderTimeoutMs, e.IdleTimeoutMs, e.ReadTimeoutMs, e.WriteTimeoutMs, e.ShutdownTimeoutMs} {
		if int64(value) > maxMs || int64(value) < -maxMs {
			return "", fmt.Errorf("endpoint timeout overflows duration")
		}
	}
	if e.Address != "" {
		if e.Port != 0 {
			return "", fmt.Errorf("Endpoint.Address and Port are mutually exclusive")
		}
		_, port, err := net.SplitHostPort(e.Address)
		number, numberErr := strconv.Atoi(port)
		if err != nil || numberErr != nil || number < 0 || number > 65535 {
			return "", fmt.Errorf("invalid endpoint address")
		}
		return e.Address, nil
	}
	port := e.Port
	if port == 0 {
		port = 8080
	}
	return net.JoinHostPort("", strconv.Itoa(port)), nil
}

func (e Endpoint) ShutdownTimeout() time.Duration {
	if e.ShutdownTimeoutMs == 0 {
		return 5 * time.Second
	}
	return time.Duration(e.ShutdownTimeoutMs) * time.Millisecond
}

func (c *Config) Validate() error {
	if c == nil {
		return fmt.Errorf("standalone configuration is required")
	}
	if err := c.Config.ValidatePathSemantics(); err != nil {
		return err
	}
	if err := c.Config.ValidateMethodMismatchPolicy(); err != nil {
		return err
	}
	if c.JWTClaims != nil && c.JWTValidator == nil {
		return fmt.Errorf("JWTClaims requires JWTValidator")
	}
	if c.GoBootstrap != nil && c.GoBootstrap.LinkedOnly && c.GoBootstrap.EagerComponents {
		return fmt.Errorf("GoBootstrap.LinkedOnly and EagerComponents are mutually exclusive")
	}
	if (c.GoBootstrap == nil || len(c.GoBootstrap.Packages) == 0) && len(c.StaticContent) == 0 {
		return fmt.Errorf("GoBootstrap.Packages is required")
	}
	if _, err := c.Endpoint.ListenAddress(); err != nil {
		return err
	}
	// These locations are normalized by the loader, but have no deployment owner
	// in this slice. Reject them rather than starting with partially applied policy.
	if c.RouteURL != "" || c.PluginsURL != "" {
		return fmt.Errorf("RouteURL and PluginsURL deployment is not supported by this standalone slice")
	}
	if err := c.validateJobs(); err != nil {
		return err
	}
	if err := c.validateCaches(); err != nil {
		return err
	}
	if err := c.validateMessageBus(); err != nil {
		return err
	}
	if c.MCP != nil {
		if _, err := c.MCP.ListenAddress(); err != nil {
			return fmt.Errorf("MCP: %w", err)
		}
	}
	return c.validateServices()
}

func (m MCP) ListenAddress() (string, error) {
	if m.ToolsListTtlMs != nil && (*m.ToolsListTtlMs < 0 || *m.ToolsListTtlMs > int64(^uint(0)>>1) || *m.ToolsListTtlMs > int64((1<<63-1)/time.Millisecond)) {
		return "", fmt.Errorf("tools list TTL must be a nonnegative integer in milliseconds")
	}
	if m.Port != nil {
		if m.Address != "" || *m.Port < 0 || *m.Port > 65535 {
			return "", fmt.Errorf("invalid or conflicting MCP port")
		}
		return net.JoinHostPort("", strconv.Itoa(*m.Port)), nil
	}
	if m.Address == "" {
		return "", fmt.Errorf("MCP requires Port or Address")
	}
	return (Endpoint{Address: m.Address}).ListenAddress()
}
