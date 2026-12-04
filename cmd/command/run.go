// Package command provides executable standalone commands for stock and linked applications.
package command

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/http"

	_ "github.com/mattn/go-sqlite3"
	"github.com/viant/bindly/locator"
	"github.com/viant/datly/exec"
	gateway "github.com/viant/datly/gateway/http"
	sqlreader "github.com/viant/datly/sql/reader"
	"github.com/viant/datly/standalone"
	"github.com/viant/datly/standalone/config"
	"github.com/viant/mcp-protocol/authorization"
	"github.com/viant/mcp/server/auth"
	"github.com/viant/x"
	xmodule "github.com/viant/x/module"
	xshape "github.com/viant/x/shape"
	xauth "github.com/viant/xdatly/auth"
	xdiffer "github.com/viant/xdatly/differ"
	xlogger "github.com/viant/xdatly/logger"
)

type Service struct {
	AuthorizationProviders map[string]gateway.AuthorizationProvider
	// HTTPMiddleware and LinkedArtifact are trusted process-owned bindings.
	HTTPMiddleware func(http.Handler) http.Handler
	// MCPAuthorization and MCPBackendForFrontend are process-owned OAuth
	// bindings; neither is inferred from component inputs.
	MCPAuthorization      *authorization.Policy
	MCPBackendForFrontend *auth.BackendForFrontend
	LinkedArtifact        *exec.LinkedArtifact
	// LinkedOutputRepresentations supplies static linked output contracts to standalone.
	LinkedOutputRepresentations map[exec.ComponentTarget]*xshape.Representation
	// ReaderRelationDependencies passes trusted sibling ordering to the standalone host.
	ReaderRelationDependencies map[exec.ComponentTarget][]sqlreader.RelationDependency
	// Deprecated: passed through to the runtime, which rejects mandatory MCP
	// component wire binding. Use server-owned resource resolution instead.
	RequireComponentBinding bool
	// InvocationDiffer is statically injected by the trusted application host.
	InvocationDiffer xdiffer.Differ
	// InvocationLogger is statically injected by the trusted application host.
	InvocationLogger     xlogger.Logger
	Workspace            *xmodule.Workspace
	Registry             *x.Registry
	Holders              []any
	Providers            []locator.Provider
	DefaultAuthenticator xauth.Authenticator
	Version              string
}

func (s Service) Run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] != "run" && args[0] != "start" {
		fmt.Fprintln(stderr, "usage: datly run|start -conf configuration-URL")
		return 2
	}
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	flags.SetOutput(stderr)
	var location, constantURL string
	flags.StringVar(&constantURL, "const", "", "instance constants YAML/JSON file (overrides ConstURL)")
	flags.StringVar(&location, "conf", "", "standalone JSON/YAML configuration URL")
	flags.StringVar(&location, "c", "", "standalone JSON/YAML configuration URL")
	if err := flags.Parse(args[1:]); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}
	if location == "" || flags.NArg() != 0 {
		fmt.Fprintln(stderr, "a configuration URL and no positional arguments are required")
		return 2
	}
	cfg, err := (config.Loader{ConstURL: constantURL}).Load(ctx, location)
	if err == nil {
		if s.Version != "" {
			cfg.Version = s.Version
		}
		access, resolveErr := cfg.ResolveConstants()
		err = resolveErr
		if err == nil {
			err = access.Validate()
		}
	}
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if s.MCPAuthorization != nil || s.MCPBackendForFrontend != nil {
		if cfg.MCP == nil || s.MCPAuthorization == nil || s.MCPBackendForFrontend == nil || cfg.MCP.Authorization != nil {
			fmt.Fprintln(stderr, "MCP OAuth binding requires an MCP listener, one host policy and one BFF client")
			return 1
		}
		cfg.MCP.Authorization = s.MCPAuthorization
	}
	server, err := standalone.New(ctx, standalone.Options{AuthorizationProviders: s.AuthorizationProviders, HTTPMiddleware: s.HTTPMiddleware, MCPBackendForFrontend: s.MCPBackendForFrontend, LinkedArtifact: s.LinkedArtifact, LinkedOutputRepresentations: s.LinkedOutputRepresentations, ReaderRelationDependencies: s.ReaderRelationDependencies, RequireComponentBinding: s.RequireComponentBinding, Config: cfg, Registry: s.Registry, Workspace: s.Workspace, Holders: s.Holders, Providers: s.Providers, InvocationLogger: s.InvocationLogger, InvocationDiffer: s.InvocationDiffer, DefaultAuthenticator: s.DefaultAuthenticator, RequireLinked: true, Diagnostics: stderr})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if err = server.Serve(ctx, stdout); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}
