package repository

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/viant/afs/url"
	"github.com/viant/cloudless/async/mbus"
	"github.com/viant/datly/repository/contract"
	"github.com/viant/datly/repository/path"
	"github.com/viant/datly/repository/plugin"
	"github.com/viant/datly/repository/resource"
	"github.com/viant/datly/service/auth"
	"github.com/viant/datly/view"
	"github.com/viant/datly/view/extension"
	"github.com/viant/datly/view/state"

	"github.com/viant/scy/auth/jwt/signer"
	"github.com/viant/scy/auth/jwt/verifier"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"
)

type (
	Service struct {
		registry         *Registry
		paths            *path.Service
		resources        Resources
		extensions       *extension.Registry
		auth             *auth.Service
		plugins          *plugin.Service
		refreshFrequency time.Duration
		refreshDisabled  bool
		options          *Options
		registeredItems  int
		syncMux          sync.Mutex
	}

	snapshot struct {
		mux         sync.Mutex
		group       sync.WaitGroup
		errors      []error
		majorChange bool
	}
)

func (s *Service) Extensions() *extension.Registry {
	return s.extensions
}

func (s *Service) Resources() Resources {
	return s.resources
}

func (s *Service) Auth() *auth.Service {
	return s.auth
}

func (s *Service) Registry() *Registry {
	return s.registry
}

func (s *Service) Container() *path.Container {
	return &s.paths.Container
}

// SyncChanges checks if resource, plugin or components have changes
// if so it would increase individual or all component/paths version number resulting in lazy reload
func (s *Service) SyncChanges(ctx context.Context) (bool, error) {
	if s == nil || s.refreshDisabled {
		return false, nil
	}
	s.syncMux.Lock()
	defer s.syncMux.Unlock()
	now := time.Now()
	//fmt.Printf("[INFO] sync changes started\n")
	snap := &snapshot{}

	if s.plugins.IsCheckDue(now) {
		snap.group.Add(1)
		go func() {
			defer snap.group.Done()
			snap.addStatus(s.plugins.SyncChanges(ctx))
		}()
	}
	if s.resources.IsCheckDue(now) {
		snap.group.Add(1)
		go func() {
			defer snap.group.Done()
			snap.addStatus(s.resources.SyncChanges(ctx))
		}()
	}
	if s.paths.IsCheckDue(now) {
		snap.group.Add(1)
		go func() {
			defer snap.group.Done()
			_, err := s.paths.SyncChanges(ctx)
			snap.addStatus(false, err)
		}()
	}
	snap.group.Wait()
	if err := snap.error(); err != nil {
		return false, err
	}
	items := s.paths.GetPaths().Items
	if len(items) > s.registeredItems {
		providers, err := s.componentProviders(ctx, items[s.registeredItems:])
		if err != nil {
			return false, err
		}
		s.registry.addProviders(providers)
		s.registeredItems = len(items)
		snap.majorChange = true
	}
	if snap.majorChange {
		s.paths.IncreaseVersion()
	}

	//fmt.Printf("[INFO] sync changes completed after: %s\n", time.Since(now))
	return snap.majorChange, nil
}

func (s *Service) init(ctx context.Context, options *Options) (err error) {
	if s.paths, err = path.New(ctx, options.fs, options.componentURL, options.refreshFrequency); err != nil {
		return err
	}
	s.auth = auth.New(&options.authConfig)
	err = s.auth.Init(ctx)
	if err != nil {
		return fmt.Errorf("failed to initialize auth: %v", err)
	}
	s.registry = NewRegistry(options.apiPrefix, s.auth, options.dispatcher)

	if s.resources == nil && options.resourceURL != "" {
		if s.resources, err = resource.New(ctx, options.fs, options.resourceURL, options.refreshFrequency); err != nil {
			return err
		}
	}
	if s.resources == nil {
		s.resources, _ = resource.New(ctx, options.fs, "", options.refreshFrequency)
	}
	if !options.ignorePlugin {
		if s.plugins == nil && options.pluginURL != "" {
			if s.plugins, err = plugin.New(ctx, options.fs, options.pluginURL, options.refreshFrequency); err != nil {
				if !strings.Contains(err.Error(), " plugin already loaded") {
					fmt.Printf("WARNING: failed to load plugin: %v\n", err)
				}
			}
		}
	}

	if len(options.substitutes) > 0 {
		for resourceName, substitutes := range options.substitutes {
			if holder, _ := s.resources.Lookup(resourceName); holder == nil {
				s.resources.AddResource(resourceName, &view.Resource{})
			}
			if holder, _ := s.resources.Lookup(resourceName); holder != nil {
				holder.Lock()
				holder.Substitutes = substitutes
				holder.Unlock()
			}
		}
	}

	if len(options.constants) > 0 {
		if constants, _ := s.resources.Lookup(view.ResourceConstants); constants != nil {
			for k, v := range options.constants {
				constants.Parameters = append(constants.Parameters, &state.Parameter{
					Name:  k,
					Value: v,
					In:    state.NewConstLocation(k),
				})
			}
		}
	}
	if err = s.initComponentProviders(ctx); err != nil {
		return err
	}
	if err = s.initMBusSubscribers(ctx); err != nil {
		return err
	}

	return err
}

func (s *Service) initMBusSubscribers(ctx context.Context) error {
	if len(s.paths.MbusPaths) == 0 {
		return nil
	}
	var err error
	for _, aPath := range s.paths.MbusPaths {
		mBusResource, err := s.lookupBus(aPath.Handler.MessageBus, aPath.Handler.With)
		if err != nil {
			return err
		}
		notifier := mbus.LookupNotifier(mBusResource.Vendor)
		if notifier == nil {
			return fmt.Errorf("failed to initialize mbus %v, %v:%v", mBusResource.ID, mBusResource.Vendor, mBusResource.Name)
		}
		go func(mBusResource *mbus.Resource) {
			messenger := &messenger{path: aPath, service: s}
			var options []mbus.NotifierOption
			options = append(options, mbus.WithResource(mBusResource), mbus.WithMaxMessages(50))
			if err = notifier.Notify(context.Background(), messenger, options...); err != nil {
				log.Printf("failed to start mbus notifier: %v", mBusResource.ID)
			}
		}(mBusResource)

	}
	return err
}

type messenger struct {
	path    *path.Path
	service *Service
}

func (m *messenger) OnMessage(ctx context.Context, message *mbus.Message, ack *mbus.Acknowledgement) error {
	var options []contract.Option
	aPath := &m.path.Path
	var data []byte
	switch actual := message.Data.(type) {
	case []byte:
		data = actual
	case string:
		data = []byte(actual)
	default:
		var err error
		if data, err = json.Marshal(actual); err != nil {
			return err
		}
	}

	request, err := http.NewRequest(aPath.Method, "http://localhost"+aPath.URI, bytes.NewReader(data))
	if err != nil {
		return err
	}
	options = append(options, contract.WithRequest(request))
	_, err = m.service.registry.dispatcher.Dispatch(ctx, aPath, options...)
	return err
}

func (s *Service) lookupBus(name string, resources []string) (*mbus.Resource, error) {
	var mBusResource *mbus.Resource
	for _, with := range resources {
		res, err := s.resources.Lookup(with)
		if err != nil {
			return nil, err
		}
		if mBusResource, _ = res.MessageBus(name); mBusResource == nil {
			continue
		}
	}
	return mBusResource, nil
}

func (s *Service) initComponentProviders(ctx context.Context) error {
	items := s.paths.GetPaths().Items
	providers, err := s.componentProviders(ctx, items)
	if err == nil {
		s.registry.SetProviders(providers)
		s.registeredItems = len(items)
	}
	return err
}

func (s *Service) componentProviders(ctx context.Context, items []*path.Item) ([]*Provider, error) {
	var providers []*Provider
	var err error
	for _, route := range items {
		if route.SourceURL == "" {
			continue
		}
		sourceURL := route.SourceURL
		if url.IsRelative(sourceURL) {
			sourceURL = url.Join(s.paths.URL, sourceURL)
		}
		for _, aPath := range route.Paths {
			provider := NewProvider(aPath.Path, aPath.Version, func(ctx context.Context, opts ...Option) (*Component, error) {
				opts = append(opts, WithMetrics(s.options.metrics))
				component, err := s.loadComponent(ctx, opts, sourceURL, aPath)
				if err != nil || component != nil {
					return component, err
				}
				return nil, fmt.Errorf("no component for path: %s", aPath.Path.Key())
			})
			providers = append(providers, provider)
			providers, err = s.appendReportProvider(ctx, route, aPath, providers, provider)
			if err != nil {
				return nil, err
			}
			providers, err = s.appendCubeComposeProvider(ctx, route, aPath, providers, provider)
			if err != nil {
				return nil, err
			}
		}
	}
	return providers, nil
}

func (s *Service) loadComponent(ctx context.Context, opts []Option, sourceURL string, aPath *path.Path) (*Component, error) {
	opts = append([]Option{
		WithResources(s.resources),
		WithExtensions(s.extensions),
		WithPath(aPath),
	}, opts...)
	components, err := LoadComponents(ctx, sourceURL, opts...)
	if err != nil {
		return nil, err
	}
	if err = components.Init(ctx); err != nil {
		return nil, err
	}
	for _, component := range components.Components {
		s.inheritFromPath(component, aPath)
	}
	for _, candidate := range components.Components {
		if candidate.Path.Equals(&aPath.Path) {
			if err = s.updateCacheConnectorRef(components.Resource, candidate.View); err != nil {
				return nil, err
			}
			return candidate, nil
		}
	}
	return nil, nil
}

// JWTSigner returns jwt signer
func (s *Service) JWTSigner() *signer.Service {
	return s.auth.Signer()
}

// JWTVerifier returns jwt signer
func (s *Service) JWTVerifier() *verifier.Service {
	return s.auth.Verifier()
}

func (s *Service) inheritFromPath(component *Component, aPath *path.Path) {
	component.dispatcher = s.registry.dispatcher
	if component.Output.RevealMetric == nil {
		component.Output.RevealMetric = aPath.RevealMetric
	}
}

func (s *Service) Register(components ...*Component) {
	s.registry.Register(components...)
	var paths = map[string]*path.Item{}
	for _, pathItem := range s.paths.Container.Items {
		for _, aPath := range pathItem.Paths {
			paths[aPath.Key()] = pathItem
		}
	}
	for _, component := range components {
		pathItem, ok := paths[component.Path.Key()]
		if !ok {
			pathItem = &path.Item{}
			s.paths.Container.Items = append(s.paths.Container.Items, pathItem)
			paths[component.Path.Key()] = pathItem
		}
		pathItem.Paths = append([]*path.Path{}, &path.Path{
			Settings: path.Settings{
				Cors: path.DefaultCors(),
			},
			Path: component.Path,
		})
	}
}

func (s *Service) Constants() []*state.Parameter {
	res, err := s.resources.Lookup(view.ResourceConstants)
	if err != nil {
		return nil
	}
	return res.Parameters
}

func New(ctx context.Context, opts ...Option) (*Service, error) {
	options := NewOptions(opts)
	ret := &Service{
		options:          options,
		refreshFrequency: options.refreshFrequency,
		refreshDisabled:  options.refreshDisabled,
		resources:        options.resources,
		extensions:       options.extensions,
	}
	err := ret.init(ctx, options)
	return ret, err
}

func (s *snapshot) addStatus(changed bool, err error) {
	s.mux.Lock()
	defer s.mux.Unlock()
	if err != nil {
		s.errors = append(s.errors, err)
	}
	if changed {
		s.majorChange = changed
	}
}

func (s *snapshot) error() error {
	switch len(s.errors) {
	case 0:
		return nil
	case 1:
		return s.errors[0]
	default:
		var errors = strings.Builder{}
		for i, err := range s.errors {
			if i > 0 {
				errors.WriteString(",")
			}
			errors.WriteString(err.Error())
		}
		return fmt.Errorf(errors.String()+"; %w", s.errors[0])
	}
}
