package repository

import (
	"context"
	"fmt"
	"github.com/viant/datly/repository/contract"
	"github.com/viant/datly/repository/version"
	"sync"
	"sync/atomic"
)

type Provider struct {
	mux          sync.RWMutex
	path         contract.Path
	control      *version.Control
	newComponent func(ctx context.Context, opts ...Option) (*Component, error)
	component    *Component
}

func (p *Provider) Component(ctx context.Context, opts ...Option) (*Component, error) {
	p.mux.RLock()
	ret := p.component
	inSync := ret != nil && ret.Version.SCN == atomic.LoadInt64(&p.control.SCN)
	p.mux.RUnlock()
	if inSync {
		return ret, nil
	}
	p.mux.Lock()
	defer p.mux.Unlock()
	current := atomic.LoadInt64(&p.control.SCN)
	if p.component != nil && p.component.Version.SCN == current {
		return p.component, nil
	}
	if p.control.ChangeKind() == version.ChangeKindDeleted {
		if p.component != nil {
			return p.component, nil
		}
		return nil, nil
	}
	aComponent, err := p.newComponent(ctx, opts...)
	if err != nil {
		return nil, err
	}
	if aComponent == nil {
		return nil, fmt.Errorf("component factory returned nil for %s:%s", p.path.Method, p.path.URI)
	}
	aComponent.Version.SCN = current
	p.component = aComponent
	return aComponent, nil
}

func NewProvider(path contract.Path, control *version.Control, newComponent func(ctx context.Context, opts ...Option) (*Component, error)) *Provider {
	return &Provider{path: path, control: control, newComponent: newComponent}
}

// Path returns the immutable route identity used to register this provider.
func (p *Provider) Path() contract.Path { return p.path }
