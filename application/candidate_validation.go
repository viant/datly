package application

import (
	"context"
	"fmt"
)

// VisitCandidateValidation borrows only the host-configured metadata validation
// capability of the current generation. It never exposes an invoker, registry,
// provider list or staged capability. No active generation or no configured
// capability returns false, nil. A superseded generation returns ErrStale;
// a configured visitor's primary error is returned intact.
//
// The value and context are borrowed only for visit; neither may be retained.
// The visitor context is canceled before its generation lease is released.
// Completion checks must visit again and compare their captured generation and
// owner identity. The generation lease prevents retirement until visit returns.
func (m *Manager) VisitCandidateValidation(ctx context.Context, visit func(context.Context, uint64, any) error) (bool, error) {
	if m == nil || ctx == nil || visit == nil {
		return false, fmt.Errorf("application candidate validation visitor and context are required")
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	// Initial publication has no active capability. In particular, a completion
	// check may ask while its first candidate holds the publication mutex.
	if m.active.Load() == nil {
		if m.stopped.Load() {
			return false, ErrClosed
		}
		return false, nil
	}
	ctx, current, release, err := m.pinOwned(ctx)
	if err != nil {
		return false, err
	}
	defer release()
	if m.active.Load() != current {
		return false, ErrStale
	}
	if current.candidateValidation == nil {
		return false, nil
	}
	if err := ctx.Err(); err != nil {
		return true, err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if err := visit(ctx, current.revision, current.candidateValidation); err != nil {
		return true, err
	}
	if err := ctx.Err(); err != nil {
		return true, err
	}
	if m.active.Load() != current {
		return true, ErrStale
	}
	return true, nil
}

// The caller holds publication. Reuse the existing active-generation lease and
// context ownership so a nested metadata visit does not lock publication again.
func (m *Manager) checkCandidatePublication(ctx context.Context, previous *generation, check func(context.Context) error) error {
	if previous != nil {
		if !previous.acquire() {
			return ErrStale
		}
		defer previous.release()
		ctx = context.WithValue(ctx, generationKey{m}, previous)
		ctx = context.WithValue(ctx, generationOwnerKey{m}, previous)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	return check(ctx)
}
