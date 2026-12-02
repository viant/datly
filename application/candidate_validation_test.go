package application_test

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/viant/datly/application"
	"github.com/viant/datly/typecatalog"
)

type validationCapabilityFixture struct {
	name       string
	closes     atomic.Int32
	closed     chan struct{}
	cleanupErr error
}

func newValidationCapability(name string) *validationCapabilityFixture {
	return &validationCapabilityFixture{name: name, closed: make(chan struct{})}
}
func (c *validationCapabilityFixture) close(context.Context) error {
	if c.closes.Add(1) == 1 {
		close(c.closed)
	}
	return c.cleanupErr
}
func validationCompile(f *reloadFixture, source int, capability *validationCapabilityFixture) func(context.Context, *typecatalog.Catalog) (*application.Build, error) {
	return func(ctx context.Context, types *typecatalog.Catalog) (*application.Build, error) {
		built, err := f.compile(source)(ctx, types)
		if err == nil {
			built.CandidateValidation = capability
			built.Shutdown = capability.close
		}
		return built, err
	}
}

type candidateDependencyError struct{ cause error }

func (e *candidateDependencyError) Error() string { return "candidate dependency changed" }
func (e *candidateDependencyError) Unwrap() error { return e.cause }

func TestCandidateCompletionFenceRetainsPublishedTypesAndCapabilitySQLite(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	f := &reloadFixture{}
	f.init(t)
	manager, err := application.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = manager.Shutdown(context.Background()) })
	old := newValidationCapability("old")
	if err = manager.Reload(ctx, application.Request{Revision: 1, Compile: validationCompile(f, 1, old)}); err != nil {
		t.Fatal(err)
	}
	candidate := newValidationCapability("rejected")
	candidate.cleanupErr = errors.New("candidate cleanup failure")
	cause := errors.New("foreign owner revision changed")
	rejected := &candidateDependencyError{cause: cause}
	var foreignRevision atomic.Uint64
	foreignRevision.Store(1)
	var checks atomic.Int32
	compiled, proceed := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		captured := foreignRevision.Load()
		done <- manager.Reload(ctx, application.Request{Revision: 2, Compile: func(ctx context.Context, types *typecatalog.Catalog) (*application.Build, error) {
			built, err := validationCompile(f, 2, candidate)(ctx, types)
			close(compiled)
			select {
			case <-proceed:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return built, err
		}, BeforePublish: func(checkCtx context.Context) error {
			checks.Add(1)
			configured, err := manager.VisitCandidateValidation(checkCtx, func(visitCtx context.Context, revision uint64, value any) error {
				if revision != 1 || value != old {
					return fmt.Errorf("staged capability leaked before native publication")
				}
				if _, err := manager.Types(visitCtx); err != nil {
					return err
				}
				if foreignRevision.Load() != captured {
					return rejected
				}
				return nil
			})
			if err != nil {
				return err
			}
			if !configured {
				return fmt.Errorf("published capability unavailable")
			}
			return nil
		}})
	}()
	awaitSignal(t, compiled, "candidate compilation")
	// This owner does not share Manager's mutex. Its already-captured identity
	// changes after compilation and before native publication is attempted.
	foreignRevision.Store(2)
	close(proceed)
	select {
	case err = <-done:
	case <-ctx.Done():
		t.Fatal("completion fence deadlocked")
	}
	var typed *candidateDependencyError
	if !errors.Is(err, cause) || !errors.As(err, &typed) || typed != rejected || errors.Is(err, candidate.cleanupErr) {
		t.Fatalf("completion cause lost: %v", err)
	}
	if manager.Revision() != 1 || old.closes.Load() != 0 || candidate.closes.Load() != 1 {
		t.Fatalf("failed stage changed publication or cleanup: revision=%d old=%d candidate=%d", manager.Revision(), old.closes.Load(), candidate.closes.Load())
	}
	assertPublishedValidationRow(t, manager, reflect.Int, `{"rows":[{"value":7}]}`)
	next := newValidationCapability("next")
	if err = manager.Reload(ctx, application.Request{Revision: 3, Compile: validationCompile(f, 2, next), BeforePublish: func(checkCtx context.Context) error {
		checks.Add(1)
		_, err := manager.VisitCandidateValidation(checkCtx, func(_ context.Context, revision uint64, value any) error {
			if revision != 1 || value != old {
				return fmt.Errorf("completion did not borrow current generation")
			}
			return nil
		})
		return err
	}}); err != nil {
		t.Fatal(err)
	}
	awaitSignal(t, old.closed, "retired validation capability")
	for range 3 {
		assertPublishedValidationRow(t, manager, reflect.String, `{"rows":[{"value":"new"}]}`)
	}
	if checks.Load() != 2 {
		t.Fatalf("completion checks repeated on reads: %d", checks.Load())
	}
	configured, err := manager.VisitCandidateValidation(ctx, func(_ context.Context, revision uint64, value any) error {
		if revision != 3 || value != next {
			return fmt.Errorf("committed capability mismatch")
		}
		return nil
	})
	if err != nil || !configured {
		t.Fatalf("committed visit=%v %v", configured, err)
	}
}

func assertPublishedValidationRow(t *testing.T, manager *application.Manager, kind reflect.Kind, body string) {
	t.Helper()
	types, err := manager.Types(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	typ, found, err := types.Resolve(typecatalog.PackageAuthority, "example.com/reload.Row")
	if err != nil || !found || typ.Type.Field(0).Type.Kind() != kind {
		t.Fatalf("published type authority changed: %v %v %v", typ, found, err)
	}
	response := httptest.NewRecorder()
	manager.ServeHTTP(response, httptest.NewRequest("GET", "/records", nil))
	if response.Code != 200 || strings.TrimSpace(response.Body.String()) != body {
		t.Fatalf("published read=%d %s", response.Code, response.Body.String())
	}
}

func TestCandidateValidationVisitorPinsRetirementSQLite(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	f := &reloadFixture{}
	f.init(t)
	manager, err := application.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = manager.Shutdown(context.Background()) })
	old, next := newValidationCapability("old"), newValidationCapability("next")
	if err = manager.Reload(ctx, application.Request{Revision: 1, Compile: validationCompile(f, 1, old)}); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, err := manager.VisitCandidateValidation(ctx, func(visitCtx context.Context, revision uint64, value any) error {
			if revision != 1 || value != old {
				return fmt.Errorf("visitor did not borrow old generation")
			}
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
			if old.closes.Load() != 0 {
				return fmt.Errorf("capability closed during borrowed visit")
			}
			if _, err := manager.VisitCandidateValidation(visitCtx, func(context.Context, uint64, any) error {
				t.Error("superseded capability exposed to nested validation")
				return nil
			}); !errors.Is(err, application.ErrStale) {
				return fmt.Errorf("superseded owner context certified current: %w", err)
			}
			types, err := manager.Types(visitCtx)
			if err != nil {
				return err
			}
			typ, found, err := types.Resolve(typecatalog.PackageAuthority, "example.com/reload.Row")
			if err != nil || !found || typ.Type.Field(0).Type.Kind() != reflect.Int {
				return fmt.Errorf("borrowed visitor crossed type generations")
			}
			return nil
		})
		done <- err
	}()
	awaitSignal(t, entered, "validation visitor")
	if err = manager.Reload(ctx, application.Request{Revision: 2, Compile: validationCompile(f, 2, next)}); err != nil {
		t.Fatal(err)
	}
	if old.closes.Load() != 0 {
		t.Fatal("retirement did not retain visitor lease")
	}
	configured, err := manager.VisitCandidateValidation(ctx, func(_ context.Context, revision uint64, value any) error {
		if revision != 2 || value != next {
			return fmt.Errorf("fresh visitor retained old capability")
		}
		return nil
	})
	if err != nil || !configured {
		t.Fatalf("fresh visit=%v %v", configured, err)
	}
	close(release)
	select {
	case err = <-done:
	case <-ctx.Done():
		t.Fatal("visitor did not finish")
	}
	if !errors.Is(err, application.ErrStale) {
		t.Fatalf("superseded validation succeeded: %v", err)
	}
	awaitSignal(t, old.closed, "borrowed generation retirement")
	if old.closes.Load() != 1 {
		t.Fatal("old capability closed more than once")
	}
	if err = manager.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = manager.VisitCandidateValidation(ctx, func(context.Context, uint64, any) error { t.Error("closed capability exposed"); return nil }); !errors.Is(err, application.ErrClosed) {
		t.Fatalf("closed manager visit=%v", err)
	}
}

func TestCandidateCompletionFenceCancellationAndUnsupported(t *testing.T) {
	manager, err := application.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = manager.Shutdown(context.Background()) })
	if configured, err := manager.VisitCandidateValidation(t.Context(), func(context.Context, uint64, any) error { t.Error("unpublished capability exposed"); return nil }); err != nil || configured {
		t.Fatalf("initial unsupported visit=%v %v", configured, err)
	}
	if err = manager.Reload(t.Context(), application.Request{Revision: 1, Compile: func(context.Context, *typecatalog.Catalog) (*application.Build, error) {
		return &application.Build{}, nil
	}, BeforePublish: func(ctx context.Context) error {
		configured, err := manager.VisitCandidateValidation(ctx, func(context.Context, uint64, any) error { t.Error("initial staged capability exposed"); return nil })
		if configured {
			return fmt.Errorf("initial capability unexpectedly configured")
		}
		return err
	}}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	var closes atomic.Int32
	err = manager.Reload(ctx, application.Request{Revision: 2, Compile: func(context.Context, *typecatalog.Catalog) (*application.Build, error) {
		return &application.Build{Shutdown: func(context.Context) error { closes.Add(1); return nil }}, nil
	}, BeforePublish: func(context.Context) error { cancel(); return nil }})
	if !errors.Is(err, context.Canceled) || manager.Revision() != 1 || closes.Load() != 1 {
		t.Fatalf("canceled candidate published or leaked: %v revision=%d closes=%d", err, manager.Revision(), closes.Load())
	}
	called := false
	if configured, err := manager.VisitCandidateValidation(t.Context(), func(context.Context, uint64, any) error { called = true; return nil }); err != nil || configured || called {
		t.Fatalf("unconfigured host changed behavior=%v %v %v", configured, called, err)
	}
}

func TestCandidateCompletionSkipsSupersededStage(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	manager, err := application.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = manager.Shutdown(context.Background()) })
	compile := func(context.Context, *typecatalog.Catalog) (*application.Build, error) {
		return &application.Build{}, nil
	}
	if err = manager.Reload(ctx, application.Request{Revision: 1, Compile: compile}); err != nil {
		t.Fatal(err)
	}
	compiled, release := make(chan struct{}), make(chan struct{})
	var checks, closes atomic.Int32
	done := make(chan error, 1)
	go func() {
		done <- manager.Reload(ctx, application.Request{Revision: 2, Compile: func(context.Context, *typecatalog.Catalog) (*application.Build, error) {
			close(compiled)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return &application.Build{Shutdown: func(context.Context) error { closes.Add(1); return nil }}, nil
		}, BeforePublish: func(context.Context) error { checks.Add(1); return nil }})
	}()
	awaitSignal(t, compiled, "superseded candidate")
	if err = manager.Reload(ctx, application.Request{Revision: 3, Compile: compile}); err != nil {
		t.Fatal(err)
	}
	close(release)
	select {
	case err = <-done:
	case <-ctx.Done():
		t.Fatal("superseded candidate did not stop")
	}
	if !errors.Is(err, application.ErrStale) || checks.Load() != 0 || closes.Load() != 1 || manager.Revision() != 3 {
		t.Fatalf("superseded completion changed current state: %v checks=%d closes=%d revision=%d", err, checks.Load(), closes.Load(), manager.Revision())
	}
}

func TestCandidateValidationVisitorRetainsErrorIdentity(t *testing.T) {
	manager, err := application.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = manager.Shutdown(context.Background()) })
	if err = manager.Reload(t.Context(), application.Request{Revision: 1, Compile: func(context.Context, *typecatalog.Catalog) (*application.Build, error) {
		return &application.Build{CandidateValidation: "metadata-capability"}, nil
	}}); err != nil {
		t.Fatal(err)
	}
	var borrowed context.Context
	if _, err = manager.VisitCandidateValidation(t.Context(), func(ctx context.Context, _ uint64, _ any) error { borrowed = ctx; return nil }); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(borrowed.Err(), context.Canceled) {
		t.Fatal("borrowed visitor context outlived its lease")
	}
	if _, err = manager.VisitCandidateValidation(borrowed, func(context.Context, uint64, any) error { t.Error("expired borrowed capability exposed"); return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("expired visit=%v", err)
	}
	cause := errors.New("metadata dependency unavailable")
	expected := &candidateDependencyError{cause: cause}
	configured, err := manager.VisitCandidateValidation(t.Context(), func(context.Context, uint64, any) error { return expected })
	var typed *candidateDependencyError
	if !configured || !errors.Is(err, cause) || !errors.As(err, &typed) || typed != expected {
		t.Fatalf("visitor cause lost: %v %v", configured, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = manager.VisitCandidateValidation(ctx, func(context.Context, uint64, any) error { t.Error("canceled visit ran"); return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation lost: %v", err)
	}
}

func TestCandidateValidationVisitorPreservesPrimaryErrorAcrossReload(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	manager, err := application.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = manager.Shutdown(context.Background()) })
	compile := func(value string) func(context.Context, *typecatalog.Catalog) (*application.Build, error) {
		return func(context.Context, *typecatalog.Catalog) (*application.Build, error) {
			return &application.Build{CandidateValidation: value}, nil
		}
	}
	if err = manager.Reload(ctx, application.Request{Revision: 1, Compile: compile("old")}); err != nil {
		t.Fatal(err)
	}
	cause := errors.New("candidate metadata dependency unavailable")
	expected := &candidateDependencyError{cause: cause}
	entered, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, err := manager.VisitCandidateValidation(ctx, func(context.Context, uint64, any) error {
			close(entered)
			select {
			case <-release:
				return expected
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		done <- err
	}()
	awaitSignal(t, entered, "validation before concurrent reload")
	if err = manager.Reload(ctx, application.Request{Revision: 2, Compile: compile("new")}); err != nil {
		t.Fatal(err)
	}
	close(release)
	select {
	case err = <-done:
	case <-ctx.Done():
		t.Fatal("validation did not complete")
	}
	var typed *candidateDependencyError
	if !errors.Is(err, cause) || !errors.As(err, &typed) || typed != expected {
		t.Fatalf("primary error replaced by concurrent generation change: %v", err)
	}
}
