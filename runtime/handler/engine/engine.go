// Package engine owns the common invocation path shared by runtime handler
// flavors: one Bindly scope, one input plan, and one lifecycle.
package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/viant/bindly"
	bindinput "github.com/viant/bindly/input"
	"github.com/viant/bindly/locator"
	dexec "github.com/viant/datly/exec"
	"github.com/viant/datly/internal/drainowner"
	"github.com/viant/datly/internal/inputvisibility"
	"github.com/viant/datly/internal/responsebinding"
	"github.com/viant/datly/internal/selectorcompanion"
	rhandler "github.com/viant/datly/runtime/handler"
	"github.com/viant/datly/runtime/handler/custom"
	handlerprovider "github.com/viant/datly/runtime/handler/provider"
	"github.com/viant/datly/runtime/registry"
	"github.com/viant/datly/spec"
	"github.com/viant/sqlx"
	structunmarshal "github.com/viant/structology/encoding/json/unmarshal"
	"github.com/viant/tagly/format/text"
	xshape "github.com/viant/x/shape"
	xbind "github.com/viant/xdatly/bind"
	xhandler "github.com/viant/xdatly/handler"
	handlerexec "github.com/viant/xdatly/handler/exec"
	xmcp "github.com/viant/xdatly/handler/mcp"
	xlogger "github.com/viant/xdatly/logger"
)

type Request struct {
	PreparationBinding *selectorcompanion.PreparationBinding
	mutationAttempt    int
	phaseInvocationID  uint64
	// BufferedComponentCalls is dispatcher-owned canonical caller metadata.
	BufferedComponentCalls bool
	// CanonicalReader is runtime dispatcher metadata, never application input.
	CanonicalReader bool
	// ProtectedFlushTables is canonical component-local metadata, never inherited.
	ProtectedFlushTables []string
	// IndependentChildTransactions retains all invocation capabilities/context but
	// prevents connector-only neutral ownership after strict source-less guards.
	IndependentChildTransactions bool
	// SequenceStrategy is canonical component metadata, not a client-bound value.
	SequenceStrategy   string
	OutputType         reflect.Type
	OutputCapabilities *bindly.Plan
	Injector           *bindly.Injector
	Input              *registry.RouteInputContract
	BoundInput         any
	// ResolvedInput/ResolvedPaths are dispatcher-owned reader seeds, not a
	// replacement for BoundInput or transport replay.
	ResolvedInput any
	ResolvedPaths []string
	Replay        *bindly.ReplayBinding
	BindingOutput any
	Injectors     func(context.Context, any, xhandler.Route) (xhandler.Binder, error)
	Scope         dexec.ProviderScope
	Capabilities  rhandler.InvocationCapabilities
	Providers     []locator.Provider
	// Constants is runtime-derived canonical constant authority. It remains
	// separate from caller-controlled providers so authority cannot be forged.
	Constants locator.Provider
	// Components is runtime-owned route authority and cannot be shadowed by
	// component-registered or protocol-scoped providers.
	Components locator.Provider
	// ComponentInvoker is runtime-owned exact component invocation authority.
	ComponentInvoker locator.Provider
	DataSource       dexec.DataSource
	Handler          rhandler.Handler
	Completion       func(xhandler.Outcome)
}

type Engine struct{}

func New() *Engine { return &Engine{} }

func (e *Engine) Execute(ctx context.Context, request Request) (actual any, failure error) {
	callContext := ctx
	readerCall := claimReaderCall(ctx)
	// Match token creation, including absent ownership for independent custom callers.
	// A typed nil scope would not equal the token's nil interface.
	responseOwner := ResponseBindingOwner(ctx)
	responseRoute := ""
	if request.Input != nil {
		responseRoute = request.Input.Route().String()
	}
	ctx, responseToken := responsebinding.Claim(ctx, responseOwner, responseRoute, request.OutputType)
	parentChildFailure, _ := ctx.Value(responsebinding.ChildKey{}).(func())
	var childFailed atomic.Bool
	if responseToken != nil || parentChildFailure != nil {
		ctx = context.WithValue(ctx, responsebinding.ChildKey{}, func() { childFailed.Store(true) })
	}
	defer func() {
		if (failure != nil || childFailed.Load()) && parentChildFailure != nil {
			parentChildFailure()
		}
	}()
	var ownFinalizerErr error
	ownFinalizerCalls := 0
	recordFinalizer := func(incoming, raw error) {
		ownFinalizerCalls++
		if incoming == nil {
			ownFinalizerErr = raw
		}
	}
	finalizeOwn := func(ctx context.Context, result any, incoming error) (any, error) {
		if _, ok := result.(xhandler.ErrorFinalizer); ok {
			return finalizeBeforeCompletionObserved(ctx, result, incoming, recordFinalizer)
		}
		return finalizeBeforeCompletion(ctx, result, incoming)
	}
	readerResult := false
	readerRetired := false
	var readerRetiredCause error
	defer func() {
		if readerCall != nil && readerRetired && ctx.Err() == nil && sameReaderError(failure, readerRetiredCause) {
			readerCall.publish(failure)
		}
	}()
	ctx, _ = rhandler.WithPhaseObserver(ctx, nil, 0, 0)
	var phases *rhandler.PhaseScope
	phaseEnded := false
	endPhases := func(cause error) {
		if !phaseEnded && phases != nil {
			phaseEnded = true
			phases.Notify(ctx, xhandler.PhaseInvocation, xhandler.PhaseEnd, cause)
		}
	}
	defer func() { endPhases(failure) }()
	if e == nil {
		return nil, fmt.Errorf("handler engine is required")
	}
	if err := (&spec.Settings{ProtectedFlushTables: request.ProtectedFlushTables}).ValidateProtectedFlushTables(); err != nil {
		return nil, err
	}
	if request.BufferedComponentCalls && request.IndependentChildTransactions {
		return nil, fmt.Errorf("buffered component calls cannot use independent child transactions")
	}
	if request.Handler == nil {
		return nil, fmt.Errorf("invocation handler is required")
	}
	if request.Input == nil {
		return nil, fmt.Errorf("route input contract is required")
	}
	if p := beforeCommitRead(ctx); p != nil {
		if !request.CanonicalReader || request.IndependentChildTransactions || request.Completion != nil || request.DataSource != nil {
			return nil, p.reject()
		}
		if err := p.admit(); err != nil {
			return nil, err
		}
	}
	if ReadOnlyDependency(ctx) && (!request.CanonicalReader || request.IndependentChildTransactions || request.Completion != nil || request.DataSource != nil) {
		return nil, RejectReadOnlyDependency(ctx, "non-reader execution or independent completion")
	}
	scoped, policyErr := custom.ScopedInputBinding(request.Handler)
	if policyErr != nil {
		return nil, policyErr
	}
	if scoped {
		if err := validateScopedRequest(request); err != nil {
			return nil, err
		}
	}
	readerScoped := request.CanonicalReader && readerHasNamedViewScope(request.Input)
	if readerScoped {
		if request.ResolvedInput != nil || request.Replay != nil {
			return nil, fmt.Errorf("named reader scopes do not yet support resolved input or replay")
		}
		if err := request.Input.PrepareScopePlans(); err != nil {
			return nil, err
		}
	}
	ctx, completeSelection := dexec.ScopeOutputSelection(ctx)
	inputType := request.Input.Type()
	if inputType == nil || inputType.Kind() != reflect.Struct {
		return nil, fmt.Errorf("route input contract type must be a struct, got %v", inputType)
	}
	inputPlan := request.Input.Plan()
	if inputPlan == nil {
		return nil, fmt.Errorf("route input contract %s requires a Bindly plan", request.Input.Route().String())
	}
	if scoped || readerScoped {
		inputPlan, _ = request.Input.ScopePlan("")
	}
	preparationCompatible := request.PreparationBinding.Matches(request.Handler, request.Input) && !scoped && !readerHasNamedViewScope(request.Input) && request.BoundInput == nil && request.PreparationBinding.MatchesRequest(request.Scope, request.ResolvedInput, request.ResolvedPaths) && request.Replay == nil && request.BindingOutput == nil && request.Completion == nil && !request.IndependentChildTransactions && request.DataSource == nil
	if request.PreparationBinding != nil && !preparationCompatible {
		return nil, fmt.Errorf("query preparation requires exact canonical binding evidence")
	}
	selectors := request.Input.SelectorPlan()
	if selectors != nil && (!selectors.TransportOnly() && !request.CanonicalReader && !preparationCompatible || scoped || request.BoundInput != nil && selectors.TransportOnly() || request.Replay != nil || selectors.PublicPlan() != request.Input.Plan()) {
		return nil, fmt.Errorf("selector companion requires compatible canonical binding without scoped execution or replay")
	}
	if selectors != nil && selectors.TransportOnly() {
		// Custom transport declarations describe the inherited query only; the
		// handler's child owns conversion, authorization order and reader policy.
		selectors = nil
	}
	if selectors != nil && selectors.DeferredNumeric() {
		if _, ok := request.Handler.(rhandler.InputCapturer); ok {
			return nil, fmt.Errorf("deferred companion Page does not support input capture callbacks")
		}
		if _, ok := request.Handler.(rhandler.CapturedExecutionGuard); ok {
			return nil, fmt.Errorf("deferred companion Page does not support pre-reader execution callbacks")
		}
	}
	var selectorValue any
	root := request.Injector
	if root == nil {
		var err error
		root, err = bindly.NewInjector()
		if err != nil {
			return nil, err
		}
	}
	if request.Replay != nil && request.BoundInput != nil {
		return nil, fmt.Errorf("replay requires canonical binding, not BoundInput")
	}
	if request.ResolvedInput != nil && (request.BoundInput != nil || request.Replay != nil) {
		return nil, fmt.Errorf("resolved reader input cannot combine with BoundInput or replay")
	}
	if err := validateGroupedInputRequest(request); err != nil {
		return nil, err
	}
	input, bound, err := invocationInput(inputType, request.BoundInput)
	if err != nil {
		return nil, err
	}
	var reads *inputReadMetadata
	var readAccess xhandler.ReadMetadata
	if consumer, ok := request.Handler.(xhandler.ReadMetadataConsumer); ok && consumer.RequiresReadMetadata() {
		reads = &inputReadMetadata{target: input, declared: request.Input.Fields(), projections: map[string]xhandler.ReadProjection{}}
		readAccess = reads
	}
	// Every component shadows inherited evidence, including ordinary handlers.
	ctx = xhandler.WithReadMetadata(ctx, readAccess)
	var runtimeProviders []locator.Provider
	var protocolProviders []locator.Provider
	if request.IndependentChildTransactions {
		if err := validateIndependentChildren(ctx, request); err != nil {
			return nil, err
		}
	}
	data, ownsData := invocationDataScope(ctx, request.DataSource)
	if data != nil {
		data.sequenceStrategy = request.SequenceStrategy
		data.connectors = request.Capabilities.Connector
	} else if request.SequenceStrategy != "" {
		return nil, fmt.Errorf("sequence_strategy requires a data source")
	}
	outcomeFinalizer, outcomeAware := request.Handler.(rhandler.OutcomeFinalizer)
	// Composition lifecycle hooks need a neutral root even without a root DB.
	// Ordinary source-less handlers retain their existing child ownership.
	if data == nil && (outcomeAware || request.Completion != nil || request.hasCompositionFinalizer() || request.hasInvokerInitializer() || request.BufferedComponentCalls) {
		data, ownsData = neutralDataScope(ctx), true
	}
	if data == nil && request.Capabilities.Connector != nil && !request.IndependentChildTransactions {
		data, ownsData = neutralDataScope(ctx), true
	}
	var activity drainowner.Activity
	activityActive := false
	finishing := false
	var finish func(any, error) (any, error)
	retireActivity := func(cause error) error {
		if !activityActive {
			return nil
		}
		activityActive = false
		if request.CanonicalReader && readerResult && !ownsData && componentFromContext(ctx).relation == ComponentBufferedImperative && !drainowner.BindingGroupContext(ctx) && ordinaryReaderCause(cause) {
			retired, err := data.finishNeutralReaderActivity(ctx, activity, cause)
			readerRetired = retired
			readerRetiredCause = cause
			return err
		}
		return data.finishActivity(activity, cause)
	}
	// This covers roots established up front and dynamically discovered output roots.
	defer func() {
		if ownsData && data != nil {
			data.releaseContexts()
		}
	}()
	// Admission and recovery precede providers, source resolution and capture.
	defer func() {
		if value := recover(); value != nil {
			failure = dexec.NewPanicError("handler invocation", value)
			actual = nil
			if !finishing && finish != nil {
				actual, failure = finish(nil, failure)
			} else {
				if activityErr := retireActivity(failure); activityErr != nil {
					failure = errors.Join(failure, activityErr)
				}
				if !finishing {
					actual, failure = finishDataScope(ctx, data, ownsData, nil, failure)
				}
			}
		} else if activityActive {
			if activityErr := retireActivity(failure); activityErr != nil {
				failure = errors.Join(failure, activityErr)
			}
		}
	}()
	if data != nil {
		activity, err = data.admitActivity(ctx)
		if err != nil && !(errors.Is(err, drainowner.ErrDormantActivityClosed) && !request.BufferedComponentCalls) {
			return nil, err
		}
		activityActive = err == nil
	}
	runtimeProviders = beforeCommitProviders(ctx, readOnlyProviders(ctx, handlerprovider.Capabilities(request.Capabilities)))
	if request.Scope != nil {
		protocolProviders = request.Scope.Providers()
	}
	runtimeProviders = append(runtimeProviders, data.frameworkValidatorProvider())
	if data != nil {
		if request.BufferedComponentCalls || data.relation == ComponentBufferedImperative {
			if err := data.enrollBufferedScope(ctx); err != nil {
				return nil, err
			}
		}
		if data.connectors == nil {
			data.connectors = request.Capabilities.Connector
		}
		if data.source != nil || data.parent != nil || data.connectors != nil {
			var authority, associationAuthority *flushAuthority
			if activityActive && len(request.ProtectedFlushTables) != 0 && !drainowner.BindingGroupContext(ctx) {
				ordinary, identity := splitAssociationTables(request.Handler, request.ProtectedFlushTables)
				if len(ordinary) > 0 {
					authority = newFlushAuthority(data, activity, ordinary)
				}
				if len(identity) > 0 {
					associationAuthority = newFlushAuthority(data, activity, identity)
				}
			}
			runtimeProviders = append(runtimeProviders, data.providers(authority, associationAuthority)...)
		}
		ctx = withDataScope(ctx, data)
		ctx = dexec.WithInvocationTransactionLookup(ctx, data.transactionForDatabase)
	}
	if p := beforeCommitRead(ctx); p != nil {
		ctx = dexec.WithInvocationTransactionLookup(ctx, p.transaction)
		runtimeProviders = beforeCommitProviders(ctx, runtimeProviders)
	}
	invocation := rhandler.Invocation{Input: input, Response: newResponseWriter(ctx)}
	var mutationReplay *bindly.Replay
	var mutationInput any
	var completionFrame *outcomeFrame
	outputFinalized := false
	var snapshotReady, initializationErrorReturned, ownCapturedGuard bool
	var scope *bindly.Injector
	bindOutput := func(value any) (err error) {
		defer func() {
			if value := recover(); value != nil {
				readerResult = false
				err = dexec.NewPanicError("output capability binding", value)
			}
		}()
		if request.OutputCapabilities == nil || value == nil || scope == nil {
			return nil
		}
		err = scope.Bind(ctx, value, bindly.WithPlan(request.OutputCapabilities), bindly.WithSource(input))
		if err != nil {
			readerResult = false
		}
		return err
	}
	notifyCompletion := func(completionErr error) error {
		if !ownsData || data == nil || request.Completion == nil {
			return completionErr
		}
		if err := completionOperation("completion notification", func() error {
			request.Completion(data.completionOutcome())
			return nil
		}); err != nil {
			return errors.Join(completionErr, err)
		}
		return completionErr
	}

	finish = func(result any, operationErr error) (any, error) {
		finishing = true
		protectedPrepareFailed := false
		protectedCompletionFailed := false
		// Mutation adapters may opt into a declared error output before a
		// program exists. Their outcome callback still owns once-only dispatch
		// after root cleanup; this path never executes the output hook itself.
		if operationErr != nil && outcomeAware && result == nil {
			if invocation.Snapshot == nil {
				if early, ok := request.Handler.(rhandler.EarlyErrorOutputFinalizer); ok {
					enabled := false
					if optInErr := completionOperation("early error output opt-in", func() error {
						enabled = early.EarlyErrorOutputEnabled()
						return nil
					}); optInErr != nil {
						operationErr = errors.Join(operationErr, optInErr)
					} else if enabled {
						result = errorAwareOutput(request.OutputType)
					}
				}
			} else if snapshotReady && initializationErrorReturned {
				var bridgeErr error
				result, bridgeErr = capturedInitializationOutput(ctx, request, invocation, operationErr)
				if bridgeErr != nil {
					operationErr = errors.Join(operationErr, bridgeErr)
				}
			}
			if result != nil {
				if bindErr := bindOutput(result); bindErr != nil {
					operationErr = errors.Join(operationErr, bindErr)
				}
			}
		}

		// Opted-in typed outputs can observe early binding/initialization/read
		// failures. No successful finalizer is run on this path.
		if operationErr != nil && !outputFinalized && !outcomeAware {
			if result == nil {
				result = errorAwareOutput(request.OutputType)
			}
			if result != nil {
				if bindErr := bindOutput(result); bindErr != nil {
					operationErr = errors.Join(operationErr, bindErr)
				}
				if !ownsData || !data.protectedLifetime() {
					outputFinalized = true
					result, operationErr = finalizeOwn(ctx, result, operationErr)
				}
			}
		}
		if ownCapturedGuard && operationErr != nil && data != nil {
			_ = data.failGuardedExecution(operationErr)
		}
		if activityErr := retireActivity(operationErr); activityErr != nil {
			operationErr = appendCompletionFailure(operationErr, activityErr)
		}
		if data != nil {
			data.finishOutcome(completionFrame, invocation, result, operationErr)
		}
		if ownsData && data.protectedLifetime() {
			if _, barrierErr := data.beginProtectedCompletion(ctx); barrierErr != nil {
				protectedCompletionFailed = operationErr == nil
				operationErr = appendCompletionFailure(operationErr, barrierErr)
			}
			if !outcomeAware && !outputFinalized {
				if _, errorAware := result.(xhandler.ErrorFinalizer); errorAware && operationErr == nil {
					if prepareErr := data.prepareProtectedFinalization(ctx); prepareErr != nil {
						operationErr = prepareErr
						protectedPrepareFailed = true
					}
				}
				outputFinalized = true
				result, operationErr = finalizeOwn(ctx, result, operationErr)
			}
			data.finishOutcome(completionFrame, invocation, result, operationErr)
		}
		result, completionErr := finishDataScope(ctx, data, ownsData, result, operationErr)
		if ownsData && data != nil && (mutationReplay != nil || mutationInput != nil) {
			decision, recovered, recoveryErr := recoverMutation(callContext, request, data, invocation, completionErr)
			if recoveryErr != nil {
				completionErr = errors.Join(completionErr, recoveryErr)
				data.finishOutcome(completionFrame, invocation, completionFrame.result, completionErr)
			} else if recovered {
				if decision == rhandler.RecoveryRetry {
					// Finalize this attempt with truthful transaction evidence and
					// an explicit retry disposition; no success publication yet.
					data.finishOutcome(completionFrame, invocation, completionFrame.result, errMutationRetry)
					var finalizationError *FinalizationError
					if finalErr := data.finalizeOutcomes(completionErr); errors.As(finalErr, &finalizationError) || completionIntroducedError(finalErr, completionErr) {
						return result, notifyCompletion(finalErr)
					}
					endPhases(completionErr)
					retry := request
					retry.mutationAttempt++
					if mutationInput != nil {
						retry.BoundInput, err = captureMutationInput(request.Input, mutationInput)
						if err != nil {
							return nil, notifyCompletion(err)
						}
						retry.Replay = nil
					} else {
						retry.BoundInput = nil
						retry.Replay = &bindly.ReplayBinding{Replay: mutationReplay}
					}
					if guard, ok := request.Handler.(rhandler.MutationReplayContext); ok {
						callContext = guard.MutationReplayContext(callContext, invocation)
					}
					return e.Execute(callContext, retry)
				}
				result, completionErr = completionFrame.result, nil
			}
		}
		if ownsData && data != nil {
			completionErr = data.finalizeOutcomes(completionErr)
		}
		if protectedPrepareFailed || protectedCompletionFailed {
			result = nil
		}
		return result, notifyCompletion(completionErr)
	}
	resolveInheritedCompanion := false
	if request.BufferedComponentCalls && data != nil && (data.source != nil || data.parent != nil) {
		if selectors != nil {
			if data.parent == nil || data.source != nil || ownsData {
				return finish(nil, fmt.Errorf("selector companion does not support buffered parent data preparation"))
			}
			// An ordinary reader borrows its caller's owner. Validate composed
			// selector providers before resolving that owner, without draining it.
			resolveInheritedCompanion = true
		} else if _, err := data.resolve(ctx); err != nil {
			return finish(nil, err)
		}
	}
	if outcomeAware {
		completionFrame, err = data.registerOutcome(ctx, request.Input.Route().String(), outcomeFinalizer)
		if err != nil {
			return finish(nil, err)
		}
	}
	if request.Components != nil {
		runtimeProviders = append(runtimeProviders, retainProviderMutationAuthority(ctx, request.Components, false))
	}
	if request.ComponentInvoker != nil {
		runtimeProviders = append(runtimeProviders, retainProviderMutationAuthority(ctx, request.ComponentInvoker, true))
	}
	runtimeProviders = append(runtimeProviders, handlerprovider.CallerOutput(request.BindingOutput))
	runtimeProviders = append(runtimeProviders, handlerprovider.Parameter())
	runtimeProviders = append(runtimeProviders, handlerprovider.Input())
	runtimeProviders = append(runtimeProviders, handlerprovider.InvocationBinder())
	runtimeProviders = append(runtimeProviders, handlerprovider.New(invocationKind, func(ctx context.Context) (any, bool, error) {
		return handlerexec.InvocationFromContext(ctx), true, nil
	}))
	runtimeProviders = append(runtimeProviders, handlerprovider.New(xhandler.ReadMetadataKey, func(context.Context) (any, bool, error) {
		if reads == nil {
			return nil, false, fmt.Errorf("input read metadata was not requested")
		}
		reads.mu.RLock()
		ready := reads.ready
		reads.mu.RUnlock()
		if !ready {
			return nil, false, fmt.Errorf("input read metadata is unavailable during binding")
		}
		return reads, true, nil
	}))
	var snapshot any
	runtimeProviders = append(runtimeProviders, handlerprovider.New(xhandler.InputSnapshotKey, func(context.Context) (any, bool, error) {
		if !snapshotReady {
			return nil, false, fmt.Errorf("input snapshot is unavailable during input binding")
		}
		return snapshot, snapshot != nil, nil
	}))
	runtimeProviders = append(runtimeProviders, handlerprovider.Static(dexec.ReaderInputPreparerKey, dexec.ReaderInputPreparer(func(ctx context.Context, names ...string) (*dexec.ReaderInput, error) {
		prepared, err := request.Input.Without(input, names...)
		if err != nil {
			return nil, err
		}
		var preparedBinder xhandler.Binder = rhandler.NewBinder(scope, prepared)
		if selectors != nil {
			preparedBinder, err = selectors.CarryPrepared(invocation.Binder, input, prepared, preparedBinder)
			if err != nil {
				return nil, err
			}
		}
		return &dexec.ReaderInput{Input: prepared, Binder: preparedBinder, Parameters: sqlx.ParameterResolver(request.Input.Resolver(prepared))}, nil
	})))
	providers, err := (providerComposer{}).compose(providerComposition{
		component: request.Providers, protocol: protocolProviders,
		runtime: runtimeProviders, constants: request.Constants,
	})
	if err != nil {
		return finish(nil, err)
	}
	if selectors != nil && !bound {
		if err := selectors.ValidateProviders(providers, request.ResolvedPaths...); err != nil {
			return finish(nil, err)
		}
	}
	if resolveInheritedCompanion {
		if _, err := data.resolve(ctx); err != nil {
			return finish(nil, err)
		}
	}
	providers = withDefaultGenerator(root, providers)
	scope, err = root.ForScope(providers...)
	if err != nil {
		return finish(nil, err)
	}
	// Resolve once from the composed trusted scope, preserving the same logger
	// authority as static input/output capabilities. Rows only use typed context.
	invocationLogger, _, loggerErr := xbind.Lookup[xlogger.Logger](ctx, rhandler.NewBinder(scope, input), rhandler.LoggerCapabilityKey)
	if loggerErr != nil {
		return finish(nil, fmt.Errorf("resolve invocation logger: %w", loggerErr))
	}
	ctx = xlogger.WithContext(ctx, invocationLogger)
	if factory, ok := request.Handler.(rhandler.PhaseObserverFactory); ok {
		var observer xhandler.PhaseObserver
		func() {
			defer func() {
				if recover() != nil {
					observer = nil
					// Observation failures must not affect the invocation, including
					// when reporting through an application-provided logger.
					func() {
						defer func() { _ = recover() }()
						if invocationLogger != nil {
							invocationLogger.Error("phase observer factory panicked")
						}
					}()
				}
			}()
			observer = factory.NewPhaseObserver()
		}()
		ctx, phases = rhandler.WithPhaseObserver(ctx, observer, request.phaseInvocationID, request.mutationAttempt)
		request.phaseInvocationID = phases.InvocationID()
		phases.Notify(ctx, xhandler.PhaseInvocation, xhandler.PhaseBegin, nil)
	}
	if transaction, ok := request.Handler.(rhandler.PreBindingTransaction); ok && transaction.RequiresPreBindingTransaction() && data != nil {
		resolved, resolveErr := data.resolve(ctx)
		if resolveErr != nil {
			return finish(nil, fmt.Errorf("resolve pre-binding transaction: %w", resolveErr))
		}
		starter, ok := resolved.(xhandler.TransactionStarter)
		if !ok {
			return finish(nil, fmt.Errorf("pre-binding transaction starter is unavailable"))
		}
		if err := starter.Start(ctx); err != nil {
			return finish(nil, fmt.Errorf("start pre-binding transaction: %w", err))
		}
	}
	bindInvocationInput := func(ctx context.Context) error {
		if err := request.PreparationBinding.Validate(ctx); err != nil {
			return err
		}
		bindPlan := inputPlan
		if bound {
			if err := normalizeBoundBodyNulls(request.Input, input); err != nil {
				return err
			}
			bindPlan, err = boundSupplementalPlan(root, request.Input, input, readerScoped)
			if err != nil {
				return err
			}
		}
		if !bound || bindPlan != nil {
			options := []bindly.BindOption{bindly.WithPlan(bindPlan), bindly.WithSource(input), bindly.WithResolutionGroupController(resolutionGroupController{scope: data, request: request})}
			if request.Replay != nil {
				options = append(options, bindly.WithReplay(*request.Replay))
			}
			if request.ResolvedInput != nil {
				options = append(options, bindly.WithResolvedInput(inputPlan, request.ResolvedInput, request.ResolvedPaths...))
			}
			if reads != nil {
				options = append(options, bindly.WithBindingObserver(reads.observe))
			}
			if err := scope.Bind(ctx, input, options...); err != nil {
				return describeBodyTypeError(request.Input, err)
			}
		}
		if selectors != nil && !bound {
			selectorValue, err = selectors.Bind(ctx, scope, input, providers...)
			if err != nil {
				return err
			}
		}
		if bound {
			if err := validateRequiredBoundInputs(request.Input, input, readerScoped); err != nil {
				return err
			}
		}
		if err := request.PreparationBinding.Validate(ctx); err != nil {
			return err
		}
		return nil
	}
	if err := phases.Run(ctx, xhandler.PhaseBinding, func() error {
		// Descendant binding waits release the member permit. Ordinary binding
		// reacquires one runnable phase; explicit groups schedule their own work.
		return bindly.SuspendResolutionGroup(ctx, func(bindingCtx context.Context) error {
			grouped := false
			for _, field := range request.Input.Fields() {
				grouped = grouped || field.Binding().ResolutionGroup != nil
			}
			if grouped {
				return bindInvocationInput(bindingCtx)
			}
			return bindly.RunResolutionGroupPhase(bindingCtx, bindInvocationInput)
		})
	}); err != nil {
		return finish(nil, err)
	}
	ctx = context.WithValue(ctx, reflect.TypeOf(input), input)
	if request.Replay != nil && request.Replay.Only {
		return finish(input, nil)
	}
	if reads != nil {
		reads.seal()
	}
	if recoverer, ok := request.Handler.(rhandler.MutationRecoverer); ok && recoverer.SupportsMutationRecovery() && ownsData {
		plan, captureErr := request.Input.ReplayPlan()
		if captureErr != nil {
			return finish(nil, fmt.Errorf("mutation recovery request replay: %w", captureErr))
		}
		if bound {
			mutationInput, captureErr = captureMutationInput(request.Input, input)
		} else if request.Replay != nil {
			mutationReplay = request.Replay.Replay
		} else {
			mutationReplay, captureErr = plan.CaptureSources(ctx, providers)
		}
		if captureErr != nil {
			return finish(nil, fmt.Errorf("capture mutation recovery request: %w", captureErr))
		}
	}
	if capturer, ok := request.Handler.(rhandler.InputCapturer); ok {
		snapshot, err = capturer.CaptureInput(ctx, input)
		invocation.Snapshot = snapshot
		if err != nil {
			return finish(nil, fmt.Errorf("capture handler input: %w", err))
		}
	}
	var binder xhandler.Binder = rhandler.NewBinder(scope, input)
	var scopedLease *scopedBinder
	if scoped {
		scopedLease = newScopedBinder(ctx, scope, input, request.Input, data, phases)
		binder = scopedLease
		defer scopedLease.close()
	}
	if selectors != nil {
		if bound {
			// Trusted typed input does not acquire request query binding merely
			// because the reader also declares transport-side selectors.
			binder, err = selectors.CarryBound(binder, input)
		} else if selectors.HasPageSources() {
			binder, err = selectors.CarryPage(binder, input, selectorValue, providers)
		} else {
			binder, err = selectors.Carry(binder, input, selectorValue)
		}
		if err != nil {
			return finish(nil, err)
		}
	}
	if readerScoped {
		scopedLease = newScopedBinder(ctx, scope, input, request.Input, data, phases)
		scopedLease.delegate = binder
		binder = scopedLease
		defer scopedLease.close()
	}
	invocation.Binder = binder
	if guarded, ok := request.Handler.(rhandler.CapturedExecutionGuard); ok {
		check, guardErr := guarded.CapturedExecutionGuard(invocation)
		if guardErr != nil {
			return finish(nil, guardErr)
		}
		if check != nil {
			ownCapturedGuard = true
			if data == nil {
				return finish(nil, fmt.Errorf("captured writer execution requires an owned data unit"))
			}
			if _, resolveErr := data.resolve(ctx); resolveErr != nil {
				return finish(nil, resolveErr)
			}
			var binding *drainowner.GuardBinding
			if provider, ok := request.Handler.(interface {
				CapturedExecutionGuardBinding(rhandler.Invocation) (*drainowner.GuardBinding, error)
			}); ok {
				binding, guardErr = provider.CapturedExecutionGuardBinding(invocation)
				if guardErr != nil {
					return finish(nil, guardErr)
				}
			}
			if guardErr = data.registerExecutionGuard(ctx, check, binding); guardErr != nil {
				return finish(nil, guardErr)
			}
			if guardErr = guarded.CapturedExecutionGuardRegistered(invocation); guardErr != nil {
				return finish(nil, guardErr)
			}
		}
	}
	if request.CanonicalReader || preparationCompatible {
		if reader, ok := request.Handler.(interface {
			ValidateSelectorWindow(context.Context, rhandler.Invocation) error
		}); ok {
			if err := reader.ValidateSelectorWindow(ctx, invocation); err != nil {
				return finish(nil, err)
			}
		}
	}
	snapshotReady = true
	if err := phases.Run(ctx, xhandler.PhaseInputInitialization, func() error {
		var initErr error
		switch initializer := request.Input.InitializerTarget(input).(type) {
		case xhandler.InvokerInitializer:
			lease := &lifecycleScope{data: data, ctx: ctx, binder: binder, phase: "invoker initializer"}
			initErr = lease.finish(func(ctx context.Context) error { return initializer.Init(ctx, lease) }, nil)
		case xhandler.Initializer:
			initErr = initializer.Init(ctx)
		}
		if initErr != nil {
			initializationErrorReturned = true
			return fmt.Errorf("initialize handler input: %w", initErr)
		}
		if mcpContext, ok := xmcp.LookupContext(ctx); ok {
			if initializer, ok := input.(xmcp.Initializer); ok {
				if err := initializer.InitMCP(ctx, mcpContext); err != nil {
					initializationErrorReturned = true
					return fmt.Errorf("initialize MCP handler input: %w", err)
				}
			}
		}
		return nil
	}); err != nil {
		return finish(nil, err)
	}

	readerResult = request.CanonicalReader
	if request.requiresOutputSelection() {
		dexec.EnableLifecycleOutputSelection(ctx)
	}
	dexec.BeginOutputSelection(ctx)
	result, handlerErr := request.Handler.Execute(ctx, invocation)
	if scopedLease != nil {
		if leaseErr := scopedLease.close(); leaseErr != nil {
			handlerErr = errors.Join(handlerErr, leaseErr)
		}
	}
	if result == nil && handlerErr != nil && !outcomeAware {
		result = errorAwareOutput(request.OutputType)
	}
	if result != nil {
		if outputErr := bindOutput(result); outputErr != nil {
			handlerErr = errors.Join(handlerErr, outputErr)
		}
	}
	if responseToken != nil {
		dexec.SealOutputSelection(ctx, result, handlerErr)
	} else {
		completeSelection(result, handlerErr)
	}
	var compositionPrepareErr error
	_, invokerAware := result.(xhandler.InvokerFinalizer)
	_, invokerErrorAware := result.(xhandler.InvokerErrorFinalizer)
	_, injectorAware := result.(xhandler.InjectorFinalizer)
	if invokerAware || invokerErrorAware || (injectorAware && !outcomeAware) {
		// Untyped engine adapters can discover the hook only from the result.
		// Its child calls still need an owner before composition starts.
		if data == nil {
			data, ownsData = neutralDataScope(ctx), true
			activity, err = data.admitActivity(ctx)
			if err != nil {
				return finish(result, err)
			}
			activityActive = true
			ctx = withDataScope(ctx, data)
		}
		if handlerErr == nil && ownsData && !data.protectedLifetime() {
			compositionPrepareErr = data.prepare(ctx)
			handlerErr = compositionPrepareErr
		}
		lease := &lifecycleScope{data: data, ctx: ctx, binder: binder, output: result, lookup: request.Injectors}
		switch finalizer := result.(type) {
		case xhandler.InvokerErrorFinalizer:
			lease.phase = "invoker error finalizer"
			operationErr := handlerErr
			handlerErr = lease.finish(func(ctx context.Context) error {
				raw := finalizer.Finalize(ctx, lease, operationErr)
				recordFinalizer(operationErr, raw)
				return raw
			}, operationErr)
		case xhandler.InvokerFinalizer:
			lease.phase = "invoker finalizer"
			handlerErr = lease.finish(func(ctx context.Context) error {
				raw := finalizer.Finalize(ctx, lease)
				recordFinalizer(handlerErr, raw)
				return raw
			}, handlerErr)
		case xhandler.InjectorFinalizer:
			lease.phase = "injector finalizer"
			handlerErr = lease.finish(func(ctx context.Context) error {
				raw := finalizer.Finalize(ctx, lease.get)
				recordFinalizer(handlerErr, raw)
				return raw
			}, handlerErr)
		}
	}
	if validator, ok := result.(xhandler.BeforeCommitValidator); ok && handlerErr == nil {
		if data == nil {
			data, ownsData = neutralDataScope(ctx), true
		}
		handlerErr = data.registerBeforeCommit(ctx, binder, validator)
	}
	if outcomeAware {
		return finish(result, handlerErr)
	}
	// A transactional prepare can fail before commit. Let the single
	// error-aware finalizer observe that failure while it can still veto the
	// locally owned transaction. Plain success finalizers remain post-commit.
	// Protected roots finish output composition before closure/preparation and
	// terminal observation. Nested components retain their existing callbacks.
	if request.CanonicalReader && readerResult && request.BufferedComponentCalls && handlerErr == nil && ownsData && data.neutralReaderComposition() {
		if _, errorAware := result.(xhandler.ErrorFinalizer); errorAware {
			outputFinalized = true
			result, handlerErr = finalizeOwn(ctx, result, handlerErr)
		}
	}
	protected := ownsData && data.protectedLifetime()
	var prepareErr error
	if _, errorAware := result.(xhandler.ErrorFinalizer); errorAware && !protected && handlerErr == nil && ownsData && data != nil {
		prepareErr = data.prepare(ctx)
		if prepareErr != nil {
			handlerErr = prepareErr
		}
	}
	if !protected && !outputFinalized {
		outputFinalized = true
		result, handlerErr = finalizeOwn(ctx, result, handlerErr)
	}
	// Classify only this call's still-local own-finalizer business response.
	// Earlier successful managed writes remain in their original shared owner;
	// no already-published failure or activity is cleared here.
	responseClassified := false
	if responseToken != nil && request.CanonicalReader && readerResult && !childFailed.Load() && ctx.Err() == nil && data.protectedAdmissionFailure() == nil {
		projected, classified, projectionErr := responseToken.Project(responseOwner, ownFinalizerErr, handlerErr, ownFinalizerCalls)
		if projectionErr != nil {
			handlerErr = projectionErr
		} else if classified && ctx.Err() != nil {
			handlerErr = errors.Join(ownFinalizerErr, ctx.Err())
		} else if classified && data.protectedAdmissionFailure() != nil {
			handlerErr = errors.Join(ownFinalizerErr, data.protectedAdmissionFailure())
		} else if classified {
			result = projected
			handlerErr = nil
			responseClassified = true
		}
	}
	if responseToken != nil && !responseClassified && handlerErr == nil {
		completeSelection(result, nil)
	}
	if !responseClassified && data != nil && !ownsData && hasCompletionHooks(ctx, result) {
		var registerErr error
		completionFrame, registerErr = data.registerOutcome(ctx, request.Input.Route().String(), outputCompletion{})
		if registerErr != nil {
			readerResult = false
			handlerErr = errors.Join(handlerErr, registerErr)
		}
	}
	result, handlerErr = finish(result, handlerErr)
	if prepareErr != nil || compositionPrepareErr != nil {
		result = nil
	}
	if handlerErr != nil {
		return result, handlerErr
	}
	if responseClassified || data != nil && !ownsData {
		return result, nil
	}
	return finalizeAfterCompletion(ctx, result)
}

func invocationInput(inputType reflect.Type, supplied any) (any, bool, error) {
	if supplied == nil {
		return reflect.New(inputType).Interface(), false, nil
	}
	value := reflect.ValueOf(supplied)
	if value.Kind() != reflect.Ptr || value.IsNil() || value.Type().Elem() != inputType {
		return nil, false, fmt.Errorf("bound component input must be a non-nil *%s, got %T", inputType, supplied)
	}
	return supplied, true, nil
}

// describeBodyTypeError adds a public message at the binding that owns the
// failure. The decoder's cause stays available through the original chain.
func describeBodyTypeError(contract *registry.RouteInputContract, err error) error {
	owner, ok := err.(*bindly.BindingError)
	if !ok || owner == nil || owner.Kind != "body" || owner.Message != "" ||
		(owner.Code != 0 && owner.Code != http.StatusBadRequest) {
		return err
	}
	invalid, ok := owner.Unwrap().(*bindinput.Error)
	if !ok || invalid == nil || (invalid.Code != 0 && invalid.Code != http.StatusBadRequest) {
		return err
	}
	if owner.In == "" {
		return describeRequiredBodyField(contract, owner, invalid.Cause)
	}
	mismatch, ok := invalid.Cause.(*json.UnmarshalTypeError)
	date, dateFailure := invalid.Cause.(*structunmarshal.PathError)
	if dateFailure && date != nil {
		mismatch, ok = date.Err.(*json.UnmarshalTypeError)
		index, field, found := strings.Cut(strings.TrimPrefix(date.Path, "["), "].")
		if !ok || mismatch == nil || mismatch.Type != reflect.TypeFor[time.Time]() ||
			!strings.HasPrefix(date.Path, "[") || !found || field == "" || strings.ContainsAny(field, ".[]") {
			return err
		}
		detail := *mismatch
		detail.Field = index + "." + field
		mismatch = &detail
	}
	if !ok || mismatch == nil || mismatch.Type == nil || mismatch.Offset <= 0 {
		return err
	}
	switch mismatch.Value {
	case "string", "number", "bool", "object", "array":
	default:
		return err // An overflow error, for example, can contain a submitted literal.
	}
	member, index, position := mismatch.Field, "", -1
	if prefix, name, indexed := strings.Cut(member, "."); indexed {
		var parseErr error
		position, parseErr = strconv.Atoi(prefix)
		if parseErr != nil || position < 0 {
			return err
		}
		member, index = name, strconv.Itoa(position)
	}
	for _, field := range contract.Fields() {
		if field.Path() != owner.Path {
			continue
		}
		binding := field.Binding()
		hidden, fieldErr := field.Internal()
		if fieldErr != nil || hidden || binding.Location.Kind != "body" || binding.Location.In != owner.In ||
			binding.Transformer != nil || field.SourceType() != field.DestinationType() {
			return err
		}
		shape := xshape.Runtime{}
		list := shape.Indirect(field.DestinationType())
		if list.Kind() != reflect.Slice && (list.Kind() != reflect.Array || position >= list.Len()) {
			return err
		}
		row := shape.Indirect(list.Elem())
		if row.Kind() != reflect.Struct {
			return err
		}
		metadata := binding.BodyRepresentation
		for metadata != nil && metadata.Original().Kind() == reflect.Pointer {
			metadata = metadata.Elem()
		}
		fields := xshape.Linked(row).JSONFields
		if metadata != nil {
			metadata = metadata.Elem()
		}
		if metadata != nil {
			fields = metadata.JSONFields
		}
		members, fieldErr := fields()
		if fieldErr != nil {
			return err
		}
		for _, field := range members {
			if field.Name != member || field.Quoted || inputvisibility.InternalRepresentation(row, field.Field.Index, metadata) ||
				shape.Indirect(field.Field.ReflectedType) != mismatch.Type {
				continue
			}
			name := field.Name
			if tag, _, _ := strings.Cut(field.Field.Tag.Get("json"), ","); tag == "" {
				name = text.FormatName(name, "lc")
			}
			if strings.Contains(name, "${") || strings.Contains(binding.Location.In, "${") {
				return err
			}
			expected := mismatch.Type.Kind().String()
			switch mismatch.Type.Kind() {
			case reflect.Bool:
				expected = "boolean"
			case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64, reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
				expected = "integer"
			case reflect.Float32, reflect.Float64:
				expected = "number"
			case reflect.Slice, reflect.Array:
				if mismatch.Type.Elem().Kind() == reflect.Uint8 {
					return err
				}
				expected = "array"
			case reflect.String:
			case reflect.Struct:
				if !dateFailure {
					return err
				}
				expected = "time string"
			default:
				return err
			}
			reported := *owner
			reported.Message = fmt.Sprintf("failed to unmarshal %s[%s].%s, expected %s", binding.Location.In, index, name, expected)
			return &reported
		}
		break
	}
	return err
}

func describeRequiredBodyField(contract *registry.RouteInputContract, owner *bindly.BindingError, cause error) error {
	missing, ok := cause.(*bindinput.RequiredFieldError)
	if !ok || missing == nil {
		return owner
	}
	for _, field := range contract.Fields() {
		if field.Path() != owner.Path {
			continue
		}
		binding := field.Binding()
		hidden, err := field.Internal()
		if err != nil || hidden || binding.Location.Kind != "body" || binding.Location.In != "" ||
			binding.Transformer != nil || field.SourceType() != field.DestinationType() {
			return owner
		}
		object := (xshape.Runtime{}).Indirect(field.DestinationType())
		if object.Kind() != reflect.Struct {
			return owner
		}
		metadata := binding.BodyRepresentation
		for metadata != nil && metadata.Original().Kind() == reflect.Pointer {
			metadata = metadata.Elem()
		}
		fields := xshape.Linked(object).JSONFields
		if metadata != nil {
			fields = metadata.JSONFields
		}
		members, err := fields()
		if err != nil {
			return owner
		}
		for _, member := range members {
			tag := member.Field.Tag
			if member.Name != missing.Field || tag.Get("required") != "true" || tag.Get("optional") == "true" ||
				inputvisibility.InternalRepresentation(object, member.Field.Index, metadata) {
				continue
			}
			name := member.Name
			if alias, _, _ := strings.Cut(tag.Get("json"), ","); alias == "" {
				name = text.FormatName(name, "lc")
			}
			if name != "" && !strings.Contains(name, "${") {
				reported := *owner
				reported.Message = name + " is required"
				return &reported
			}
			break
		}
		break
	}
	return owner
}

// BoundInput skips request-provider binding. Required request fields still
// need the compiled presence marker generated by transcribe; otherwise a
// missing value could silently suppress its authorization predicate.
func validateRequiredBoundInputs(contract *registry.RouteInputContract, input any, deferNamed bool) error {
	if contract == nil || contract.Plan() == nil {
		return fmt.Errorf("bound input contract is required")
	}
	for _, field := range contract.Fields() {
		binding := field.Binding()
		if deferNamed && binding.Scope != "" || binding.Required == nil || !*binding.Required || !(spec.BindSource{Kind: binding.Location.Kind}).RequestValue() {
			continue
		}
		present, err := contract.Plan().Presence(input, field.Path())
		if err != nil {
			return err
		}
		if !present {
			return &bindly.BindingError{Path: field.Path(), Code: binding.ErrorCode, Message: binding.ErrorMessage,
				Cause: fmt.Errorf("required bound %s value %q is absent", binding.Location.Kind, binding.Location.In)}
		}
	}
	return nil
}

func boundSupplementalPlan(injector *bindly.Injector, input *registry.RouteInputContract, supplied any, deferNamed bool) (*bindly.Plan, error) {
	// A partial or nil marker contract must retain explicit-presence semantics.
	markerContract := false
	for _, field := range reflect.VisibleFields(input.Type()) {
		if field.Tag.Get("setMarker") == "true" {
			markerContract = true
			break
		}
	}
	for _, field := range input.Fields() {
		if field.Binding().MarkerField != "" {
			markerContract = true
			break
		}
	}
	var bindings []bindly.BindingSpec
	for _, field := range input.Fields() {
		binding := field.Binding()
		if deferNamed && binding.Scope != "" || (spec.BindSource{Kind: binding.Location.Kind}).RequestValue() {
			continue
		}
		// Canonical seeds retain explicit markers, or markerless nonzero values.
		// Current, derived parameters and scoped/noncacheable values always bind.
		// A trusted, already-bound scalar Method is not a request-body override.
		// Preserve its suppliedness without changing the original HTTP provider.
		methodSeed := binding.Location.Kind == "http_request" && strings.EqualFold(binding.Location.In, "method")
		if methodSeed {
			typ := field.DestinationType()
			if typ.Kind() == reflect.Pointer {
				typ = typ.Elem()
			}
			methodSeed = typ.Kind() == reflect.String
		}
		if (binding.Location.Kind == "component" || binding.Location.Kind == "generator" || methodSeed) && binding.Scope == "" && (binding.Cacheable == nil || *binding.Cacheable) {
			present, marker, err := input.Plan().ExplicitPresence(supplied, field.Path())
			if err != nil {
				return nil, err
			}
			if !markerContract && !marker {
				// Explicit markerless callers may retain nonzero canonical seeds.
				// A pointer is supplied even when its pointee is the zero value.
				accessor, err := xshape.Linked(input.Type()).Accessor(field.Path())
				if err != nil {
					return nil, err
				}
				value, found, err := accessor.GetOptional(supplied)
				if err != nil {
					return nil, err
				}
				if found && !(xshape.Runtime{}).IsNil(value.Interface()) {
					for value.Kind() == reflect.Interface {
						value = value.Elem()
					}
					if !value.IsZero() {
						continue
					}
				}
			}
			if marker && present {
				if binding.Required != nil && *binding.Required {
					accessor, err := xshape.Linked(input.Type()).Accessor(field.Path())
					if err != nil {
						return nil, err
					}
					value, found, err := accessor.GetOptional(supplied)
					if err != nil {
						return nil, err
					}
					if !found || (xshape.Runtime{}).IsNil(value.Interface()) {
						return nil, &bindly.BindingError{Path: field.Path(), Name: binding.Name, Kind: binding.Location.Kind, In: binding.Location.In, Code: binding.ErrorCode, Message: binding.ErrorMessage,
							Cause: fmt.Errorf("missing required %s value %q", binding.Location.Kind, binding.Location.In)}
					}
				}
				continue
			}
		}
		bindings = append(bindings, binding)
	}
	if len(bindings) == 0 {
		return nil, nil
	}
	plan, err := injector.CompilePlan(input.Type(), bindings...)
	if err != nil {
		return nil, fmt.Errorf("compile trusted input supplemental bindings: %w", err)
	}
	return plan, nil
}

func (r Request) hasInvokerInitializer() bool {
	return r.Input.HasInvokerInitializer()
}

func (r Request) hasCompositionFinalizer() bool {
	outputType := r.OutputType
	if outputType == nil {
		if typed, ok := r.Handler.(rhandler.TypedHandler); ok {
			outputType = typed.OutputType()
		}
	}
	if outputType == nil {
		return false
	}
	for _, contract := range []reflect.Type{reflect.TypeFor[xhandler.InvokerFinalizer](), reflect.TypeFor[xhandler.InvokerErrorFinalizer](), reflect.TypeFor[xhandler.InjectorFinalizer](), reflect.TypeFor[xhandler.BeforeCommitValidator]()} {
		if outputType.Implements(contract) || (outputType.Kind() != reflect.Pointer && reflect.PointerTo(outputType).Implements(contract)) {
			return true
		}
	}
	return false
}

func errorAwareOutput(outputType reflect.Type) any {
	if outputType == nil || outputType.Kind() != reflect.Struct || !reflect.PointerTo(outputType).Implements(reflect.TypeFor[xhandler.ErrorFinalizer]()) {
		return nil
	}
	return reflect.New(outputType).Interface()
}

// ResponseBindingOwner exposes only opaque captured ownership to Datly's
// internal projection token. Applications cannot construct that token.
func ResponseBindingOwner(ctx context.Context) any {
	owner, _ := ctx.Value(dataScopeContextKey{}).(*dataScope)
	if owner == nil {
		return nil
	}
	if owner.root != nil {
		return owner.root
	}
	return owner
}

func (r Request) requiresOutputSelection() bool {
	outputType := r.OutputType
	if outputType == nil {
		if typed, ok := r.Handler.(rhandler.TypedHandler); ok {
			outputType = typed.OutputType()
		}
	}
	if outputType == nil {
		return false
	}
	if outputType.Kind() == reflect.Pointer {
		outputType = outputType.Elem()
	}
	consumer, ok := reflect.New(outputType).Interface().(xhandler.OutputSelectionConsumer)
	return ok && consumer.RequiresOutputSelection()
}
