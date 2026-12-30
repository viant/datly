package http

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	stdhttp "net/http"
	"net/url"
	"time"

	"github.com/viant/bindly/provider/values"
	druntime "github.com/viant/datly/runtime"
	"github.com/viant/sqlx/io/read/cache"
	xexec "github.com/viant/xdatly/exec"
	xlogger "github.com/viant/xdatly/logger"
)

// snapshot retains only declared authentication header values and routing/peer
// facts. No caller context, body, forms, trailers, TLS session or URL credentials
// enter server-owned lifetime. Unverified values are used only to authorize.
func (w *warmupRoutes) snapshot(ctx context.Context, req *stdhttp.Request, endpoint *warmupRoute) *stdhttp.Request {
	headers := stdhttp.Header{}
	names := append([]string(nil), w.policy.AdminHeaders...)
	names = append(names, endpoint.credentials...)
	names = append(names, endpoint.apiKeyHeader)
	for _, name := range names {
		if name != "" {
			if values := req.Header.Values(name); len(values) > 0 {
				headers[stdhttp.CanonicalHeaderKey(name)] = append([]string(nil), values...)
			}
		}
	}
	request := &stdhttp.Request{Method: req.Method, URL: &url.URL{Path: req.URL.Path, RawPath: req.URL.RawPath}, Header: headers, Host: req.Host, RemoteAddr: req.RemoteAddr, Body: stdhttp.NoBody}
	request.RequestURI = request.URL.RequestURI()
	return request.WithContext(ctx)
}

func (e *warmupRoute) execute(ctx context.Context, policy WarmupConfig, req *stdhttp.Request, readSelection func() ([]druntime.WarmupCaseSelector, error), logger xlogger.Logger) (WarmupResult, int, error) {
	result := WarmupResult{Target: e.target.Route.String(), Status: "rejected"}
	execution := xexec.GetContext(ctx)
	if execution != nil {
		result.TraceID = execution.TraceID
	}
	if e.apiKeyHeader != "" && !(APIKey{Value: e.apiKeyValue}).matchesValue(req.Header.Get(e.apiKeyHeader)) {
		return result, 403, fmt.Errorf("component API key denied")
	}
	headers := map[string]any{}
	for _, name := range e.credentials {
		if value := req.Header.Get(name); value != "" {
			headers[name] = value
		}
	}
	if err := policy.Authorize(ctx, req, e.target); err != nil {
		return result, warmupErrorStatus(ctx, 403), err
	}
	if err := ctx.Err(); err != nil {
		return result, warmupErrorStatus(ctx, 500), err
	}
	selectors, err := readSelection()
	if ctx.Err() != nil {
		return result, warmupErrorStatus(ctx, 500), ctx.Err()
	}
	if err != nil {
		return result, 400, err
	}
	operation := e.operation
	if selectors != nil {
		if operation == nil {
			return result, 400, fmt.Errorf("warmup plan does not accept case selectors")
		}
		operation, err = operation.SelectCases(ctx, selectors)
		if err != nil {
			if errors.Is(err, druntime.ErrWarmupSelection) {
				return result, 400, err
			}
			return result, warmupErrorStatus(ctx, 500), err
		}
	}
	if policy.Started != nil {
		started := result
		started.Status = "started"
		policy.Started(started)
	} else if logger != nil {
		logger.Info("datly cache warmup started", "reqTraceId", result.TraceID, "target", result.Target)
	}
	if e.run != nil {
		return completeWarmup(ctx, result, e.run)
	}
	if policy.InternalCredential != nil && len(e.credentials) > 0 {
		credential, err := policy.InternalCredential(ctx)
		if err != nil {
			return result, warmupErrorStatus(ctx, 500), err
		}
		for _, name := range e.credentials {
			headers[name] = credential
		}
	}
	if err := ctx.Err(); err != nil {
		return result, warmupErrorStatus(ctx, 500), err
	}
	operation, err = operation.Prepare(ctx, values.New("header", headers))
	if err != nil {
		return result, warmupErrorStatus(ctx, classifyRequestError(err)), err
	}
	if err := ctx.Err(); err != nil {
		return result, warmupErrorStatus(ctx, 500), err
	}
	// SQLX controls the reporting interval. The last index event can precede
	// publication, so only the operation result determines warmup success.
	if logger != nil && execution != nil {
		if _, configured := cache.IndexProgressCallbackFromContext(ctx); !configured {
			traceID, target, start := result.TraceID, result.Target, execution.StartTime
			ctx = cache.WithIndexProgressCallback(ctx, func(event *cache.IndexProgressEvent) {
				logger.Info("datly cache warmup index progress", "reqTraceId", traceID, "target", target,
					"rows", event.Rows, "indexElapsed", event.Elapsed.String(), "indexDone", event.Done,
					"elapsed", time.Since(start).String())
			})
		}
	}
	return completeWarmup(ctx, result, operation.Run)
}

func completeWarmup(ctx context.Context, result WarmupResult, run func(context.Context) (int, error)) (WarmupResult, int, error) {
	result.Status = "ok"
	var err error
	result.Groups, err = run(ctx)
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		result.Status = "error"
		return result, warmupErrorStatus(ctx, 500), err
	}
	return result, 200, nil
}

func warmupErrorStatus(ctx context.Context, fallback int) int {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return stdhttp.StatusGatewayTimeout
	}
	if ctx.Err() != nil {
		return stdhttp.StatusServiceUnavailable
	}
	return fallback
}

// decodeWarmupSelection keeps transport values separate from the reader inputs.
// Only a zero-byte body requests the complete declared plan.
func decodeWarmupSelection(body io.Reader) ([]druntime.WarmupCaseSelector, error) {
	data, err := io.ReadAll(body)
	if err != nil || len(data) == 0 {
		return nil, err
	}
	var input struct {
		Select []struct {
			Warmup json.RawMessage `json:"warmup"`
			Values json.RawMessage `json:"values"`
		} `json:"select"`
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		return nil, err
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		return nil, fmt.Errorf("expected one warmup selection document")
	}
	if len(input.Select) == 0 {
		return nil, fmt.Errorf("select must be a nonempty array")
	}
	selectors := make([]druntime.WarmupCaseSelector, len(input.Select))
	for i, item := range input.Select {
		s := &selectors[i]
		if item.Warmup != nil {
			if err := json.Unmarshal(item.Warmup, &s.Warmup); err != nil || s.Warmup == "" {
				return nil, fmt.Errorf("select[%d].warmup must name a policy", i)
			}
		}
		if item.Values != nil {
			var params map[string][]*string
			if err := json.Unmarshal(item.Values, &params); err != nil || params == nil {
				return nil, fmt.Errorf("select[%d].values must be an object of string arrays", i)
			}
			s.Values = make(map[string][]string, len(params))
			for name, values := range params {
				s.Values[name] = make([]string, len(values))
				for j, v := range values {
					if v == nil {
						return nil, fmt.Errorf("select[%d].values[%q] requires string alternatives", i, name)
					}
					s.Values[name][j] = *v
				}
			}
		}
	}
	return selectors, nil
}
