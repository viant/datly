package http

import (
	"context"
	"errors"
	"fmt"
	"io"
	stdhttp "net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/viant/datly/bootstrap"
	"github.com/viant/datly/internal/readerlookup"
	druntime "github.com/viant/datly/runtime"
	"github.com/viant/datly/runtime/handler/custom"
	"github.com/viant/datly/runtime/registry"
	"github.com/viant/datly/spec"
	legacy "github.com/viant/xdatly/handler/response"
	modern "github.com/viant/xdatly/response"
)

type legacyHeaderInput struct {
	Credential string
	ID         int
}
type legacyHeaderRow struct {
	ID int `json:"id"`
}
type legacyHeaderOutput struct {
	legacy.Status
	Rows  []*legacyHeaderRow `json:"rows"`
	Other []int              `json:"other"`
}
type legacyHeaderModernOutput struct {
	modern.Status
	Rows []int `json:"rows"`
}

func legacyHeaderHandler(t *testing.T, mode string, policy *spec.ResponseCompression, readerMetadata bool) (*Handler, *atomic.Int64) {
	t.Helper()
	required := true
	calls := new(atomic.Int64)
	c := &spec.Component{Key: spec.Key{Kind: spec.KindComponent, Scope: "example.com/records", Name: "records"}, Routes: []*spec.Route{{Method: "GET", Path: "/records"}, {Method: "HEAD", Path: "/records"}, {Method: "PATCH", Path: "/records"}}, Settings: &spec.Settings{CaseFormat: "lc", ResponseCompression: policy}, Parameters: []*spec.Parameter{{Name: "Credential", Required: &required, ErrorStatusCode: 401, ErrorMessage: "source public missing credential", Source: spec.BindSource{Kind: "header", Name: "Authorization"}}, {Name: "Status", Source: spec.BindSource{Kind: "output", Name: "status"}}, {Name: "Rows", TypeExpr: "[]*legacyHeaderRow", Source: spec.BindSource{Kind: "output", Name: "view"}}}}
	if mode == "invalid-path" {
		for _, route := range c.Routes {
			route.Path = "/records/{id}"
		}
		c.Parameters = append(c.Parameters, &spec.Parameter{Name: "ID", TypeExpr: "int", Source: spec.BindSource{Kind: "path", Name: "id"}})
	}
	if readerMetadata {
		c.RootView = &spec.View{Name: "records", TypeName: "legacyHeaderRow", Source: &spec.ViewSource{SQL: "SELECT 1 AS ID"}}
	}
	fn := custom.NewFunc[legacyHeaderInput, legacyHeaderOutput](func(context.Context, *legacyHeaderInput) (*legacyHeaderOutput, error) {
		calls.Add(1)
		out := &legacyHeaderOutput{Status: legacy.Status{Status: "ok"}, Rows: []*legacyHeaderRow{{ID: 7}}}
		cause := errors.New("PRIVATE diagnostic")
		switch mode {
		case "success":
			return out, nil
		case "plain":
			return nil, cause
		case "lookup-forbidden":
			return nil, readerlookup.EmptyResult(true)
		case "lookup-not-found":
			return nil, readerlookup.EmptyResult(false)
		case "explicit-forbidden":
			return nil, &legacy.Error{Code: stdhttp.StatusForbidden, Message: "authored read denial", Err: cause}
		case "explicit-not-found":
			return nil, &legacy.Error{Code: stdhttp.StatusNotFound, Message: "authored missing record", Err: cause}
		case "wrapped-legacy-not-found":
			return nil, fmt.Errorf("private wrapper: %w", &legacy.Error{Code: stdhttp.StatusNotFound, Message: "authored missing record", Err: cause})
		case "wrapped-legacy-denial":
			return nil, fmt.Errorf("private wrapper: %w", &legacy.Error{Code: stdhttp.StatusForbidden, Message: "authored read denial", Err: cause})
		case "typed":
			out.Status.Status = "error"
			return out, &modern.Error{Code: 409, Cause: cause, Payload: out}
		case "wrapped-typed":
			out.Status.Status = "error"
			return out, fmt.Errorf("private wrapper: %w", &modern.Error{Code: 409, Cause: cause, Payload: out})
		case "joined-typed":
			out.Status.Status = "error"
			return out, errors.Join(&modern.Error{Code: 409, Cause: cause, Payload: out}, errors.New("private joined"))
		case "map":
			return nil, &modern.Error{Code: 409, Cause: cause, Payload: map[string]any{"authored": true}}
		case "nil":
			return nil, &modern.Error{Code: 409, Cause: cause, Payload: nil}
		case "response", "forbidden-response":
			code := 409
			if mode == "forbidden-response" {
				code = stdhttp.StatusForbidden
			}
			return nil, &modern.Error{Code: code, Cause: cause, Payload: modern.NewBuffered(modern.WithBytes([]byte("authored bytes")), modern.WithStatusCode(code), modern.WithHeader("Content-Type", "application/x-authored"), modern.WithHeader("X-Owner", "app"))}
		default:
			t.Fatalf("unknown mode %s", mode)
			return nil, nil
		}
	})
	a, err := bootstrap.BuildArtifact(bootstrap.ArtifactInput{Component: c, InputType: reflect.TypeFor[legacyHeaderInput](), OutputType: reflect.TypeFor[legacyHeaderOutput](), Handler: fn})
	if err != nil {
		t.Fatal(err)
	}
	rt, err := druntime.NewRuntime([]*registry.RegisteredComponent{{Component: a.Component, Input: a.Input, Output: a.Output, OutputType: reflect.TypeFor[legacyHeaderOutput](), Handler: fn}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rt.Shutdown(t.Context()) })
	return NewHandler(rt, nil, "legacy-envelope-proof"), calls
}
func TestLegacySynthesizedErrorContentTypeBoundary(t *testing.T) {
	for _, compressed := range []bool{false, true} {
		var policy *spec.ResponseCompression
		if compressed {
			policy = &spec.ResponseCompression{Encoding: "gzip", MinSizeBytes: 0}
		}
		for _, mode := range []string{"binding", "invalid-path", "plain", "success", "typed", "wrapped-typed", "joined-typed", "map", "nil", "response", "forbidden-response", "explicit-forbidden", "wrapped-legacy-denial", "explicit-not-found", "wrapped-legacy-not-found"} {
			t.Run(fmt.Sprintf("gzip%v/%s", compressed, mode), func(t *testing.T) {
				invalidPath := mode == "invalid-path"
				h, calls := legacyHeaderHandler(t, mode, policy, invalidPath)
				server := httptest.NewServer(h)
				defer server.Close()
				transport := &stdhttp.Transport{DisableCompression: true}
				defer transport.CloseIdleConnections()
				client := &stdhttp.Client{Transport: transport}
				methods := []string{"GET"}
				raw := mode == "response" || mode == "forbidden-response"
				forbidden := mode == "explicit-forbidden" || mode == "wrapped-legacy-denial"
				notFound := mode == "explicit-not-found" || mode == "wrapped-legacy-not-found"
				if mode == "binding" || invalidPath || mode == "plain" || mode == "typed" || raw || forbidden || notFound {
					methods = append(methods, "HEAD")
				}
				if forbidden || mode == "forbidden-response" || notFound {
					methods = append(methods, "PATCH")
				}
				path := "/records"
				if invalidPath {
					path += "/fixture-credential-marker"
				}
				for _, method := range methods {
					rec := httptest.NewRecorder()
					req := httptest.NewRequest(method, path, nil)
					if mode != "binding" {
						req.Header.Set("Authorization", "source test credential")
					}
					h.ServeHTTP(rec, req)
					network, err := stdhttp.NewRequest(method, server.URL+path, nil)
					if err != nil {
						t.Fatal(err)
					}
					if mode != "binding" {
						network.Header.Set("Authorization", "source test credential")
					}
					res, err := client.Do(network)
					if err != nil {
						t.Fatal(err)
					}
					wire, err := io.ReadAll(res.Body)
					res.Body.Close()
					if err != nil {
						t.Fatal(err)
					}
					status := 409
					contentType := "application/json"
					if mode == "binding" {
						status = 401
					}
					if invalidPath {
						status = stdhttp.StatusBadRequest
					}
					if mode == "plain" {
						status = 500
					}
					if mode == "success" {
						status = 200
					}
					if forbidden || mode == "forbidden-response" {
						status = stdhttp.StatusForbidden
					}
					if notFound {
						status = stdhttp.StatusNotFound
					}
					if raw {
						contentType = "application/x-authored"
					}
					if rec.Code != status || res.StatusCode != status {
						t.Fatalf("method=%s recorder=%d network=%d", method, rec.Code, res.StatusCode)
					}
					if rec.Header().Get("Content-Type") != contentType || res.Header.Get("Content-Type") != contentType {
						t.Errorf("method=%s recorder%d/%s network%d/%s", method, rec.Code, rec.Header().Get("Content-Type"), res.StatusCode, res.Header.Get("Content-Type"))
					}
					if method == "HEAD" {
						if len(wire) != 0 || rec.Body.Len() != 0 || res.ContentLength <= 0 {
							t.Fatalf("HEAD representation changed: %v recbody%d", res.Header, rec.Body.Len())
						}
						continue
					}
					decoded := wire
					if compressed && !raw {
						if res.Header.Get("Content-Encoding") != "gzip" || rec.Header().Get("Content-Encoding") != "gzip" {
							t.Fatal("existing compression missing")
						}
						decoded = decodeGzip(t, wire)
					} else if res.Header.Get("Content-Encoding") != "" {
						t.Fatal("unexpected compression")
					}
					if invalidPath {
							expected := `{"status":"error","message":"ID must be an integer","errors":[{"view":"records","parameter":"ID","statusCode":400,"message":"ID must be an integer"}],"rows":[],"other":null}`
						recorded := rec.Body.Bytes()
						if compressed {
							recorded = decodeGzip(t, recorded)
						}
						if string(decoded) != expected || string(recorded) != expected {
							t.Fatalf("invalid path error envelope changed: recorder=%s network=%s", recorded, decoded)
						}
					}
					if mode == "nil" && string(decoded) != "null" {
						t.Fatalf("explicit nil %s", decoded)
					}
					if mode == "map" && string(decoded) != `{"authored":true}` {
						t.Fatalf("map owner %s", decoded)
					}
					if raw && (string(decoded) != "authored bytes" || res.Header.Get("X-Owner") != "app") {
						t.Fatal("explicit Response changed")
					}
					if forbidden || notFound {
						expected := `{"status":"error","message":"authored read denial","errors":["authored read denial"],"rows":null,"other":null}`
						switch mode {
						case "explicit-not-found":
							expected = `{"status":"error","message":"authored missing record","errors":["authored missing record"],"rows":null,"other":null}`
						case "wrapped-legacy-not-found":
							expected = `{"status":"error","message":"private wrapper: authored missing record","rows":null,"other":null}`
						case "wrapped-legacy-denial":
							expected = `{"status":"error","message":"private wrapper: authored read denial","rows":null,"other":null}`
						}
						recorded := rec.Body.Bytes()
						if compressed {
							recorded = decodeGzip(t, recorded)
						}
						if string(decoded) != expected || string(decoded) != string(recorded) {
							t.Fatalf("JSON error envelope changed: %s", decoded)
						}
					}
					if strings.Contains(string(decoded), "PRIVATE") || (mode != "wrapped-legacy-denial" && mode != "wrapped-legacy-not-found" && strings.Contains(string(decoded), "private wrapper")) || strings.Contains(string(decoded), "private joined") {
						t.Fatalf("private diagnostics leaked: %s", decoded)
					}
				}
				if (mode == "binding" || invalidPath) && calls.Load() != 0 {
					t.Fatal("binding failure executed handler")
				}
			})
		}
	}
}
func TestLegacyReaderDenialsKeepJSONContentType(t *testing.T) {
	for _, tc := range []struct {
		mode, contentType string
		status            int
	}{
		{"lookup-forbidden", "application/json", stdhttp.StatusForbidden},
		{"lookup-not-found", "application/json", stdhttp.StatusNotFound},
		{"explicit-forbidden", "application/json", stdhttp.StatusForbidden},
		{"explicit-not-found", "application/json", stdhttp.StatusNotFound},
		{"wrapped-legacy-denial", "application/json", stdhttp.StatusForbidden},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			h, calls := legacyHeaderHandler(t, tc.mode, nil, true)
			req := httptest.NewRequest(stdhttp.MethodGet, "/records", nil)
			req.Header.Set("Authorization", "fixture")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.status || rec.Header().Get("Content-Type") != tc.contentType || calls.Load() != 1 {
				t.Fatalf("reader denial status=%d content-type=%q handler-calls=%d", rec.Code, rec.Header().Get("Content-Type"), calls.Load())
			}
			body := rec.Body.String()
			if !strings.Contains(body, `"status":"error"`) || !strings.Contains(body, `"rows":[]`) || strings.Contains(body, "PRIVATE") {
				t.Fatal("reader denial lost its declared envelope or exposed diagnostics")
			}
		})
	}
}

func TestLegacySynthesizedErrorDeclaredReaderData(t *testing.T) {
	h, calls := legacyHeaderHandler(t, "binding", nil, true)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/records", nil))
	if rec.Code != 401 || rec.Header().Get("Content-Type") != "application/json" || !strings.Contains(rec.Body.String(), `"rows":[]`) || !strings.Contains(rec.Body.String(), `"other":null`) || calls.Load() != 0 {
		t.Fatalf("fresh declared reader envelope %d %s %s", rec.Code, rec.Header().Get("Content-Type"), rec.Body.String())
	}
}
func TestLegacySynthesizedHeaderDoesNotChangeModern(t *testing.T) {
	required := true
	c := &spec.Component{Key: spec.Key{Kind: spec.KindComponent, Scope: "example.com/modern", Name: "modern"}, Routes: []*spec.Route{{Method: "GET", Path: "/modern"}}, Parameters: []*spec.Parameter{{Name: "Credential", Required: &required, ErrorStatusCode: 401, Source: spec.BindSource{Kind: "header", Name: "Authorization"}}, {Name: "Status", Source: spec.BindSource{Kind: "output", Name: "status"}}}}
	fn := custom.NewFunc[legacyHeaderInput, legacyHeaderModernOutput](func(context.Context, *legacyHeaderInput) (*legacyHeaderModernOutput, error) {
		t.Fatal("ran rejected handler")
		return nil, nil
	})
	a, err := bootstrap.BuildArtifact(bootstrap.ArtifactInput{Component: c, InputType: reflect.TypeFor[legacyHeaderInput](), OutputType: reflect.TypeFor[legacyHeaderModernOutput](), Handler: fn})
	if err != nil {
		t.Fatal(err)
	}
	rt, err := druntime.NewRuntime([]*registry.RegisteredComponent{{Component: a.Component, Input: a.Input, Output: a.Output, OutputType: reflect.TypeFor[legacyHeaderModernOutput](), Handler: fn}})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Shutdown(t.Context())
	rec := httptest.NewRecorder()
	NewHandler(rt, nil, "modern-proof").ServeHTTP(rec, httptest.NewRequest("GET", "/modern", nil))
	if rec.Code != 401 || rec.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("modern changed %d %s", rec.Code, rec.Header().Get("Content-Type"))
	}
}

type legacyHeaderBadOutput struct{ legacy.Status }

func (legacyHeaderBadOutput) MarshalJSON() ([]byte, error) {
	return nil, errors.New("PRIVATE marshal sentinel")
}

func TestLegacySynthesizedEncodingFailureResetsJSON(t *testing.T) {
	required := true
	c := &spec.Component{Key: spec.Key{Kind: spec.KindComponent, Scope: "example.com/encoding", Name: "encoding"}, Routes: []*spec.Route{{Method: "GET", Path: "/encoding"}}, Settings: &spec.Settings{ResponseCompression: &spec.ResponseCompression{Encoding: "gzip", MinSizeBytes: 0}}, Parameters: []*spec.Parameter{{Name: "Credential", Required: &required, ErrorStatusCode: 401, Source: spec.BindSource{Kind: "header", Name: "Authorization"}}, {Name: "Status", Source: spec.BindSource{Kind: "output", Name: "status"}}}}
	fn := custom.NewFunc[legacyHeaderInput, legacyHeaderBadOutput](func(context.Context, *legacyHeaderInput) (*legacyHeaderBadOutput, error) {
		t.Fatal("binding failure ran handler")
		return nil, nil
	})
	a, err := bootstrap.BuildArtifact(bootstrap.ArtifactInput{Component: c, InputType: reflect.TypeFor[legacyHeaderInput](), OutputType: reflect.TypeFor[legacyHeaderBadOutput](), Handler: fn})
	if err != nil {
		t.Fatal(err)
	}
	rt, err := druntime.NewRuntime([]*registry.RegisteredComponent{{Component: a.Component, Input: a.Input, Output: a.Output, OutputType: reflect.TypeFor[legacyHeaderBadOutput](), Handler: fn}})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Shutdown(t.Context())
	h := NewHandler(rt, nil, "encoding-proof")
	preset := stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Content-Length", "3")
		h.ServeHTTP(w, r)
	})
	rec := httptest.NewRecorder()
	preset.ServeHTTP(rec, httptest.NewRequest("GET", "/encoding", nil))
	if rec.Code != 500 || rec.Header().Get("Content-Type") != "application/json" || rec.Header().Get("Content-Encoding") != "" || strings.Contains(rec.Body.String(), "PRIVATE") {
		t.Fatalf("fallback recorder %d %v %s", rec.Code, rec.Header(), rec.Body.String())
	}
	server := httptest.NewServer(preset)
	defer server.Close()
	transport := &stdhttp.Transport{DisableCompression: true}
	defer transport.CloseIdleConnections()
	response, err := (&stdhttp.Client{Transport: transport}).Get(server.URL + "/encoding")
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(response.Body)
	response.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != 500 || response.Header.Get("Content-Type") != "application/json" || response.Header.Get("Content-Encoding") != "" || string(body) != rec.Body.String() || response.ContentLength != int64(len(body)) {
		t.Fatalf("fallback network %d %v %s", response.StatusCode, response.Header, body)
	}
}
