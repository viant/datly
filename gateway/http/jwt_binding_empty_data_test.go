package http

import (
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"testing"
	"time"

	jwtv5 "github.com/golang-jwt/jwt/v5"
	"github.com/viant/bindly"
	"github.com/viant/datly/bootstrap"
	druntime "github.com/viant/datly/runtime"
	dauth "github.com/viant/datly/runtime/auth"
	"github.com/viant/datly/runtime/handler/custom"
	"github.com/viant/datly/runtime/registry"
	"github.com/viant/datly/spec"
	"github.com/viant/scy"
	"github.com/viant/scy/auth/jwt"
	"github.com/viant/scy/auth/jwt/verifier"
	xcodec "github.com/viant/xdatly/codec"
	modern "github.com/viant/xdatly/response"
)

func TestHTTPJWTBindingUnauthorizedEmptyData(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	publicKey, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	factory, err := dauth.New(t.Context(), &dauth.Config{JWTValidator: &verifier.Config{RSA: []*scy.Resource{{URL: "test-public-key", Data: pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: publicKey})}}}})
	if err != nil {
		t.Fatal(err)
	}
	token, err := jwtv5.NewWithClaims(jwtv5.SigningMethodRS256, jwtv5.MapClaims{"sub": "test-user", "exp": time.Now().Add(time.Hour).Unix()}).SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	const invalid = "Bearer invalid.token.signature"
	claimsCodec, err := factory.New(&xcodec.Config{Body: dauth.JwtClaim, SourceType: reflect.TypeFor[string](), DestinationType: reflect.TypeFor[*jwt.Claims]()})
	if err != nil {
		t.Fatal(err)
	}
	_, nestedVerificationError := claimsCodec.Value(t.Context(), invalid)
	if nestedVerificationError == nil {
		t.Fatal("expected nested JWT verification error")
	}
	type input struct {
		Jwt  *jwt.Claims `parameter:"Jwt,kind=header,in=Authorization,dataType=string,required,errorCode=401" codec:"JwtClaim"`
		Mode string      `parameter:"Mode,kind=query,in=mode"`
	}
	type output struct {
		modern.Status
		Data []int `json:"data"`
	}
	const optedPath = "/categories"
	for _, compressed := range []bool{false, true} {
		component := &spec.Component{
			Key: spec.Key{Kind: spec.KindComponent, Scope: "example.com/transport", Name: "Categories"},
			Routes: []*spec.Route{
				{Method: http.MethodGet, Path: optedPath},
				{Method: http.MethodGet, Path: "/other"},
				{Method: http.MethodPost, Path: optedPath},
			},
			Settings: &spec.Settings{Output: &spec.OutputSettings{JWTBindingUnauthorizedEmptyDataPath: optedPath}},
		}
		if compressed {
			component.Settings.ResponseCompression = &spec.ResponseCompression{Encoding: "gzip"}
		}
		artifact, err := bootstrap.BuildArtifact(bootstrap.ArtifactInput{Component: component, InputType: reflect.TypeFor[input](), OutputType: reflect.TypeFor[output](), CodecFactory: factory})
		if err != nil {
			t.Fatal(err)
		}
		calls := 0
		runtime, err := druntime.NewRuntime([]*registry.RegisteredComponent{{
			Component: artifact.Component, Input: artifact.Input, Output: artifact.Output, OutputType: reflect.TypeFor[output](),
			Handler: custom.NewFunc[input, output](func(_ context.Context, i *input) (*output, error) {
				calls++
				switch i.Mode {
				case "explicit":
					return nil, &modern.Error{Code: 401, Payload: map[string]bool{"explicit": true}}
				case "nested":
					auth := &bindly.BindingError{Name: "Jwt", Kind: "header", In: "Authorization", Code: 401, Cause: nestedVerificationError}
					return nil, &bindly.BindingError{Name: "Nested", Kind: "component", Cause: auth}
				}
				return &output{Data: []int{1}}, nil
			}),
		}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { runtime.Shutdown(context.Background()) })
		handler := NewHandler(runtime, nil, "jwt-empty-data")
		for _, tc := range []struct {
			name, method, path, credential string
			status                         int
			data                           string
			invokesHandler                 bool
		}{
			{"opted in", http.MethodGet, optedPath, invalid, 401, "[]", false},
			{"other path", http.MethodGet, "/other", invalid, 401, "", false},
			{"other method", http.MethodPost, optedPath, invalid, 401, "", false},
			{"missing header", http.MethodGet, optedPath, "", 401, "", false},
			{"verified", http.MethodGet, optedPath, "Bearer " + token, 200, "[1]", true},
			{"nested JWT failure", http.MethodGet, optedPath + "?mode=nested", "Bearer " + token, 401, "", true},
			{"explicit public body", http.MethodGet, optedPath + "?mode=explicit", "Bearer " + token, 401, "", true},
		} {
			t.Run(tc.name+"/gzip="+strconv.FormatBool(compressed), func(t *testing.T) {
				request := httptest.NewRequest(tc.method, tc.path, nil)
				if tc.credential != "" {
					request.Header.Set("Authorization", tc.credential)
				}
				before := calls
				recorder := httptest.NewRecorder()
				handler.ServeHTTP(recorder, request)
				if recorder.Code != tc.status || recorder.Header().Get("Content-Type") != "application/json" {
					t.Fatalf("status=%d content-type=%s", recorder.Code, recorder.Header().Get("Content-Type"))
				}
				if (calls == before+1) != tc.invokesHandler {
					t.Fatalf("unexpected handler calls delta=%d", calls-before)
				}
				var body map[string]json.RawMessage
				decoder := json.NewDecoder(recorder.Body)
				if compressed {
					if recorder.Header().Get("Content-Encoding") != "gzip" {
						t.Fatalf("missing gzip encoding: %v", recorder.Header())
					}
					reader, err := gzip.NewReader(recorder.Body)
					if err != nil {
						t.Fatal(err)
					}
					defer reader.Close()
					decoder = json.NewDecoder(reader)
				}
				if err := decoder.Decode(&body); err != nil {
					t.Fatal(err)
				}
				if string(body["data"]) != tc.data {
					t.Fatalf("data=%s, expected %s (%v)", body["data"], tc.data, body)
				}
				if (tc.credential == invalid || tc.name == "nested JWT failure") && (string(body["status"]) != `"error"` || string(body["message"]) != `"Unauthorized"` || string(body["error"]) != `"Unauthorized"`) {
					t.Fatalf("unexpected error envelope: %v", body)
				}
				if tc.name == "explicit public body" && (len(body) != 1 || string(body["explicit"]) != "true") {
					t.Fatalf("explicit response changed: %v", body)
				}
			})
		}
	}
}
