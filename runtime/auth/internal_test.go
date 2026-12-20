package auth

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"reflect"
	"strings"
	"testing"
	"time"

	jwtv5 "github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
	"github.com/viant/datly/internal/jobctx"
	"github.com/viant/scy"
	"github.com/viant/scy/auth/jwt"
	"github.com/viant/scy/auth/jwt/verifier"
	"github.com/viant/xdatly/codec"
	xexec "github.com/viant/xdatly/handler/exec"
)

func TestInternalCredentialsAreScoped(t *testing.T) {
	ctx := t.Context()
	external, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	der, err := x509.MarshalPKIXPublicKey(&external.PublicKey)
	require.NoError(t, err)
	cfg := &Config{JWTValidator: &verifier.Config{RSA: []*scy.Resource{{URL: "public", Data: pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})}}},
		InternalWarmupJWT: true, InternalJobJWT: true, ClaimPolicy: &ClaimPolicy{Issuer: "fixture", Audience: "external", RequireSubject: true}}
	service, err := New(ctx, cfg)
	require.NoError(t, err)
	peer, err := New(ctx, cfg)
	require.NoError(t, err)
	c, err := service.New(&codec.Config{Body: JwtClaim, SourceType: reflect.TypeFor[string](), DestinationType: reflect.TypeFor[*jwt.Claims]()})
	require.NoError(t, err)
	job := xexec.JobContext{JobID: "run", UserID: "7"}
	claims := map[string]any{"iss": "fixture", "sub": "member", "user_id": 7}
	warm := xexec.WithCacheWarmup(ctx, xexec.WarmupPhaseFill)
	for _, invalid := range []context.Context{ctx, warm, xexec.WithJob(ctx, job)} {
		_, _, err := service.JobCredential(invalid, "tenant", claims)
		require.Error(t, err)
	}
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	active := jobctx.WithClaim(run, job)
	bound, token, err := service.JobCredential(active, "tenant", claims)
	require.NoError(t, err)
	raw := strings.TrimPrefix(token, "Bearer ")
	metadata, ok := xexec.JobFromContext(bound)
	require.True(t, ok)
	require.Equal(t, "tenant", metadata.TenantID)
	require.False(t, xexec.InvocationFromContext(bound).MayBypassRowAuthorization())
	value, err := c.Value(bound, token)
	require.NoError(t, err)
	got := value.(*jwt.Claims)
	require.Equal(t, 7, got.UserID)
	require.Equal(t, time.Minute, got.ExpiresAt.Sub(got.IssuedAt.Time))
	require.True(t, got.VerifyAudience(jobAudience, true))
	_, err = service.VerifyIdentity(bound, raw)
	require.NoError(t, err)
	other, _, err := service.JobCredential(jobctx.WithClaim(ctx, job), "tenant", claims)
	require.NoError(t, err)
	warmToken, err := service.WarmupCredential(ctx)
	require.NoError(t, err)
	_, err = c.Value(warm, warmToken)
	require.NoError(t, err)
	_, err = peer.VerifyIdentity(bound, raw)
	require.Error(t, err)
	_, err = peer.VerifyIdentity(warm, strings.TrimPrefix(warmToken, "Bearer "))
	require.Error(t, err)
	for name, scope := range map[string]context.Context{
		"public": ctx, "warmup": warm, "unbound": active, "other run": other,
		"changed metadata": xexec.WithJob(bound, job),
		"crossed purpose":  xexec.WithCacheWarmup(bound, xexec.WarmupPhaseFill),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := c.Value(scope, token)
			require.Error(t, err)
			_, err = service.VerifyIdentity(scope, raw)
			require.Error(t, err)
		})
	}
	_, err = c.Value(bound, warmToken)
	require.Error(t, err)
	expired, err := service.sign(jwtv5.MapClaims{"iss": "fixture", "sub": "test"}, jobAudience, time.Now().Add(-time.Second))
	require.NoError(t, err)
	_, err = service.verifyInternal(strings.TrimPrefix(expired, "Bearer "), jobAudience, "fixture")
	require.Error(t, err)
	_, err = service.verifyInternal(raw, warmupAudience, "fixture")
	require.Error(t, err)
	_, err = service.verifyInternal(raw, jobAudience, "different")
	require.Error(t, err)
	ordinary, err := jwtv5.NewWithClaims(jwtv5.SigningMethodRS256, jwtv5.MapClaims{"iss": "fixture", "sub": "test", "aud": "external", "exp": time.Now().Add(time.Minute).Unix()}).SignedString(external)
	require.NoError(t, err)
	_, err = c.Value(active, ordinary)
	require.NoError(t, err)
	_, err = c.Value(bound, ordinary)
	require.Error(t, err)
	cancel()
	_, err = service.VerifyIdentity(context.WithoutCancel(bound), raw)
	require.Error(t, err)
}
