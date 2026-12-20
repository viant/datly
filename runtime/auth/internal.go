package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	jwtv5 "github.com/golang-jwt/jwt/v5"
	"github.com/viant/datly/internal/jobctx"
	"github.com/viant/scy/auth/jwt"
	xexec "github.com/viant/xdatly/handler/exec"
)

const (
	warmupAudience = "datly:cache-warmup"
	jobAudience    = "datly:async-job"
)

type credentialKey struct{}
type binding struct {
	claim  *jobctx.Claim
	job    xexec.JobContext
	digest [32]byte
	issuer string
}

var errInternal = errors.New("invalid internal JWT context")

// JobCredential binds an application-supplied identity to this server and
// execution. The caller must validate ownership before invoking it and use
// the returned context for all authorized component calls.
func (s *Service) JobCredential(ctx context.Context, tenant string, values map[string]any) (context.Context, string, error) {
	claim, ok := jobctx.Current(ctx)
	if s == nil || !s.jobsEnabled || !ok || ctx.Value(credentialKey{}) != nil {
		return nil, "", errInternal
	}
	job, _ := xexec.JobFromContext(ctx)
	job.TenantID = tenant
	claims := jwtv5.MapClaims{}
	for name, value := range values {
		switch strings.ToLower(name) {
		case "iat", "nbf", "exp", "aud", "jti", "job_id":
			return nil, "", fmt.Errorf("reserved job JWT claim %q", name)
		}
		claims[name] = value
	}
	issuer, _ := claims["iss"].(string)
	subject, _ := claims["sub"].(string)
	if strings.TrimSpace(issuer) == "" || strings.TrimSpace(subject) == "" || (s.policy.Issuer != "" && issuer != s.policy.Issuer) {
		return nil, "", errInternal
	}
	// Two claims for the same ID in one second must still be distinct.
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, "", err
	}
	claims["jti"] = hex.EncodeToString(nonce[:])
	claims["job_id"] = job.JobID
	bearer, err := s.sign(claims, jobAudience, time.Now().Add(time.Minute))
	if err != nil {
		return nil, "", err
	}
	bound := binding{claim: claim, job: job, digest: sha256.Sum256([]byte(strings.TrimPrefix(bearer, "Bearer "))), issuer: issuer}
	return context.WithValue(xexec.WithJob(ctx, job), credentialKey{}, bound), bearer, nil
}

func (s *Service) sign(claims jwtv5.MapClaims, audience string, expiry time.Time) (string, error) {
	claims["iat"] = time.Now().Unix()
	claims["exp"] = expiry.Unix()
	claims["aud"] = audience
	if s.policy.Issuer != "" {
		claims["iss"] = s.policy.Issuer
	}
	if claims["iss"] == nil {
		claims["iss"] = "datly-internal"
	}
	raw, err := jwtv5.NewWithClaims(jwtv5.SigningMethodRS256, claims).SignedString(s.internalKey)
	if err != nil {
		return "", err
	}
	return "Bearer " + raw, nil
}

// VerifyIdentity is also used by the JWT authenticator. The raw public verifier
// and its published keys never include the ephemeral key.
func (s *Service) VerifyIdentity(ctx context.Context, raw string) (*jwt.Claims, error) {
	claims, _, err := s.verify(ctx, raw)
	return claims, err
}

func (s *Service) verify(ctx context.Context, raw string) (*jwt.Claims, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if bound, ok := ctx.Value(credentialKey{}).(binding); ok {
		claim, live := jobctx.Current(ctx)
		job, _ := xexec.JobFromContext(ctx)
		if !live || !s.jobsEnabled || claim != bound.claim || job != bound.job || sha256.Sum256([]byte(raw)) != bound.digest {
			return nil, true, errInternal
		}
		claims, err := s.verifyInternal(raw, jobAudience, bound.issuer)
		if err != nil {
			return nil, true, errInternal
		}
		return claims, true, nil
	}
	if s.warmupEnabled && xexec.IsCacheWarmup(ctx) {
		if _, job := xexec.JobFromContext(ctx); job {
			return nil, true, errInternal
		}
		issuer := s.policy.Issuer
		if issuer == "" {
			issuer = "datly-internal"
		}
		if claims, err := s.verifyInternal(raw, warmupAudience, issuer); err == nil {
			return claims, true, nil
		}
	}
	// Unbound async replay must still reverify the original external credential.
	claims, err := s.verifier.VerifyClaims(ctx, raw)
	return claims, false, err
}

func (s *Service) verifyInternal(raw, audience, issuer string) (*jwt.Claims, error) {
	token, err := jwtv5.Parse(raw, func(*jwtv5.Token) (any, error) { return &s.internalKey.PublicKey, nil },
		jwtv5.WithValidMethods([]string{"RS256"}), jwtv5.WithExpirationRequired(), jwtv5.WithAudience(audience), jwtv5.WithIssuer(issuer))
	if err != nil {
		return nil, errInternal
	}
	return jwt.NewClaim(token)
}
