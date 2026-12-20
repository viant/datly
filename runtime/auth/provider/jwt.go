package provider

import (
	"context"
	"fmt"
	"maps"

	scyauth "github.com/viant/scy/auth"
	"github.com/viant/scy/auth/jwt"
	xauth "github.com/viant/xdatly/auth"
)

type jwtAuthenticator struct {
	verify func(context.Context, string) (*jwt.Claims, error)
}

// WithJWTVerification returns an independent provider whose JWT authenticator
// shares the host's context-aware verification. Verifier and Signer retain
// their original external-only configuration.
func (s *Service) WithJWTVerification(verify func(context.Context, string) (*jwt.Claims, error)) *Service {
	result := *s
	result.authenticators = maps.Clone(s.authenticators)
	result.authenticators[xauth.VendorJWT] = &jwtAuthenticator{verify: verify}
	return &result
}

func (*jwtAuthenticator) BasicAuth(context.Context, string, string) (*scyauth.Token, error) {
	return nil, fmt.Errorf("%w: JWT does not support basic authentication", xauth.ErrUnsupportedVendor)
}
func (a *jwtAuthenticator) VerifyIdentity(ctx context.Context, token string) (*jwt.Claims, error) {
	return a.verify(ctx, token)
}
func (*jwtAuthenticator) ReissueIdentityToken(context.Context, string, string) (*scyauth.Token, error) {
	return nil, fmt.Errorf("%w: JWT does not reissue identity tokens", xauth.ErrUnsupportedVendor)
}
func (*jwtAuthenticator) ResetCredentials(context.Context, string, string) error {
	return fmt.Errorf("%w: JWT does not reset credentials", xauth.ErrUnsupportedVendor)
}

var _ xauth.Authenticator = (*jwtAuthenticator)(nil)
