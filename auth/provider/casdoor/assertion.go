package casdoor

import (
	"context"
	"crypto/rsa"
	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"github.com/google/uuid"
	"github.com/lwbio/kit/auth/provider"
	"net/url"
	"time"
)

// JWTBearer exchanges an authenticated account's ID for Casdoor tokens.
// Callers must verify the returned subject and organization before issuing a session.
func (c *TokenClient) JWTBearer(ctx context.Context, userID string, key *rsa.PrivateKey) (Tokens, error) {
	if userID == "" || key == nil {
		return Tokens{}, provider.ErrInvalid
	}
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: key}, nil)
	if err != nil {
		return Tokens{}, err
	}
	now := time.Now()
	claims := jwt.Claims{Subject: userID, Issuer: c.api.id, Audience: jwt.Audience{c.api.endpoint + "/api/login/oauth/access_token"}, IssuedAt: jwt.NewNumericDate(now), Expiry: jwt.NewNumericDate(now.Add(time.Minute)), ID: uuid.NewString()}
	assertion, err := jwt.Signed(signer).Claims(claims).Serialize()
	if err != nil {
		return Tokens{}, err
	}
	return c.exchange(ctx, "access_token", url.Values{"grant_type": {"urn:ietf:params:oauth:grant-type:jwt-bearer"}, "assertion": {assertion}, "scope": {"openid"}})
}
