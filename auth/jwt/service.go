package jwt

import (
	"context"
	"errors"
	"maps"
	"strings"
	"time"

	"github.com/lwbio/kit/auth/identity"
)

type ServiceConfig struct {
	// MaxTokenLifetime requires signed iat and exp within this interval when positive.
	MaxTokenLifetime time.Duration
	// IDClaim selects an issuer-controlled application identifier instead of Principals.
	IDClaim string
	// CheckActive runs after local verification on each request or new stream.
	CheckActive func(context.Context, string) error
	JWTConfig
	// Principals maps verified application subjects to logical service IDs.
	Principals map[string]string
	// Require an issuer-controlled string claim unique to machine tokens.
	MachineClaim, MachineValue string
}

type ServiceVerifier struct {
	tokens *Verifier
	cfg    ServiceConfig
}

func NewServiceVerifier(cfg ServiceConfig) (*ServiceVerifier, error) {
	s := cfg
	if s.MaxTokenLifetime < 0 {
		return nil, errors.New("auth: invalid maximum token lifetime")
	}
	usingClaim := s.IDClaim != ""
	usingMapping := len(s.Principals) > 0
	if usingClaim == usingMapping || strings.TrimSpace(s.IDClaim) != s.IDClaim || s.IDClaim == s.MachineClaim ||
		strings.TrimSpace(s.MachineClaim) == "" || strings.TrimSpace(s.MachineValue) == "" {
		return nil, errors.New("auth: choose principals or ID claim and supply a distinct machine claim")
	}
	switch s.MachineClaim {
	case "tokenType", "aud", "iss", "sub", "exp", "iat", "nbf":
		return nil, errors.New("auth: expected a distinct machine token claim")
	}
	for sub, id := range s.Principals {
		if strings.TrimSpace(sub) == "" || !identity.ValidActorID(id) {
			return nil, errors.New("auth: invalid service principal")
		}
	}

	v, err := NewVerifier(s.JWTConfig)
	if err != nil {
		return nil, err
	}
	v.maxLifetime = s.MaxTokenLifetime
	s.Principals = maps.Clone(s.Principals)
	return &ServiceVerifier{v, s}, nil
}

func (v *ServiceVerifier) VerifyService(ctx context.Context, raw string) (identity.Service, error) {
	var service identity.Service
	p, err := v.tokens.Verify(ctx, raw)
	if err != nil {
		return service, err
	}
	c := v.cfg
	if p.Claims[c.MachineClaim] != c.MachineValue {
		return service, errInvalid
	}
	if c.IDClaim != "" {
		service.ID, _ = p.Claims[c.IDClaim].(string)
	} else {
		service.ID = c.Principals[p.Subject]
	}
	if !identity.ValidActorID(service.ID) {
		return identity.Service{}, errInvalid
	}
	service.ClientID, _ = p.Claims["azp"].(string)
	if c.CheckActive != nil {
		if err := c.CheckActive(ctx, raw); err != nil {
			return identity.Service{}, err
		}
	}
	return service, nil
}
