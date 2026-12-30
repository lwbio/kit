package workload

import (
	"context"
	"strings"

	"github.com/lwbio/kit/authz"
	"github.com/lwbio/kit/internal/rpcmeta"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Credential carries opaque user evidence. Only the user adapter interprets its contents.
type Credential struct {
	Token   string
	Binding []byte
}

// UserCredentials may reject a machine method if the context requires delegated delivery.
type UserCredentials interface {
	Credentials(context.Context, string, authz.Method) (Credential, error)
}

func (c Credential) validate(required bool) error {
	if !required && (c.Token != "" || c.Binding != nil) {
		return status.Error(codes.InvalidArgument, "unexpected user credential")
	}
	if required && (c.Token == "" || strings.ContainsAny(c.Token, " \t\r\n")) {
		return status.Error(codes.Unauthenticated, "invalid user credential")
	}
	if c.Binding != nil && (len(c.Binding) == 0 || len(c.Binding) > 1024) {
		return status.Error(codes.InvalidArgument, "invalid credential binding")
	}
	return nil
}

// Never combine caller-supplied credentials with authenticated transport metadata.
func readCredential(md metadata.MD, required bool) (Credential, error) {
	var c Credential
	for k, vs := range md {
		if !rpcmeta.Reserved(k) {
			continue
		}
		switch k {
		case rpcmeta.User:
			if !required || len(vs) != 1 {
				return c, status.Error(codes.InvalidArgument, "unexpected or duplicate credential")
			}
			scheme, raw, ok := strings.Cut(vs[0], " ")
			if !ok || !strings.EqualFold(scheme, "Bearer") {
				return c, status.Error(codes.Unauthenticated, "invalid credential")
			}
			c.Token = raw
		case rpcmeta.Binding:
			if !required || len(vs) != 1 {
				return c, status.Error(codes.InvalidArgument, "unexpected or duplicate binding")
			}
			c.Binding = []byte(vs[0])
		default:
			return c, status.Error(codes.Unauthenticated, "reserved credential header")
		}
	}
	return c, c.validate(required)
}
