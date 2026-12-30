package workload

import (
	"context"
	"net/http"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// AuthenticateHTTP 只接受服务器终止的 TLS。方法名取自生成路由，禁止使用客户端请求头。
func (s Server) AuthenticateHTTP(ctx context.Context, r *http.Request, method string, req any) (context.Context, error) {
	if r == nil || r.TLS == nil || !r.TLS.HandshakeComplete {
		return nil, status.Error(codes.Unauthenticated, "secure channel required")
	}
	md := metadata.MD{}
	for name, values := range r.Header {
		md.Append(name, values...)
	}
	info := credentials.TLSInfo{State: *r.TLS, CommonAuthInfo: credentials.CommonAuthInfo{SecurityLevel: credentials.PrivacyAndIntegrity}}
	ctx = peer.NewContext(ctx, &peer.Peer{AuthInfo: info})
	verified, _, err := s.authenticate(metadata.NewIncomingContext(ctx, md), method, req)
	return verified, err
}
