// Package httpsapi exposes the registered gRPC methods over the same trust
// boundary as the native listener. It never constructs a service or principal.
package httpsapi

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"
)

type Server struct{ *http.Server }
type Access func(*http.Request) (func(string) bool, error)
type gateway struct {
	rpc       *grpc.Server
	rest      http.Handler
	methods   map[string]protoreflect.MethodDescriptor
	authorize Access
	tools     []Tool
}

func New(addr string, tc *tls.Config, rpc *grpc.Server, access Access, tools ...Tool) (*Server, error) {
	if addr == "" || tc == nil || tc.ClientAuth != tls.RequireAndVerifyClientCert || tc.ClientCAs == nil || len(tc.Certificates) == 0 && tc.GetCertificate == nil && tc.GetConfigForClient == nil || rpc == nil || access == nil || len(tools) == 0 {
		return nil, errors.New("HTTPS requires a listener, mutual TLS identity, RPC server and MCP policy")
	}
	g := &gateway{rpc: rpc, methods: map[string]protoreflect.MethodDescriptor{}, authorize: access, tools: tools}
	for service, info := range rpc.GetServiceInfo() {
		if strings.HasPrefix(service, "grpc.") {
			continue
		}
		for _, op := range info.Methods {
			full := service + "." + op.Name
			desc, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(full))
			if err != nil {
				return nil, fmt.Errorf("missing RPC descriptor: %s", full)
			}
			g.methods["/"+service+"/"+op.Name] = desc.(protoreflect.MethodDescriptor)
		}
	}
	for _, tool := range tools {
		if err := tool.Validate(g.methods[tool.Method]); err != nil {
			return nil, err
		}
	}
	if err := g.registerREST(); err != nil {
		return nil, err
	}
	return &Server{&http.Server{Addr: addr, TLSConfig: tc.Clone(), Handler: g, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute, MaxHeaderBytes: 64 << 10}}, nil
}
func (s *Server) Start(context.Context) error {
	err := s.ListenAndServeTLS("", "")
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
func (s *Server) Stop(ctx context.Context) error { return s.Shutdown(ctx) }

func (g *gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if r.TLS == nil || r.Header.Get("Origin") != "" || r.Header.Get("X-HTTP-Method-Override") != "" || r.URL.RawPath != "" {
		w.WriteHeader(403)
		return
	}
	if r.URL.Path != "/mcp" && !strings.HasPrefix(r.URL.Path, "/rpc/") && g.methods[r.URL.Path] == nil {
		g.rest.ServeHTTP(w, r)
		return
	}
	if r.URL.RawQuery != "" {
		w.WriteHeader(400)
		return
	}
	if r.Method != "POST" {
		w.WriteHeader(405)
		return
	}
	if r.URL.Path == "/mcp" {
		g.mcp(w, r)
		return
	}
	// Native HTTP/2 preserves client, server and bidirectional streams, trailers
	// and backpressure. No proxy credentials or network loopback are involved.
	if _, ok := g.methods[r.URL.Path]; ok && strings.HasPrefix(r.Header.Get("Content-Type"), "application/grpc") {
		g.rpc.ServeHTTP(w, r)
		return
	}
	method, ok := strings.CutPrefix(r.URL.Path, "/rpc")
	md := g.methods[method]
	if !ok || md == nil {
		w.WriteHeader(404)
		return
	}
	if md.IsStreamingClient() || md.IsStreamingServer() {
		w.WriteHeader(415)
		return
	}
	if typ, _, _ := strings.Cut(r.Header.Get("Content-Type"), ";"); typ != "application/json" {
		w.WriteHeader(415)
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 32<<20))
	if err != nil {
		w.WriteHeader(413)
		return
	}
	g.writeUnary(w, r, method, raw)
}

func (g *gateway) writeUnary(w http.ResponseWriter, r *http.Request, method string, raw []byte) {
	data, err := g.invoke(r, method, raw)
	if err != nil {
		code := status.Code(err)
		httpCode := map[codes.Code]int{codes.InvalidArgument: 400, codes.Unauthenticated: 401, codes.PermissionDenied: 403, codes.NotFound: 404, codes.AlreadyExists: 409, codes.Aborted: 409, codes.FailedPrecondition: 412, codes.ResourceExhausted: 429, codes.Unavailable: 503, codes.DeadlineExceeded: 504, codes.Unimplemented: 501}[code]
		if httpCode == 0 {
			httpCode = 500
		}
		http.Error(w, code.String(), httpCode)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(data)
}

// A unary JSON request is transcoded to one uncompressed gRPC frame. Passing
// it to ServeHTTP runs the original interceptors, including per-method checks.
func (g *gateway) invoke(r *http.Request, method string, raw []byte) ([]byte, error) {
	md := g.methods[method]
	in := dynamicpb.NewMessage(md.Input())
	if protojson.Unmarshal(raw, in) != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid request")
	}
	frame, err := proto.MarshalOptions{}.MarshalAppend(make([]byte, 5), in)
	if err != nil {
		return nil, err
	}
	binary.BigEndian.PutUint32(frame[1:], uint32(len(frame)-5))
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Minute)
	defer cancel()
	req := r.Clone(ctx)
	req.Method = http.MethodPost
	req.URL.RawQuery = ""
	req.Form, req.PostForm = nil, nil
	req.Proto, req.ProtoMajor, req.ProtoMinor = "HTTP/2.0", 2, 0
	req.URL.Path, req.RequestURI = method, method
	req.Body = io.NopCloser(bytes.NewReader(frame))
	req.ContentLength = int64(len(frame))
	req.Header = make(http.Header)
	for name, values := range r.Header {
		key := strings.ToLower(name)
		if key == "authorization" || key == "cookie" || key == "proxy-authorization" || strings.HasPrefix(key, "x-") {
			req.Header[name] = values
		}
	}
	req.Header.Set("Content-Type", "application/grpc")
	reply := &response{header: make(http.Header)}
	g.rpc.ServeHTTP(reply, req)
	code, err := strconv.Atoi(reply.header.Get("Grpc-Status"))
	if err != nil {
		return nil, status.Error(codes.Internal, "invalid RPC status")
	}
	if code != 0 {
		return nil, status.Error(codes.Code(code), "RPC failed")
	}
	b := reply.Bytes()
	if len(b) < 5 || b[0] != 0 || int(binary.BigEndian.Uint32(b[1:])) != len(b)-5 {
		return nil, status.Error(codes.Internal, "invalid RPC response")
	}
	out := dynamicpb.NewMessage(md.Output())
	if err := proto.Unmarshal(b[5:], out); err != nil {
		return nil, err
	}
	return protojson.MarshalOptions{EmitDefaultValues: true}.Marshal(out)
}

type response struct {
	bytes.Buffer
	header http.Header
}

func (r *response) Header() http.Header { return r.header }
func (*response) WriteHeader(int)       {}
func (*response) Flush()                {}
