package httpsapi

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/grpc"
)

func TestDenyIncompleteGateway(t *testing.T) {
	access := func(*http.Request) (func(string) bool, error) { return nil, errors.New("denied") }
	srv := grpc.NewServer()
	defer srv.Stop()
	policy := Tool{Name: "read", Method: "/unknown/Read", Fields: []string{"state"}}
	if _, err := New(":8443", nil, srv, access, policy); err == nil {
		t.Fatal("missing TLS accepted")
	}
	tc := &tls.Config{Certificates: []tls.Certificate{{}}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: x509.NewCertPool()}
	if _, err := New(":8443", tc, srv, nil, policy); err == nil {
		t.Fatal("missing access policy accepted")
	}
	if _, err := New(":8443", tc, srv, access, policy); err == nil {
		t.Fatal("unknown RPC accepted")
	}
	g := gateway{authorize: access}
	req := httptest.NewRequest("POST", "https://localhost/mcp", nil)
	w := httptest.NewRecorder()
	g.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous discovery: %d", w.Code)
	}
}
func TestProjectionExcludesFutureFields(t *testing.T) {
	tool := Tool{List: "items", Fields: []string{"state", "summary.count"}}
	got, err := tool.project([]byte(`{"items":[{"state":"ok","futureSecret":"private","summary":{"count":0,"body":"private"}}],"link":"private"}`))
	data, _ := json.Marshal(got)
	if err != nil || string(data) != `{"items":[{"state":"ok","summary.count":0}]}` {
		t.Fatalf("projection %s (%v)", data, err)
	}
}
