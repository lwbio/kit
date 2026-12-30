package workload

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"sync"
	"time"

	"go.yaml.in/yaml/v3"
	"google.golang.org/grpc/credentials"

	"github.com/lwbio/kit/authz"
	"github.com/lwbio/kit/internal/rpcmeta"
	"google.golang.org/grpc/metadata"
)

type Destination struct{ Address, ServerName string }
type Config struct {
	CA, Certificate, Key, ACL, Workloads string
	Targets                              map[string]Destination
}
type Runtime struct {
	Server Server
	TLS    *tls.Config

	workloads *Workloads
	bindings  string
	aclPath   string
	watching  bool
	refreshMu sync.Mutex
	refreshed time.Time
	targets   map[string]Destination
	client    *tls.Config
}

func Outbound(id, path string) (*Runtime, error) {
	raw, e := os.ReadFile(path)
	if e != nil {
		return nil, e
	}
	var c Config
	d := yaml.NewDecoder(bytes.NewReader(raw))
	d.KnownFields(true)
	if d.Decode(&c) != nil || d.Decode(new(any)) != io.EOF || !serviceID.MatchString(id) {
		return nil, errors.New("invalid service configuration")
	}
	tc, e := MutualTLS(c.CA, c.Certificate, c.Key)
	if e != nil {
		return nil, e
	}
	w, e := LoadWorkloads(c.Workloads)
	if e != nil {
		return nil, e
	}
	for name, target := range c.Targets {
		if host, _, err := net.SplitHostPort(target.Address); err != nil || host == "" || target.ServerName == "" || !serviceID.MatchString(name) || name == id {
			return nil, errors.New("invalid destination")
		}
	}
	return &Runtime{TLS: tc, client: tc.Clone(), aclPath: c.ACL, targets: c.Targets, workloads: w, bindings: c.Workloads, refreshed: time.Now()}, nil
}

// ClientPolicy supplies the transport and per-call policy for one fixed destination.
func (r *Runtime) ClientPolicy(target string, contract *authz.Contract, users UserCredentials) (string, *tls.Config, credentials.PerRPCCredentials, error) {
	if r == nil || r.client == nil || contract == nil {
		return "", nil, nil, ErrInvalid
	}
	d, ok := r.targets[target]
	if !ok {
		return "", nil, nil, ErrInvalid
	}
	tc := r.client.Clone()
	tc.ServerName = d.ServerName
	tc.VerifyConnection = func(cs tls.ConnectionState) error {
		r.refreshBindings()
		peer, _, e := r.workloads.verifyChain(cs)
		if e != nil || peer.ID != target {
			return ErrInvalid
		}
		return nil
	}
	return d.Address, tc, targetCredentials{workloads: r.workloads, target: target, contract: contract, users: users, refresh: r.refreshBindings}, nil
}

func LoadACL(contract *authz.Contract, path string) (*ACL, string, error) {
	var methods []string
	for _, method := range contract.Methods() {
		methods = append(methods, method.FullName)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, "", err
	}
	version := fmt.Sprintf("%x", sha256.Sum256(data))
	acl, err := NewACL(methods, version, data)
	return acl, version, err
}

func WatchACL(ctx context.Context, path string, acl *ACL, current string, w *Workloads, bindings string) {
	slog.Info("ACL active", "version", current)
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			if err := w.Reload(bindings); err != nil {
				slog.Error("workload policy rejected")
			}
			data, err := os.ReadFile(path)
			if err != nil {
				slog.Error("ACL unreadable", "active", current)
				continue
			}
			version := fmt.Sprintf("%x", sha256.Sum256(data))
			if version == current {
				continue
			}
			if err = acl.Reload(version, data); err != nil {
				slog.Error("ACL rejected", "candidate", version, "active", current)
				continue
			}
			current = version
			slog.Info("ACL applied", "version", current)
		}
	}
}

// Check every call on pooled connections before any sensitive per-RPC metadata is issued.
type targetCredentials struct {
	refresh   func()
	workloads *Workloads
	target    string
	contract  *authz.Contract
	users     UserCredentials
}

func (targetCredentials) RequireTransportSecurity() bool { return true }
func (c targetCredentials) GetRequestMetadata(ctx context.Context, _ ...string) (map[string]string, error) {
	if c.workloads == nil || c.target == "" || c.contract == nil {
		return nil, ErrInvalid
	}
	info, ok := credentials.RequestInfoFromContext(ctx)
	if !ok {
		return nil, ErrInvalid
	}
	tlsInfo, ok := info.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return nil, ErrInvalid
	}
	if c.refresh != nil {
		c.refresh()
	}
	peer, _, err := c.workloads.Verify(tlsInfo.State)
	if err != nil || peer.ID != c.target {
		return nil, ErrInvalid
	}
	m, err := c.contract.Lookup(info.Method)
	if err != nil {
		return nil, ErrInvalid
	}
	md, _ := metadata.FromOutgoingContext(ctx)
	if _, err = readCredential(md, false); err != nil {
		return nil, err
	}
	var cred Credential
	if c.users != nil {
		cred, err = c.users.Credentials(ctx, peer.ID, m)
		if err != nil {
			return nil, err
		}
	}
	if err = cred.validate(m.RequireUser); err != nil {
		return nil, err
	}
	if !m.RequireUser {
		return nil, nil
	}
	headers := map[string]string{rpcmeta.User: "Bearer " + cred.Token}
	if cred.Binding != nil {
		headers[rpcmeta.Binding] = string(cred.Binding)
	}
	return headers, nil
}

func (r *Runtime) refreshBindings() {
	r.refreshMu.Lock()
	defer r.refreshMu.Unlock()
	if r.watching || time.Since(r.refreshed) < 5*time.Second {
		return
	}
	r.refreshed = time.Now()
	if err := r.workloads.Reload(r.bindings); err != nil {
		slog.Error("workload policy rejected")
	}
}

// TargetCredentials protects externally constructed TLS connections as well.
// It verifies the current peer before requesting any user evidence.
func TargetCredentials(w *Workloads, target string, c *authz.Contract, users UserCredentials) credentials.PerRPCCredentials {
	return targetCredentials{workloads: w, target: target, contract: c, users: users}
}
