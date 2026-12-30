package workload

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"go.yaml.in/yaml/v3"
)

var ErrInvalid = errors.New("invalid workload identity")

type Service struct{ ID string }

type WorkloadPolicy struct {
	Expires  time.Time         `yaml:"expires"`
	Services map[string]string `yaml:"services"`
	Revoked  []string          `yaml:"revoked"`
}
type Workloads struct {
	mu     sync.RWMutex
	policy WorkloadPolicy
}

func LoadWorkloads(path string) (*Workloads, error) {
	w := new(Workloads)
	return w, w.Reload(path)
}

func (w *Workloads) Reload(path string) error {
	raw, e := os.ReadFile(path)
	if e != nil {
		return e
	}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	var p WorkloadPolicy
	if dec.Decode(&p) != nil || dec.Decode(new(any)) != io.EOF || !time.Now().Before(p.Expires) || p.Services == nil {
		return ErrInvalid
	}
	// A serial revocation applies across all trusted issuers. Reject malformed
	// entries instead of silently loading an ineffective revocation list.
	for i, v := range p.Revoked {
		v = strings.ToLower(v)
		if v == "" || strings.Trim(v, "0123456789abcdef") != "" {
			return ErrInvalid
		}
		v = strings.TrimLeft(v, "0")
		if v == "" {
			return ErrInvalid
		}
		p.Revoked[i] = v
	}
	for uri, id := range p.Services {
		u, e := url.Parse(uri)
		if e != nil || u.Scheme == "" || u.Host == "" || u.String() != uri || !serviceID.MatchString(id) {
			return ErrInvalid
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.policy = p
	return nil
}

// Verify reads the live binding on every call, including each stream message.
func (w *Workloads) Verify(state tls.ConnectionState) (Service, time.Time, error) {
	if !state.HandshakeComplete {
		return Service{}, time.Time{}, ErrInvalid
	}
	return w.verifyChain(state)
}

// VerifyConnection runs after certificate validation and before the TLS
// handshake finishes. RPC credentials additionally require HandshakeComplete.
func (w *Workloads) verifyChain(state tls.ConnectionState) (Service, time.Time, error) {
	if len(state.VerifiedChains) == 0 || len(state.VerifiedChains[0]) == 0 || len(state.PeerCertificates) == 0 {
		return Service{}, time.Time{}, ErrInvalid
	}
	leaf := state.PeerCertificates[0]
	w.mu.RLock()
	defer w.mu.RUnlock()
	if leaf == nil || leaf != state.VerifiedChains[0][0] || len(leaf.URIs) != 1 || leaf.URIs[0] == nil || leaf.SerialNumber == nil {
		return Service{}, time.Time{}, ErrInvalid
	}
	p := w.policy
	id := p.Services[leaf.URIs[0].String()]
	end := p.Expires
	for _, cert := range state.VerifiedChains[0] {
		if cert.NotAfter.Before(end) {
			end = cert.NotAfter
		}
	}
	for _, serial := range p.Revoked {
		if serial == leaf.SerialNumber.Text(16) {
			return Service{}, time.Time{}, ErrInvalid
		}
	}
	if id == "" || !time.Now().Before(end) {
		return Service{}, time.Time{}, ErrInvalid
	}
	return Service{ID: id}, end, nil
}

func MutualTLS(ca, cert, key string) (*tls.Config, error) {
	pem, e := os.ReadFile(ca)
	roots := x509.NewCertPool()
	if e != nil || !roots.AppendCertsFromPEM(pem) {
		return nil, errors.New("invalid trust roots")
	}
	pair, e := tls.LoadX509KeyPair(cert, key)
	if e != nil {
		return nil, errors.New("invalid workload certificate")
	}
	return &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert, Certificates: []tls.Certificate{pair}}, nil
}
