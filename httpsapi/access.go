package httpsapi

import (
	"errors"
	"net/http"
	"time"

	"github.com/lwbio/kit/workload"
)

// MachineAccess is only a discovery filter. Invocation enters the full
// RPC interceptor chain with the original machine and delegation headers.
func MachineAccess(s *workload.Server) Access {
	if s == nil || s.Workloads == nil || s.ACL == nil || s.Contract == nil {
		return nil
	}
	return func(r *http.Request) (func(string) bool, error) {
		if r.TLS == nil || len(r.Header.Values("Authorization")) != 0 {
			return nil, errors.New("verified workload required")
		}
		caller, expires, err := s.Workloads.Verify(*r.TLS)
		if err != nil || caller.ID == "" || !time.Now().Before(expires) {
			return nil, errors.New("invalid machine")
		}
		return func(method string) bool {
			if _, err := s.Contract.Lookup(method); err != nil {
				return false
			}
			allowed, _, err := s.ACL.Check(caller.ID, method)
			return allowed && err == nil
		}, nil
	}
}
