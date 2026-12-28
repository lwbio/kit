package casdoor

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"regexp"
	"strings"

	"github.com/lwbio/kit/authz"
)

// ServicePolicyConfig identifies the receiver and the dedicated three-column
// enforcer. PolicyURL is its HTTPS get-policies endpoint, without parameters.
type ServicePolicyConfig struct {
	Target, PolicyURL, EnforcerID, ClientID, ClientSecret string
}

var applicationID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,99}$`)

type policyRow struct{ Ptype, V0, V1, V2, V3, V4, V5 string }

func ServicePolicies(cfg ServicePolicyConfig) (authz.PolicySource, error) {
	u, err := url.Parse(cfg.PolicyURL)
	org, name, ok := strings.Cut(cfg.EnforcerID, "/")
	const path = "/api/get-policies"
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.RawQuery != "" || u.ForceQuery || !strings.HasSuffix(cfg.PolicyURL, path) ||
		!ok || !applicationID.MatchString(org) || !applicationID.MatchString(name) || !applicationID.MatchString(cfg.Target) ||
		strings.TrimSpace(cfg.ClientID) == "" || strings.TrimSpace(cfg.ClientSecret) == "" {
		return nil, errors.New("casdoor: invalid service policy configuration")
	}
	a := api{strings.TrimSuffix(cfg.PolicyURL, path), cfg.ClientID, cfg.ClientSecret}
	query := url.Values{"id": {cfg.EnforcerID}}
	return func(ctx context.Context) (authz.PolicySnapshot, error) {
		var rows []policyRow
		if err := a.call(ctx, http.MethodGet, path, query, nil, &rows); err != nil {
			return authz.PolicySnapshot{}, err
		}
		// Only a real empty array is an authoritative revoke-all. Reject null,
		// unknown policy types and malformed rows even when for another receiver.
		if rows == nil {
			return authz.PolicySnapshot{}, errors.New("casdoor: missing service policies")
		}
		var result authz.PolicySnapshot
		for _, row := range rows {
			if row.Ptype != "p" || !applicationID.MatchString(row.V0) || !applicationID.MatchString(row.V1) || row.V2 != "invoke" || row.V3 != "" || row.V4 != "" || row.V5 != "" {
				return authz.PolicySnapshot{}, errors.New("casdoor: invalid service policy row")
			}
			if row.V1 == cfg.Target {
				result.Rules = append(result.Rules, authz.Rule{Subject: "service:" + row.V0, Object: cfg.Target, Action: "invoke"})
			}
		}
		return result, nil
	}, nil
}
