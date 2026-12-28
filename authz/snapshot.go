package authz

import (
	"context"
)

// PolicySource returns a complete snapshot. Return an error on partial reads.
type PolicySource func(context.Context) (PolicySnapshot, error)
type PolicySnapshot struct {
	Rules []Rule
	// Group pairs are [member, role]. Only user RBAC permits grouping.
	Groups [][2]string
	// ExactMethods require a method grant even when the service is allowed.
	ExactMethods []string
}

type Rule struct {
	Subject, Object, Action string
	Deny                    bool
}
