// Package workload checks authenticated service callers against local method policies.
package workload

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"regexp"
	"sync/atomic"

	"go.yaml.in/yaml/v3"
)

var serviceID = regexp.MustCompile(`^[a-z][a-z0-9_-]*$`)
var fullMethod = regexp.MustCompile(`^/[A-Za-z_]\w*(\.[A-Za-z_]\w*)*/[A-Za-z_]\w*$`)

type snapshot struct {
	version string
	rules   map[[2]string]bool
}

// ACL is bound to one receiver's registered RPCs. Reload publishes complete snapshots.
type ACL struct {
	methods map[string]bool
	current atomic.Pointer[snapshot]
}

func NewACL(methods []string, version string, data []byte) (*ACL, error) {
	if len(methods) == 0 {
		return nil, errors.New("no receiver methods")
	}
	a := &ACL{methods: make(map[string]bool, len(methods))}
	for _, m := range methods {
		if !fullMethod.MatchString(m) || a.methods[m] {
			return nil, fmt.Errorf("invalid receiver method %q", m)
		}
		a.methods[m] = true
	}
	if err := a.Reload(version, data); err != nil {
		return nil, err
	}
	return a, nil
}

// The deployment controller serializes updates and supplies a unique version.
func (a *ACL) Reload(version string, data []byte) error {
	if version == "" {
		return errors.New("missing ACL version")
	}
	var file struct {
		Allow map[string][]string `yaml:"allow"`
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&file); err != nil {
		return fmt.Errorf("decode ACL: %w", err)
	}
	if file.Allow == nil || dec.Decode(new(any)) != io.EOF {
		return errors.New("expected one allow mapping")
	}
	rules := map[[2]string]bool{}
	for caller, methods := range file.Allow {
		if !serviceID.MatchString(caller) || len(methods) == 0 {
			return fmt.Errorf("invalid ACL caller or empty rule %q", caller)
		}
		for _, method := range methods {
			if !a.methods[method] {
				return fmt.Errorf("unregistered method %q", method)
			}
			key := [2]string{caller, method}
			if rules[key] {
				return fmt.Errorf("duplicate rule %s %s", caller, method)
			}
			rules[key] = true
		}
	}
	a.current.Store(&snapshot{version, rules})
	return nil
}

// Check returns the version that made the decision, including for denials.
func (a *ACL) Check(caller, method string) (allowed bool, version string, err error) {
	current := a.current.Load()
	if current == nil {
		return false, "", errors.New("missing ACL")
	}
	if !a.methods[method] || !serviceID.MatchString(caller) {
		return false, current.version, nil
	}
	return current.rules[[2]string{caller, method}], current.version, nil
}
