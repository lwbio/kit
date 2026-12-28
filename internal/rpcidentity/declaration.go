// Package rpcidentity shares the delegated-user declaration across RPC adapters.
package rpcidentity

import (
	"github.com/lwbio/kit/authz/declaration"
	"strings"
	"sync"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

const Header = "x-user-authorization"

type MethodInfo struct {
	Method      protoreflect.MethodDescriptor
	RequireUser bool
}

var methods sync.Map

// Lookup caches only linked methods. Unknown input never grows the cache.
func Lookup(method string) (MethodInfo, bool) {
	if cached, ok := methods.Load(method); ok {
		return cached.(MethodInfo), true
	}
	service, name, ok := strings.Cut(strings.TrimPrefix(method, "/"), "/")
	if !ok || !strings.HasPrefix(method, "/") || !protoreflect.FullName(service).IsValid() || !protoreflect.Name(name).IsValid() {
		return MethodInfo{}, false
	}
	desc, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(service + "." + name))
	m, ok := desc.(protoreflect.MethodDescriptor)
	if err != nil || !ok {
		return MethodInfo{}, false
	}
	policy, err := declaration.Describe(m)
	if err != nil {
		return MethodInfo{}, false
	}
	info := MethodInfo{Method: m, RequireUser: policy.RequireUser}
	methods.Store(method, info)
	return info, true
}
