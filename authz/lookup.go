package authz

import (
	"fmt"
	"strings"
	"sync"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

type MethodInfo struct {
	Method      protoreflect.MethodDescriptor
	RequireUser bool
}

var methods sync.Map

// LookupLinked caches only linked methods. Unknown input never grows the cache.
func LookupLinked(method string) (MethodInfo, bool) {
	if cached, ok := methods.Load(method); ok {
		return cached.(MethodInfo), true
	}
	service, name, e := SplitMethod(method)
	if e != nil {
		return MethodInfo{}, false
	}
	desc, err := protoregistry.GlobalFiles.FindDescriptorByName(service.Append(name))
	m, ok := desc.(protoreflect.MethodDescriptor)
	if err != nil || !ok {
		return MethodInfo{}, false
	}
	policy, err := Describe(m)
	if err != nil {
		return MethodInfo{}, false
	}
	info := MethodInfo{Method: m, RequireUser: policy.RequireUser}
	methods.Store(method, info)
	return info, true
}

// SplitMethod validates a full RPC name without requiring a linked descriptor.
func SplitMethod(method string) (protoreflect.FullName, protoreflect.Name, error) {
	service, name, ok := strings.Cut(strings.TrimPrefix(method, "/"), "/")
	if !ok || !strings.HasPrefix(method, "/") || !protoreflect.FullName(service).IsValid() || !protoreflect.Name(name).IsValid() {
		return "", "", fmt.Errorf("authz: invalid method %q", method)
	}
	return protoreflect.FullName(service), protoreflect.Name(name), nil
}
