package declaration

import (
	"fmt"
	"github.com/lwbio/kit/authz/declaration"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

type OperationPolicy = declaration.Method

func Compile(files *protoregistry.Files, services ...string) (map[string]OperationPolicy, error) {
	scope := map[protoreflect.FullName]bool{}
	for _, name := range services {
		full := protoreflect.FullName(name)
		d, err := files.FindDescriptorByName(full)
		if _, ok := d.(protoreflect.ServiceDescriptor); err != nil || !ok {
			return nil, fmt.Errorf("authz: unknown service %q", name)
		}
		scope[full] = true
	}
	policies := make(map[string]OperationPolicy)

	var failure error
	files.RangeFiles(func(f protoreflect.FileDescriptor) bool {
		for i := 0; i < f.Services().Len(); i++ {
			svc := f.Services().Get(i)
			if len(scope) > 0 && !scope[svc.FullName()] {
				continue
			}
			for j := 0; j < svc.Methods().Len(); j++ {
				m, err := declaration.Describe(svc.Methods().Get(j))
				if err != nil {
					failure = fmt.Errorf("%s: %w", m.FullName, err)
					return false
				}
				policies[m.FullName] = m
			}
		}
		return true
	})
	return policies, failure
}
func Valid(code string) bool { return declaration.Valid(code) }
