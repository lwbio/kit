package aip

import (
	"fmt"
	"strings"

	"github.com/lwbio/kit/aip/aippb"
	"github.com/lwbio/kit/internal/fieldoptions"
	api "google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

type fieldsRule struct {
	resource protoreflect.FullName
	target   protoreflect.FieldDescriptor // Only update requests carry the resource.
	fields   []fieldPath
}

type fieldPath struct {
	path       string
	leaf       protoreflect.FieldDescriptor
	outputOnly bool
}

func parseFieldsRule(fd protoreflect.FieldDescriptor, ext protoreflect.ExtensionType) (*fieldsRule, error) {
	opt, _ := proto.GetExtension(fd.Options(), ext).(*aippb.FieldsRule)
	if opt.GetResource() == "" || len(opt.GetFields()) == 0 {
		return nil, fmt.Errorf("%s: resource and fields are required", fd.FullName())
	}
	name := protoreflect.FullName(opt.Resource)
	var resource protoreflect.MessageDescriptor
	rule := &fieldsRule{resource: name, fields: make([]fieldPath, 0, len(opt.Fields))}
	if ext == aippb.E_Fieldmask {
		// Use the actual request descriptor, including for unregistered dynamic schemas.
		target, err := maskTarget(fd, name)
		if err != nil {
			return nil, err
		}
		rule.target, resource = target, target.Message()
	} else {
		desc, err := protoregistry.GlobalFiles.FindDescriptorByName(name)
		if err != nil {
			return nil, fmt.Errorf("%s: unknown resource %q", fd.FullName(), name)
		}
		var ok bool
		resource, ok = desc.(protoreflect.MessageDescriptor)
		if !ok {
			return nil, fmt.Errorf("%s: resource must be a message", fd.FullName())
		}
	}
	seen := make(map[string]bool, len(opt.Fields))
	for _, path := range opt.Fields {
		if seen[path] {
			return nil, fmt.Errorf("%s: duplicate path %q", fd.FullName(), path)
		}
		seen[path] = true
		field, err := resolveFieldPath(resource, path)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", fd.FullName(), err)
		}
		rule.fields = append(rule.fields, field)
	}
	return rule, nil
}

// Only singular messages can be traversed. The caller decides which leaf types are allowed.
func resolveFieldPath(md protoreflect.MessageDescriptor, path string) (fieldPath, error) {
	result := fieldPath{path: path}
	for rest := path; ; {
		name, tail, more := strings.Cut(rest, ".")
		fd := md.Fields().ByName(protoreflect.Name(name))
		if fd == nil {
			return fieldPath{}, fmt.Errorf("unknown path %q", path)
		}
		result.outputOnly = result.outputOnly || fieldoptions.HasBehavior(fd, api.FieldBehavior_OUTPUT_ONLY)
		if !more {
			result.leaf = fd
			return result, nil
		}
		if fd.Message() == nil || fd.IsList() || fd.IsMap() {
			return fieldPath{}, fmt.Errorf("invalid path %q", path)
		}
		md, rest = fd.Message(), tail
	}
}
