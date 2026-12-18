package aip

import (
	"fmt"
	"slices"
	"strings"

	"github.com/lwbio/kit/aip/aippb"
	"github.com/lwbio/kit/internal/fieldoptions"
	api "google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type maskRule struct {
	mask, object protoreflect.FieldDescriptor
	paths        []string
}

func compileMask(d protoreflect.MessageDescriptor) (*maskRule, error) {
	f := activeField(d, "update_mask")
	if f == nil || f.Message() == nil || f.Message().FullName() != "google.protobuf.FieldMask" {
		return nil, nil
	}
	if f.IsList() {
		return nil, fmt.Errorf("%s: update_mask must be singular", d.FullName())
	}
	parsed, err := parseFieldsRule(f, aippb.E_Fieldmask)
	if err != nil {
		return nil, err
	}
	rule := &maskRule{mask: f, object: parsed.target, paths: make([]string, 0, len(parsed.fields))}
	for _, field := range parsed.fields {
		if field.outputOnly || fieldoptions.HasBehavior(field.leaf, api.FieldBehavior_IDENTIFIER) || fieldoptions.HasBehavior(field.leaf, api.FieldBehavior_IMMUTABLE) {
			return nil, fmt.Errorf("%s: invalid mutable path %q", d.FullName(), field.path)
		}
		rule.paths = append(rule.paths, field.path)
	}
	return rule, nil
}

func maskTarget(f protoreflect.FieldDescriptor, resource protoreflect.FullName) (protoreflect.FieldDescriptor, error) {
	d := f.ContainingMessage()
	var target protoreflect.FieldDescriptor
	for i := 0; i < d.Fields().Len(); i++ {
		field := d.Fields().Get(i)
		if field == f || field.IsList() || field.IsMap() || field.Message() == nil || field.Message().FullName() != resource || fieldoptions.IgnoreAlways(field) {
			continue
		}
		if target != nil {
			return nil, fmt.Errorf("%s: ambiguous fieldmask resource %q", d.FullName(), resource)
		}
		target = field
	}
	if target == nil {
		return nil, fmt.Errorf("%s: no matching fieldmask resource %q", d.FullName(), resource)
	}
	return target, nil
}

// UpdatePaths resolves the effective mutable paths without changing the request.
// A non-nil empty result is an explicit no-op, distinct from a full domain update.
func UpdatePaths(req proto.Message) ([]string, error) {
	target, paths, err := ResolveUpdateMask(req)
	if err == nil && target == nil {
		return nil, fmt.Errorf("request has no update mask policy")
	}
	return paths, err
}

// ResolveUpdateMask returns the target resource and effective paths for validation.
// Requests without a local mask policy return a nil target and no error.
func ResolveUpdateMask(req proto.Message) (protoreflect.Message, []string, error) {
	if req == nil {
		return nil, nil, fmt.Errorf("missing update request")
	}
	ref := req.ProtoReflect()
	rules, err := rulesFor(ref.Descriptor())
	if err != nil || rules.mask == nil {
		return nil, nil, err
	}
	rule := rules.mask
	if !ref.Has(rule.object) {
		return nil, nil, fmt.Errorf("%s: target object is required", rule.object.Name())
	}
	object := ref.Get(rule.object).Message()
	paths, err := rule.resolve(ref, object)
	return object, paths, err
}

func (r *maskRule) resolve(ref, object protoreflect.Message) ([]string, error) {
	paths := make([]string, 0)
	if !ref.Has(r.mask) {
		for _, path := range r.paths {
			if populated(object, path) {
				paths = append(paths, path)
			}
		}
		return paths, nil
	}
	mask := ref.Get(r.mask).Message()
	values := mask.Get(mask.Descriptor().Fields().ByName("paths")).List()
	if values.Len() == 1 && values.Get(0).String() == "*" {
		return slices.Clone(r.paths), nil
	}
	for i := 0; i < values.Len(); i++ {
		path := values.Get(i).String()
		field, err := resolveFieldPath(object.Descriptor(), path)
		if err != nil {
			return nil, fmt.Errorf("update_mask.paths: %w", err)
		}
		if field.outputOnly {
			continue
		}
		if !slices.Contains(r.paths, path) {
			return nil, fmt.Errorf("update_mask.paths: path %q is not mutable", path)
		}
		paths = append(paths, path)
	}
	slices.Sort(paths)
	return slices.Compact(paths), nil
}

func populated(ref protoreflect.Message, path string) bool {
	parts := strings.SplitN(path, ".", 2)
	f := ref.Descriptor().Fields().ByName(protoreflect.Name(parts[0]))
	if !ref.Has(f) {
		return false
	}
	if len(parts) == 1 {
		return true
	}
	return populated(ref.Get(f).Message(), parts[1])
}
