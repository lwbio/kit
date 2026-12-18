package aip

import (
	"fmt"
	"sync"

	"github.com/lwbio/kit/aip/aippb"
	"github.com/lwbio/kit/internal/fieldoptions"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type compiledRules struct {
	filter *filterRule
	order  *orderRule
	page   *pageRule
	mask   *maskRule
	// Unannotated messages may have unrelated fields named filter or page_size.
	// Only report their list configuration errors on an explicit list call.
	listErr error
}

// CheckRules precompiles AIP annotations for a request and its reachable messages.
func CheckRules(md protoreflect.MessageDescriptor) error {
	return checkRules(md, make(map[protoreflect.MessageDescriptor]bool))
}

func checkRules(md protoreflect.MessageDescriptor, seen map[protoreflect.MessageDescriptor]bool) error {
	if seen[md] {
		return nil
	}
	seen[md] = true
	if _, err := rulesFor(md); err != nil {
		return err
	}
	for i := 0; i < md.Fields().Len(); i++ {
		fd := md.Fields().Get(i)
		if child := fd.Message(); child != nil && !fieldoptions.IgnoreAlways(fd) {
			if err := checkRules(child, seen); err != nil {
				return err
			}
		}
	}
	return nil
}

// Key by descriptor identity because dynamic schemas may reuse a full name.
// Recursion stays outside OnceValues so a self-reference never waits on itself.
var ruleCache sync.Map

func rulesFor(md protoreflect.MessageDescriptor) (*compiledRules, error) {
	cached, ok := ruleCache.Load(md)
	if !ok {
		cached, _ = ruleCache.LoadOrStore(md, sync.OnceValues(func() (*compiledRules, error) {
			return compileRules(md)
		}))
	}
	return cached.(func() (*compiledRules, error))()
}

func compileRules(md protoreflect.MessageDescriptor) (*compiledRules, error) {
	annotatedList := false
	for i := 0; i < md.Fields().Len(); i++ {
		fd := md.Fields().Get(i)
		if fieldoptions.IgnoreAlways(fd) {
			continue
		}
		for _, binding := range []struct {
			ext  protoreflect.ExtensionType
			name protoreflect.Name
		}{{aippb.E_Filtering, "filter"}, {aippb.E_Ordering, "order_by"}, {aippb.E_Fieldmask, "update_mask"}} {
			if !proto.HasExtension(fd.Options(), binding.ext) {
				continue
			}
			if fd.Name() != binding.name {
				return nil, fmt.Errorf("%s: %s must annotate %s", fd.FullName(), binding.ext.TypeDescriptor().FullName(), binding.name)
			}
			if binding.ext == aippb.E_Fieldmask {
				if fd.Message() == nil || fd.Message().FullName() != "google.protobuf.FieldMask" {
					return nil, fmt.Errorf("%s: expected google.protobuf.FieldMask", fd.FullName())
				}
			} else {
				annotatedList = true
			}
		}
	}
	mask, err := compileMask(md)
	if err != nil {
		return nil, err
	}
	rules := &compiledRules{mask: mask}
	rules.listErr = rules.compileList(md)
	if annotatedList && rules.listErr != nil {
		return nil, rules.listErr
	}
	return rules, nil
}

func activeField(md protoreflect.MessageDescriptor, name protoreflect.Name) protoreflect.FieldDescriptor {
	fd := md.Fields().ByName(name)
	if fd == nil || fieldoptions.IgnoreAlways(fd) {
		return nil
	}
	return fd
}
