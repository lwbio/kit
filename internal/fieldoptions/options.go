package fieldoptions

import (
	"slices"

	validate "buf.build/gen/go/bufbuild/protovalidate/protocolbuffers/go/buf/validate"
	api "google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func HasBehavior(f protoreflect.FieldDescriptor, want api.FieldBehavior) bool {
	values, _ := proto.GetExtension(f.Options(), api.E_FieldBehavior).([]api.FieldBehavior)
	return slices.Contains(values, want)
}

func IgnoreAlways(f protoreflect.FieldDescriptor) bool {
	rules, _ := proto.GetExtension(f.Options(), validate.E_Field).(*validate.FieldRules)
	return rules.GetIgnore() == validate.Ignore_IGNORE_ALWAYS
}
