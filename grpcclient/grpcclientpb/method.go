package grpcclientpb

import (
	"fmt"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// OutboxMethod validates the contract during both code generation and append.
// An unannotated method returns a nil field and no error.
func OutboxMethod(m protoreflect.MethodDescriptor) (protoreflect.FieldDescriptor, error) {
	if !proto.GetExtension(m.Options(), E_Outbox).(bool) {
		return nil, nil
	}
	if m.IsStreamingClient() || m.IsStreamingServer() {
		return nil, fmt.Errorf("%s: outbox requires a unary RPC", m.FullName())
	}
	f := m.Input().Fields().ByName("request_id")
	if f == nil || f.Kind() != protoreflect.StringKind || f.IsList() || f.IsMap() || (f.ContainingOneof() != nil && !f.ContainingOneof().IsSynthetic()) {
		return nil, fmt.Errorf("%s: outbox requires a singular string request_id outside a oneof", m.FullName())
	}
	return f, nil
}
