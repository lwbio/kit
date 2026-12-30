package workload_test

import (
	"testing"

	"github.com/lwbio/kit/authz"
	pb "github.com/lwbio/kit/internal/testpb"
	"github.com/lwbio/kit/workload"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestRequiresVerifier(t *testing.T) {
	info, ok := authz.LookupLinked(pb.DelegatedService_Refund_FullMethodName)
	if !ok || !info.RequireUser {
		t.Fatal("expected a linked user method")
	}
	c, e := authz.Compile(info.Method.Parent().(protoreflect.ServiceDescriptor))
	if e != nil {
		t.Fatal(e)
	}
	a, e := workload.NewACL([]string{pb.DelegatedService_Refund_FullMethodName}, "1", []byte("allow: {}"))
	if e != nil {
		t.Fatal(e)
	}
	if _, e := workload.NewServer(c, a, new(workload.Workloads), nil); e == nil {
		t.Fatal("missing user verifier")
	}
}
