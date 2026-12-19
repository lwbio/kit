package control

import (
	"context"
	"strings"

	lro "cloud.google.com/go/longrunning/autogen/longrunningpb"
	"github.com/go-kratos/kratos/v3/transport/http"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/emptypb"
)

func operationID(name string) (string, error) {
	id, ok := strings.CutPrefix(name, "operations/")
	if !ok || id == "" || strings.Contains(id, "/") {
		return "", invalid
	}
	return id, nil
}

func (s *Tasks) GetOperation(ctx context.Context, r *lro.GetOperationRequest) (*lro.Operation, error) {
	owner, e := authorize(ctx, s.auth, "/google.longrunning.Operations/GetOperation")
	if e != nil {
		return nil, e
	}
	id, e := operationID(r.Name)
	if e != nil {
		return nil, e
	}
	j, e := s.find(ctx, owner, id)
	if e != nil {
		return nil, e
	}
	op := &lro.Operation{Name: r.Name, Metadata: unpack(j.Progress)}
	switch j.State {
	case succeeded:
		out := unpack(j.Output)
		if out == nil {
			return nil, status.Error(codes.DataLoss, "invalid result")
		}
		op.Done = true
		op.Result = &lro.Operation_Response{Response: out}
	case failed, cancelled:
		code := codes.Internal
		if j.State == cancelled {
			code = codes.Canceled
		} else if j.Failure == "TIMEOUT" {
			code = codes.DeadlineExceeded
		}
		op.Done = true
		op.Result = &lro.Operation_Error{Error: status.New(code, j.State).Proto()}
	}
	return op, nil
}

func (s *Tasks) CancelOperation(ctx context.Context, r *lro.CancelOperationRequest) (*emptypb.Empty, error) {
	owner, e := authorize(ctx, s.auth, "/google.longrunning.Operations/CancelOperation")
	if e != nil {
		return nil, e
	}
	id, e := operationID(r.Name)
	if e != nil {
		return nil, e
	}
	_, e = s.change(ctx, owner, id, "cancel")
	return &emptypb.Empty{}, e
}

func (s *Tasks) registerOperations(h *http.Server) {
	routes := h.Route("/v1")
	routes.GET("/operations/{id}", func(c http.Context) error {
		in := &lro.GetOperationRequest{Name: "operations/" + c.Vars().Get("id")}
		http.SetOperation(c, "/google.longrunning.Operations/GetOperation")
		out, e := c.Middleware(func(ctx context.Context, r any) (any, error) {
			return s.GetOperation(ctx, r.(*lro.GetOperationRequest))
		})(c, in)
		if e != nil {
			return e
		}
		payload, err := protojson.Marshal(out.(*lro.Operation))
		if err != nil {
			return status.Error(codes.Internal, "invalid operation")
		}
		return c.Blob(200, "application/json", payload)
	})
	routes.POST("/operations/{id}:cancel", func(c http.Context) error {
		in := &lro.CancelOperationRequest{Name: "operations/" + c.Vars().Get("id")}
		http.SetOperation(c, "/google.longrunning.Operations/CancelOperation")
		out, e := c.Middleware(func(ctx context.Context, r any) (any, error) {
			return s.CancelOperation(ctx, r.(*lro.CancelOperationRequest))
		})(c, in)
		if e != nil {
			return e
		}
		return c.Result(200, out)
	})
}
