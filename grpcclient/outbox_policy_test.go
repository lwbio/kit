package grpcclient

import (
	"errors"
	"testing"

	"github.com/lwbio/kit/outbox"
)

type denyPolicy struct{ calls int }

var errPolicy = errors.New("denied by method policy")

func (p *denyPolicy) ValidateMethod(method string) error {
	p.calls++
	return errPolicy
}

func TestOutboxPolicyEnforcedAtBothBoundaries(t *testing.T) {
	c := &Client{box: new(outbox.Outbox)}
	if err := c.validateOutbox("unknown"); !errors.Is(err, errMissingPolicy) {
		t.Fatal(err)
	}
	p := new(denyPolicy)
	if err := WithOutboxPolicy(p)(&c.cfg); err != nil {
		t.Fatal(err)
	}
	if err := WithOutboxPolicy(p)(&c.cfg); err == nil {
		t.Fatal("accepted duplicate policy")
	}
	const name = "/kit.testing.v1.InventoryService/ReserveStock"
	if _, err := c.Append(t.Context(), name, nil); !errors.Is(err, errPolicy) {
		t.Fatal(err)
	}
	err := (delivery{c}).Deliver(t.Context(), outbox.Message{Topic: name})
	var denied *outbox.DeliveryError
	if !errors.As(err, &denied) || denied.Kind != outbox.DeliveryErrorPermanent || denied.Code != "OUTBOX_POLICY_DENIED" || p.calls != 2 {
		t.Fatal(err, p.calls)
	}
}

// TestTaskCannotBecomeMachineCall 确保旧任务在 RPC 移除用户要求后停止投递。
func TestTaskCannotBecomeMachineCall(t *testing.T) {
	err := (delivery{}).Deliver(t.Context(), outbox.Message{
		Topic:   "/kit.testing.v1.InventoryService/ReserveStock",
		Headers: map[string]string{"grpc-task": "user"},
	})
	var denied *outbox.DeliveryError
	if !errors.As(err, &denied) || denied.Kind != outbox.DeliveryErrorPermanent || denied.Code != "TASK_POLICY_CHANGED" {
		t.Fatal(err)
	}
}
