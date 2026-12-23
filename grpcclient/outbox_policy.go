package grpcclient

import "errors"

// OutboxPolicy checks the current RPC contract on both enqueue and delivery.
// Each endpoint must supply the policy matching its linked descriptors.
type OutboxPolicy interface {
	ValidateMethod(method string) error
}

func WithOutboxPolicy(p OutboxPolicy) Option {
	return func(c *config) error {
		if p == nil || c.policy != nil {
			return errors.New("grpcclient: expected one outbox policy")
		}
		c.policy = p
		return nil
	}
}

var errMissingPolicy = errors.New("grpcclient: WithOutbox requires WithOutboxPolicy")

func (c *Client) validateOutbox(method string) error {
	if c == nil || c.cfg.policy == nil {
		return errMissingPolicy
	}
	return c.cfg.policy.ValidateMethod(method)
}
