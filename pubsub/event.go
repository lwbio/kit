package pubsub

import (
	"fmt"
	"reflect"
	"regexp"
	"strings"

	annotation "github.com/lwbio/kit/pubsub/pubsubpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// PbEvent is implemented by generated protobuf enum values, such as pb.Event.
// The event_message annotation supplies the default identity (the message's
// protobuf full name). Unannotated values use the enum full name plus value name.
type PbEvent = protoreflect.Enum

const protobufContentType = "application/proto"

// eventBinding is resolved once per publish or registration.
type eventBinding struct {
	operation   string
	messageName protoreflect.FullName
}

// EventDefinition shares an event identity override between publishers and subscribers.
// Construct it once with DefineEvent and reuse it on both sides.
type EventDefinition struct {
	PbEvent
	identity   string
	overridden bool
}

type EventOption func(*EventDefinition)

func WithEventID(id string) EventOption {
	return func(e *EventDefinition) { e.identity = id; e.overridden = true }
}

func DefineEvent(event PbEvent, opts ...EventOption) (EventDefinition, error) {
	e := EventDefinition{PbEvent: event}
	for _, opt := range opts {
		if opt == nil {
			return e, fmt.Errorf("pubsub: nil event option")
		}
		opt(&e)
	}
	if _, err := resolveEvent(e); err != nil {
		return e, err
	}
	return e, nil
}

func resolveEvent(event PbEvent) (eventBinding, error) {
	var binding eventBinding
	override := ""
	if e, ok := event.(*EventDefinition); ok {
		if e == nil {
			return binding, fmt.Errorf("nil event definition")
		}
		event = *e
	}
	if e, ok := event.(EventDefinition); ok {
		if e.overridden && e.identity == "" {
			return binding, fmt.Errorf("empty event identity")
		}
		override, event = e.identity, e.PbEvent
	}
	if override != "" && (strings.ContainsAny(override, "*#") || len(override) > 180) {
		return binding, fmt.Errorf("invalid event identity %q", override)
	}
	if event == nil {
		return binding, fmt.Errorf("protobuf event is required")
	}
	v := reflect.ValueOf(event)
	if v.Kind() == reflect.Pointer && v.IsNil() {
		return binding, fmt.Errorf("protobuf event is nil")
	}
	d := event.Descriptor()
	if d == nil || !d.FullName().IsValid() {
		return binding, fmt.Errorf("protobuf event descriptor is invalid")
	}
	values := d.Values()
	for i := 0; i < values.Len(); i++ {
		value := values.Get(i)
		if value.Number() != event.Number() {
			continue
		}
		name := protoreflect.FullName(proto.GetExtension(value.Options(), annotation.E_EventMessage).(string))
		if name != "" && !name.IsValid() {
			return binding, fmt.Errorf("invalid event message name %q", name)
		}
		if binding.operation != "" {
			if binding.messageName != name {
				return binding, fmt.Errorf("conflicting event message bindings for %s(%d)", d.FullName(), event.Number())
			}
			continue
		}
		binding = eventBinding{operation: string(d.FullName()) + "." + string(value.Name()), messageName: name}
	}
	if binding.operation == "" {
		return binding, fmt.Errorf("undefined protobuf event %s(%d)", d.FullName(), event.Number())
	}
	if binding.messageName != "" {
		binding.operation = string(binding.messageName)
	}
	if override != "" {
		binding.operation = override
	}
	return binding, nil
}

func (b eventBinding) validateMessage(message proto.Message) error {
	if message == nil || !message.ProtoReflect().IsValid() {
		return fmt.Errorf("pubsub: nil protobuf message")
	}
	actual := message.ProtoReflect().Descriptor().FullName()
	if b.messageName != "" && b.messageName != actual {
		return fmt.Errorf("event %s expects %s, got %s", b.operation, b.messageName, actual)
	}
	return nil
}

// topologyConfig is a shared naming convention, never connection configuration.
type topologyConfig struct{ Namespace string }

func (c topologyConfig) validate() error {
	if !regexp.MustCompile(`^[a-zA-Z0-9_-]{0,64}$`).MatchString(c.Namespace) {
		return fmt.Errorf("namespace must contain 0-64 letters, digits, underscores or hyphens")
	}
	return nil
}

type namespaceOption string

// WithNamespace configures the same immutable topology convention on Publisher
// and Subscriber. Reuse this option on both; Runtime has no topology settings.
func WithNamespace(namespace string) namespaceOption { return namespaceOption(namespace) }
func (o namespaceOption) applyPublisher(c *publisherConfig) error {
	c.Namespace = string(o)
	return nil
}
func (o namespaceOption) applySubscriber(c *subscriberConfig) error {
	c.Namespace = string(o)
	return nil
}
