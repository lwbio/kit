package idem

import (
	"encoding/json"
	"reflect"

	"google.golang.org/protobuf/proto"
)

// The envelope also distinguishes a committed empty result from a SQL reservation.
type envelope struct {
	Version int    `json:"version"`
	Codec   string `json:"codec"`
	Type    string `json:"type"`
	Data    []byte `json:"data"`
}

func format[T any]() envelope {
	t := reflect.TypeFor[T]()
	e := envelope{Version: 2, Codec: "json", Type: t.String()}
	if t == reflect.TypeFor[struct{}]() {
		e.Codec = "empty"
	}
	if t.Kind() == reflect.Pointer && t.Implements(reflect.TypeFor[proto.Message]()) {
		e.Codec = "proto"
		e.Type = string(reflect.New(t.Elem()).Interface().(proto.Message).ProtoReflect().Descriptor().FullName())
	}
	return e
}

func encode[T any](value T) ([]byte, error) {
	e := format[T]()
	var err error
	switch e.Codec {
	case "proto":
		msg := any(value).(proto.Message)
		if !msg.ProtoReflect().IsValid() {
			return nil, ErrUnavailable
		}
		e.Data, err = proto.Marshal(msg)
		if e.Data == nil {
			e.Data = []byte{}
		}
	case "json":
		e.Data, err = json.Marshal(value)
	}
	if err != nil {
		return nil, ErrUnavailable
	}
	return json.Marshal(e)
}

func decode[T any](data []byte) (T, error) {
	var zero, value T
	var e envelope
	want := format[T]()
	if json.Unmarshal(data, &e) != nil || e.Version != want.Version || e.Codec != want.Codec || e.Type != want.Type {
		return zero, ErrUnavailable
	}
	switch e.Codec {
	case "proto":
		if e.Data == nil {
			return zero, ErrUnavailable
		}
		value = reflect.New(reflect.TypeFor[T]().Elem()).Interface().(T)
		if proto.Unmarshal(e.Data, any(value).(proto.Message)) != nil {
			return zero, ErrUnavailable
		}
	case "json":
		if json.Unmarshal(e.Data, &value) != nil {
			return zero, ErrUnavailable
		}
	}
	return value, nil
}
