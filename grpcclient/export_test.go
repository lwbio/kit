package grpcclient

import "google.golang.org/protobuf/proto"

func PrepareRequest(method string, req proto.Message) (proto.Message, string, error) {
	return prepareRequest(method, req, false)
}

var Deliver = delivery{}.Deliver
