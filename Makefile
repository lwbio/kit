.PHONY: generate test install-grpc-outbox

generate:
	buf generate
	buf generate --path internal/testpb/fixture.proto --template buf.gen.resource.yaml

install-grpc-outbox:
	go install ./grpcclient/cmd/protoc-gen-go-grpc-outbox

test:
	go test ./...
