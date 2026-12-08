.PHONY: generate test

generate:
	buf generate
	buf generate --path internal/testpb/fixture.proto --template buf.gen.resource.yaml

test:
	go test ./...
