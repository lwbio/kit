.PHONY: generate proto-deps test install-grpc-outbox

generate: proto-deps
	buf generate
	buf generate --path internal/testpb/fixture.proto --template buf.gen.resource.yaml

proto-deps:
	mkdir -p .proto-deps/errors
	cp -f "$$(go list -f '{{.Module.Dir}}' github.com/go-kratos/kratos/v3/errors)/third_party/errors/errors.proto" .proto-deps/errors/

install-grpc-outbox:
	go install ./grpcclient/cmd/protoc-gen-go-grpc-outbox

test:
	go test ./...

.PHONY: examples examples-local examples-up examples-down

examples-local:
	@set -e; for example in aip/example \
		grpcclient/examples/storage project/examples/identity resourcename/examples/items stream/examples/chunks worker/examples/basic worker/examples/kratos; do \
		echo "== $$example"; go run ./$$example; \
	done

examples-up:
	docker compose -f compose.examples.yaml up -d --wait --wait-timeout 180

examples-down:
	docker compose -f compose.examples.yaml down --volumes

examples: examples-local examples-up
	go run ./aip/example -mysql
	@set -e; for example in idem/examples/replay idem/examples/transaction pubsub/examples/delivery \
		outbox/examples/kratosoutbox worker/examples/replicas transaction/examples/stock; do \
		echo "== $$example"; go run ./$$example; \
	done
