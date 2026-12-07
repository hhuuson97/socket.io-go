all: test

test:
	go test -tags sio_deadlock -count 1 -buildmode=default -race -cover -covermode=atomic ./...

# Interoperability tests against the official JavaScript client (needs Node.js >= 18.15).
# Uses an in-process miniredis unless REDIS_ADDR is set.
test-interop:
	cd interop/js && npm ci
	go test -tags interop -count 1 -v ./interop/

build-examples:
	cd examples && go build ./...
	cd engine.io/examples && go build ./...

.PHONY: test test-interop build-examples
