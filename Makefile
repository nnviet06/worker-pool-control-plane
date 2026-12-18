.PHONY: vet test proto kind-up kind-down

vet:
	go vet ./...

test:
	go test -race ./...

proto:
	protoc --go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		api/proto/worker.proto

KIND_CLUSTER ?= wpcp

# kind-up creates the cluster, loads the images of the Compose Dockerfile and applies deploy/k8s.
kind-up:
	kind create cluster --name $(KIND_CLUSTER) --config deploy/k8s/kind.yaml
	docker build -f deploy/compose/Dockerfile --target wpcp -t wpcp:kind .
	docker build -f deploy/compose/Dockerfile --target fakeworker -t wpcp-fakeworker:kind .
	kind load docker-image --name $(KIND_CLUSTER) wpcp:kind wpcp-fakeworker:kind
	kubectl --context kind-$(KIND_CLUSTER) apply -f deploy/k8s/wpcp.yaml

kind-down:
	kind delete cluster --name $(KIND_CLUSTER)
