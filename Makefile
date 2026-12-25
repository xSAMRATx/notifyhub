.PHONY: run test vet build docker

run:
	go run ./cmd/notifyhub

test:
	go test ./...

vet:
	go vet ./...

build:
	go build -o notifyhub ./cmd/notifyhub

docker:
	docker build -t notifyhub .
