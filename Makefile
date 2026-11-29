DOCS ?= ../scyther-docs
COVERAGE := coverage.out
COVERPKG = $(shell go list ./... | grep -v -e /internal/testutil -e /test/ | paste -sd, -)

.PHONY: test test-all cover lint run sync-contracts check-contracts

test:
	go test -short -race ./...

test-all:
	go test -race ./...

cover:
	go test -race -coverpkg=$(COVERPKG) -coverprofile=$(COVERAGE) ./...
	@go tool cover -func=$(COVERAGE) | awk '$$3 != "100.0%" { missing = missing "\n  " $$0 } \
		END { if (missing != "") { print "cobertura abaixo de 100%:" missing; exit 1 } print "cobertura: 100%" }'

lint:
	test -z "$$(gofmt -l .)" || (gofmt -l . && exit 1)
	go vet ./...

run:
	docker compose up --build

sync-contracts:
	cp $(DOCS)/docs/contracts/*.json contracts/
	cp $(DOCS)/docs/contracts/examples/*.json contracts/examples/

check-contracts:
	diff -r --exclude=README.md $(DOCS)/docs/contracts contracts
