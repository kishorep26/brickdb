GO        ?= go
BIN       := bin/brickdb
FUZZTIME  ?= 30s
BENCHTIME ?= 1s

.PHONY: all build test race fuzz bench lint vuln check wasm serve repl cluster-demo docker clean

all: check build

build:
	$(GO) build -o $(BIN) ./cmd/brickdb

test:
	$(GO) test -count=1 ./...

race:
	$(GO) test -race -count=1 ./...

fuzz:
	$(GO) test -run '^$$' -fuzz FuzzBTree -fuzztime $(FUZZTIME) ./btree
	$(GO) test -run '^$$' -fuzz FuzzParser -fuzztime $(FUZZTIME) ./sql
	$(GO) test -run '^$$' -fuzz FuzzDecodeMessage -fuzztime $(FUZZTIME) ./cluster
	$(GO) test -run '^$$' -fuzz FuzzDecodeTxn -fuzztime $(FUZZTIME) ./cluster

bench:
	$(GO) test -run '^$$' -bench . -benchmem -benchtime $(BENCHTIME) ./btree ./engine ./cluster

lint:
	golangci-lint run ./...
	GOOS=js GOARCH=wasm golangci-lint run ./...

vuln:
	govulncheck ./...

check:
	$(GO) vet ./...
	GOOS=js GOARCH=wasm $(GO) vet ./...
	$(MAKE) lint race vuln

wasm:
	GOOS=js GOARCH=wasm $(GO) build -o web/brickdb.wasm ./cmd/brickdb-wasm
	cp "$$($(GO) env GOROOT)/lib/wasm/wasm_exec.js" web/

repl: build
	./$(BIN)

serve: build
	./$(BIN) serve -addr 127.0.0.1:5433 brickdb.db

# Three processes on this machine; kills the leader mid-workload and checks
# that nothing acknowledged was lost. Needs psql.
cluster-demo:
	GO=$(GO) scripts/cluster_demo.sh

docker:
	docker build -t brickdb .

clean:
	$(GO) clean -testcache
	rm -f $(BIN) web/brickdb.wasm web/wasm_exec.js
