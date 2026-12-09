# filharmony-wdpost: the Window PoSt daemon.

.PHONY: all test clean

all:
	@mkdir -p bin
	go build -o bin/filharmony-wdpost ./cmd/filharmony-wdpost

test:
	go vet ./...
	go test -race -timeout 30m ./...

clean:
	rm -rf bin
