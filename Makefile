.PHONY: all build build-bench bench test clean run build-all build-windows build-linux build-darwin

BINARY_NAME=gosql
BENCH_BINARY=gosql-bench
BUILD_DIR=bin

all: test build

build:
	@go build -ldflags="-s -w" -o $(BINARY_NAME).exe ./cmd/gosql

build-bench:
	@go build -ldflags="-s -w" -o $(BENCH_BINARY).exe ./cmd/bench

bench: build-bench
	./$(BENCH_BINARY).exe -rows 25000 -concurrency 4

test:
	@go test -v ./...

build-windows:
	@set CGO_ENABLED=0&& set GOOS=windows&& set GOARCH=amd64&& go build -ldflags="-s -w" -o $(BUILD_DIR)/gosql-windows-amd64.exe ./cmd/gosql

build-linux:
	@set CGO_ENABLED=0&& set GOOS=linux&& set GOARCH=amd64&& go build -ldflags="-s -w" -o $(BUILD_DIR)/gosql-linux-amd64 ./cmd/gosql

build-darwin:
	@set CGO_ENABLED=0&& set GOOS=darwin&& set GOARCH=arm64&& go build -ldflags="-s -w" -o $(BUILD_DIR)/gosql-darwin-arm64 ./cmd/gosql

build-all: build-windows build-linux build-darwin

clean:
	@if exist $(BINARY_NAME).exe del $(BINARY_NAME).exe
	@if exist $(BENCH_BINARY).exe del $(BENCH_BINARY).exe
	@if exist $(BUILD_DIR) rmdir /s /q $(BUILD_DIR)
