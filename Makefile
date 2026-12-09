BINARY := waconnect
PKG := ./cmd/waconnect
LDFLAGS := -s -w

.PHONY: build test test-race bench clean release-binaries

build:
	CGO_ENABLED=0 go build -trimpath -ldflags="$(LDFLAGS)" -o $(BINARY) $(PKG)

test:
	CGO_ENABLED=0 go vet ./...
	CGO_ENABLED=0 go test -count=1 ./...

test-race:
	go test -race -count=1 ./...

bench:
	CGO_ENABLED=0 go test -run='^$$' -bench=. -benchmem ./internal/mcp ./internal/db

clean:
	rm -rf $(BINARY) dist

release-binaries:
	mkdir -p dist
	GOOS=darwin  GOARCH=arm64 CGO_ENABLED=0 go build -trimpath -ldflags="$(LDFLAGS)" -o dist/$(BINARY) $(PKG) && tar -czf dist/$(BINARY)_darwin_arm64.tar.gz -C dist $(BINARY) && rm dist/$(BINARY)
	GOOS=darwin  GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -ldflags="$(LDFLAGS)" -o dist/$(BINARY) $(PKG) && tar -czf dist/$(BINARY)_darwin_amd64.tar.gz -C dist $(BINARY) && rm dist/$(BINARY)
	GOOS=linux   GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -ldflags="$(LDFLAGS)" -o dist/$(BINARY) $(PKG) && tar -czf dist/$(BINARY)_linux_amd64.tar.gz -C dist $(BINARY) && rm dist/$(BINARY)
	GOOS=linux   GOARCH=arm64 CGO_ENABLED=0 go build -trimpath -ldflags="$(LDFLAGS)" -o dist/$(BINARY) $(PKG) && tar -czf dist/$(BINARY)_linux_arm64.tar.gz -C dist $(BINARY) && rm dist/$(BINARY)
	GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -ldflags="$(LDFLAGS)" -o dist/$(BINARY).exe $(PKG) && zip -jq dist/$(BINARY)_windows_amd64.zip dist/$(BINARY).exe && rm dist/$(BINARY).exe
	GOOS=windows GOARCH=arm64 CGO_ENABLED=0 go build -trimpath -ldflags="$(LDFLAGS)" -o dist/$(BINARY).exe $(PKG) && zip -jq dist/$(BINARY)_windows_arm64.zip dist/$(BINARY).exe && rm dist/$(BINARY).exe
	(cd dist && (command -v sha256sum >/dev/null 2>&1 && sha256sum waconnect_* || shasum -a 256 waconnect_*) > checksums.txt)
