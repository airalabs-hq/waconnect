BINARY := waconnect
PKG := ./cmd/waconnect
LDFLAGS := -s -w

.PHONY: build test clean release-binaries

build:
	CGO_ENABLED=0 go build -trimpath -ldflags="$(LDFLAGS)" -o $(BINARY) $(PKG)

test:
	CGO_ENABLED=0 go test -v ./...

clean:
	rm -rf $(BINARY) dist

release-binaries:
	mkdir -p dist
	GOOS=darwin  GOARCH=arm64 CGO_ENABLED=0 go build -trimpath -ldflags="$(LDFLAGS)" -o dist/$(BINARY) $(PKG) && tar -czf dist/$(BINARY)_darwin_arm64.tar.gz -C dist $(BINARY) && rm dist/$(BINARY)
	GOOS=darwin  GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -ldflags="$(LDFLAGS)" -o dist/$(BINARY) $(PKG) && tar -czf dist/$(BINARY)_darwin_amd64.tar.gz -C dist $(BINARY) && rm dist/$(BINARY)
	GOOS=linux   GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -ldflags="$(LDFLAGS)" -o dist/$(BINARY) $(PKG) && tar -czf dist/$(BINARY)_linux_amd64.tar.gz -C dist $(BINARY) && rm dist/$(BINARY)
	GOOS=linux   GOARCH=arm64 CGO_ENABLED=0 go build -trimpath -ldflags="$(LDFLAGS)" -o dist/$(BINARY) $(PKG) && tar -czf dist/$(BINARY)_linux_arm64.tar.gz -C dist $(BINARY) && rm dist/$(BINARY)
	GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -ldflags="$(LDFLAGS)" -o dist/$(BINARY).exe $(PKG) && zip -jq dist/$(BINARY)_windows_amd64.zip dist/$(BINARY).exe && rm dist/$(BINARY).exe
