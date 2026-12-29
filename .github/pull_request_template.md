## Summary

<!-- Describe what this PR changes and why. -->

## Verification

- [ ] `make test` (`CGO_ENABLED=0 go vet ./...` and `go test -count=1 ./...`) passes
- [ ] `make test-race` passes
- [ ] Cross-platform `CGO_ENABLED=0` build preserved (no CGO-only dependencies)
- [ ] No private data (tokens, phone numbers, chat logs) included in tests or fixtures
