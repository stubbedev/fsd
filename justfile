# List all recipes with their descriptions.
default:
    @just --list

# Run every release gate in order: vet, lint, test, build.
check: vet lint test build

# Static analysis of every package with go vet.
vet:
    go vet ./...

# Lint every package; settings live in .golangci.yml.
lint:
    golangci-lint run

# Run the test suite against the native backend and the polling backend.
test:
    go test ./...
    go test -tags fsd_poll ./...

# Compile-check every package; the output is discarded.
build:
    go build -o /dev/null ./...

# Recompute vendorHash in nix/package.nix after a change to go.mod or go.sum.
vendor-hash:
    nix run github:stubbedev/dependabot-fixes/6c16bdc2e23b3b52f076d188d6acb206888cb4f9#vendor-hash -- nix/package.nix .#default.goModules

# Format every Go source in place with gofmt.
fmt:
    gofmt -w .
