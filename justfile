set quiet
set shell := ["bash", "-euo", "pipefail", "-c"]

mods := "pkg/protocol server"
CGO := "0" # 1 when SQLCipher

default:
    just --list --unsorted



# ---
# protobuf
# ---
# .proto validation
proto-lint:
    cd pkg/protocol && buf lint

# stubs Protobuf/gRPC -> pkg/protocol/gen
proto: proto-lint
    cd pkg/protocol && buf generate

# check pkg/protocol/gen sync .proto
gen-check:
    tmp="$(mktemp -d)"; \
    trap 'rm -rf "$tmp"' EXIT; \
    (cd pkg/protocol && buf generate -o "$tmp"); \
    if [ -d "$tmp/gen" ]; then diff -ru pkg/protocol/gen "$tmp/gen"; \
    else diff -ru pkg/protocol/gen "$tmp"; fi
# ---



# ---
# sqlc
# ---
# generate sqlite sqlc stubs -> server/internal/adapters/storage/sqlite/sqlcgen
sqlc:
    cd server && sqlc generate

# check sqlcgen sync with sqlc.yaml, migrations & queries
sqlc-check:
    cd server && sqlc diff
# ---



# ---
# quality
# ---
# buf lint & golangci-lint
lint: proto-lint
    for m in {{mods}}; do (cd "$m" && golangci-lint run ./...); done

# auto-fix lint
fix:
    for m in {{mods}}; do (cd "$m" && golangci-lint run --fix ./...); done

# check no milestone labels (m0/M3/milestoneN) in code, queries, tests, or filenames
naming-check:
    roots=(); \
    for d in pkg/protocol server scripts tools; do \
        if [ -d "$d" ]; then roots+=("$d"); fi; \
    done; \
    bad_files=$(find "${roots[@]}" -not -path '*/.gograph/*' -not -path '*/gen/*' -not -path '*/sqlcgen/*' \
        \( -iname '*milestone*' -o -iregex '.*/\([^/]*[_-]\)?m[0-9]+\(\..*\|[_-].*\)?' \) \
        ! -path 'server/internal/adapters/storage/sqlite/migrations/0003_m3_idempotency_and_runs.sql'); \
    if [ -n "$bad_files" ]; then echo "MILESTONE FILENAME VIOLATION:"; echo "$bad_files"; exit 1; fi; \
    bad_hits=$(rg -n --no-ignore \
        -g '*.go' -g '*.sql' -g '*.proto' \
        -g '!pkg/protocol/gen/**' \
        -g '!server/internal/adapters/storage/sqlite/sqlcgen/**' \
        -g '!server/internal/adapters/storage/sqlite/migrations/0003_m3_idempotency_and_runs.sql' \
        -e '(^|[^a-zA-Z0-9])([mM][0-9]+(\.[0-9]+)?|[mM]ilestone([-_ ]?([0-9]+|[Nn]))?)([A-Z_]|[^a-zA-Z0-9]|$)' \
        -e '([a-z][A-Z0-9]*|_)(M[0-9]+|Milestone[-_]?([0-9]+|[Nn]))([A-Z_]|[^a-zA-Z0-9]|$)' \
        -e '(^|[^a-zA-Z0-9])[mM][0-9]+(_|$|[A-Z])' \
        "${roots[@]}" || { rc=$?; [ "$rc" -eq 1 ]; }); \
    filtered=$(printf '%s\n' "$bad_hits" | grep -vE '^server/internal/adapters/storage/sqlite/migrations/runner_test\.go:[0-9]+:.*m3_idempotency_and_runs' || { rc=$?; [ "$rc" -eq 1 ]; }); \
    if [ -n "$filtered" ]; then echo "MILESTONE LABEL VIOLATION:"; echo "$filtered"; exit 1; fi
# ---



# ---
# test
# ---
# fast
check pkg="./..." mod="server":
    cd {{mod}} && go vet {{pkg}} && go test -failfast -timeout=60s {{pkg}}

# a test -race no cache
test-one pattern pkg="./..." mod="server":
    cd {{mod}} && go test -race -count=1 -timeout=60s -v -run '{{pattern}}' {{pkg}}

# tests by changes without commit
test-changed mod="server":
    cd {{mod}} && gograph tests --uncommitted --skip-passed --run

# all tests
test:
    for m in {{mods}}; do (cd "$m" && go test -race -shuffle=on -timeout=60s ./...); done

# all tests no cache + vet
test-verify:
    for m in {{mods}}; do (cd "$m" && CGO_ENABLED=1 go vet ./... && CGO_ENABLED=1 go test -race -shuffle=on -count=1 -timeout=60s ./...); done

# stress concurrency/invariant tests
test-stress pattern n="3" pkg="./..." mod="server":
    cd {{mod}} && CGO_ENABLED=1 go test -race -shuffle=on -count={{n}} -timeout=60s -run '{{pattern}}' {{pkg}}

# invariant tests only
test-inv pkg="./..." mod="server":
    cd {{mod}} && CGO_ENABLED=1 go test -race -shuffle=on -count=1 -timeout=60s -run '^TestInvariant_' {{pkg}}
# ---



# ---
# build
# ---
# dev build
build:
    cd server && CGO_ENABLED={{CGO}} go build -trimpath -o ../bin/archite-server ./cmd/server

# native build check
build-check:
    cd server && CGO_ENABLED=0 go build ./...

# cross build check
build-cross:
    for os in windows darwin; do \
        (cd server && CGO_ENABLED=0 GOOS="$os" go build -o /dev/null ./cmd/server); \
    done

# build release
release:
    cd server && CGO_ENABLED={{CGO}} go build -trimpath -ldflags="-s -w" -o ../bin/archite-server ./cmd/server
# ---



# ---
# audit
# ---
# govulncheck & deadcode
audit:
    for m in {{mods}}; do (cd "$m" && govulncheck ./...); done
    cd server && deadcode ./...

# govulncheck only (no deadcode noise)
audit-vuln:
    for m in {{mods}}; do (cd "$m" && govulncheck ./...); done

# benchmarks
bench pkg="./..." mod="server":
    cd {{mod}} && go test -run=^$ -bench=. -benchmem {{pkg}}
# ---



# ---
# doc
# ---
# gograph
graph mod="server":
    cd {{mod}} && gograph build .

# docs, graph & tgrep
docs:
    for m in {{mods}}; do \
        (cd "$m" && docgen -out docs/generated); \
        (cd "$m" && gograph build . --precise); \
    done
    if command -v tgrep >/dev/null; then tgrep index .; fi

# doc check
docs-check:
    stale=0; \
    for m in {{mods}}; do \
        (cd "$m" && docgen -check -out docs/generated) || { \
            echo "DOCS CHECK FAILED: $m (run: just docs)"; stale=1; \
        }; \
        (cd "$m" && gograph stale >/dev/null) || { \
            rc=$?; \
            if [ "$rc" -eq 2 ]; then \
                echo "STALE GRAPH: $m (run: just docs)"; stale=1; \
            else \
                echo "ERROR: gograph stale failed in $m (exit $rc)"; exit "$rc"; \
            fi; \
        }; \
    done; \
    exit "$stale"

# check withouth gograph
review mod="server":
    cd {{mod}} && gograph review --uncommitted
# ---



# ---
# workspace & gates
# ---
# go.work
sync:
    go work sync

# start dev server
dev-server:
    cd server && go run ./cmd/server

# start an ui
dev-ui app="ui":
    cd {{app}} && wails dev

# clean
clean:
    rm -rf bin/ .tgrep/
    for m in {{mods}}; do rm -rf "$m/.gograph/" "$m/docs/generated/"; done

# ci
verify: gen-check lint test-verify build-check build-cross

# milestone closing gate
gate: verify docs-check sqlc-check naming-check

# fast server gate (vet + race tests + sqlc-check)
gate-fast: sqlc-check
    cd server && CGO_ENABLED=1 go vet ./... && CGO_ENABLED=1 go test -race -shuffle=on -count=1 -timeout=60s ./...

# pre commit
prep: verify docs
# ---
