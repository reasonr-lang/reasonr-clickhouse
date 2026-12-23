GO ?= go
# The tests run on a live ClickHouse when REASONR_TEST_CLICKHOUSE is set,
# otherwise they are skipped: make ch-up, then
# REASONR_TEST_CLICKHOUSE=localhost:19010,reasonr,reasonr make test
# The server keeps a table's last blocks' deduplication tokens, as the
# store checks when it connects: testdata/dedup.xml in its config.d.
CH_SERVER = -v $(CURDIR)/testdata/dedup.xml:/etc/clickhouse-server/config.d/dedup.xml:ro

.PHONY: all check fmt-check vet lint test test-race ch-up ch-down api-diff

all: check

check: fmt-check vet lint test

fmt-check:
	@out=$$(gofmt -l .); if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi

vet:
	$(GO) vet ./...

lint:
	staticcheck ./...

test:
	$(GO) test ./...

test-race:
	$(GO) test -race ./...

ch-up:
	docker run -d --name reasonr-ch -e CLICKHOUSE_USER=reasonr -e CLICKHOUSE_PASSWORD=reasonr -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 -p 19010:9000 $(CH_SERVER) clickhouse/clickhouse-server:26.11

ch-down:
	docker rm -f reasonr-ch

# The Go API changes since the last release (compiler plan 0056, F3): an
# incompatible one fails unless a commit says why (Breaks-API: <why>).
api-diff:
	ci/api-diff.sh .

# The stages of continuous delivery (reasonr-release): commit — the fast
# checks, no service, run before every commit by .githooks/pre-commit
# (git config core.hooksPath .githooks) and first in a release, every
# repository at once; acceptance — the slower checks, against the
# services (REASONR_TEST_*), after it.
.PHONY: commit acceptance
commit: fmt-check vet lint test
# The tests on the live service (skipped in commit, without its address).
acceptance:
	$(GO) test -count=1 ./...
