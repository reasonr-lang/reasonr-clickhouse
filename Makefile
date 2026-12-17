GO ?= go
# The tests run on a live ClickHouse when REASONR_TEST_CLICKHOUSE is set,
# otherwise they are skipped: make ch-up, then
# REASONR_TEST_CLICKHOUSE=localhost:19010,reasonr,reasonr make test
# The server keeps a table's last blocks' deduplication tokens, as the
# store checks when it connects.
CH_SERVER = -- --merge_tree.non_replicated_deduplication_window=10000

.PHONY: all check fmt-check vet lint test test-race ch-up ch-down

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
	docker run -d --name reasonr-ch -e CLICKHOUSE_USER=reasonr -e CLICKHOUSE_PASSWORD=reasonr -p 19010:9000 clickhouse/clickhouse-server:26.11 $(CH_SERVER)

ch-down:
	docker rm -f reasonr-ch
