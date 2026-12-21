# reasonr-clickhouse

[![CI](https://github.com/reasonr-lang/reasonr-clickhouse/actions/workflows/ci.yml/badge.svg)](https://github.com/reasonr-lang/reasonr-clickhouse/actions/workflows/ci.yml) [![coverage](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Freasonr-lang%2Freasonr-site%2Fstatus%2Freasonr-clickhouse%2Fcoverage.json)](https://reasonr.dev/status/) [![tests](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Freasonr-lang%2Freasonr-site%2Fstatus%2Freasonr-clickhouse%2Ftests.json)](https://reasonr.dev/status/) [![release](https://img.shields.io/github/v/tag/reasonr-lang/reasonr-clickhouse?filter=v*&label=release)](https://github.com/reasonr-lang/reasonr-clickhouse/tags) [![license](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE) [![Go reference](https://pkg.go.dev/badge/github.com/reasonr-lang/reasonr-clickhouse.svg)](https://pkg.go.dev/github.com/reasonr-lang/reasonr-clickhouse)

ReasonR's analytics store on ClickHouse (compiler plan 0047): the rows of every event of every entity and the aggregate searches over them, for large tenants.

- **A database per tenant** (`an_<tenant>`): a tenant's BI user is given its own database and reaches no other tenant's rows.
- **One wide table** (`rows`) of every event of every type, `MergeTree` partitioned by month and ordered by `(type, event, at, position, seq)`; a column per field of each type's events, `<Type>/<field>` with slashes for the dots of the type and of a value's path (`Booking/Ride/price/amount`: a dotted array column would belong to a `Nested` structure), empty for the other events. A model's release adds its new columns (`ADD COLUMN`, no row rewritten).
- **Exactly once without transactions:** a block of a batch carries a deduplication token of its rows' positions, and rows at or below the tenant's applied position are not sent again. The server must keep a table's last blocks' tokens: on one server its `merge_tree` settings give MergeTree tables a deduplication window (the engine's docs, Stores: ClickHouse; reasonr-deploy configures it), and the store checks it when it connects.
- **Exact aggregates** on every store (D5): `uniqExact`, and the quantile as `percentile_disc` over the group's sorted values.

```yaml
stores:
  main:      { type: postgres, dsn: "postgres://app@db/main" }
  analytics: { type: clickhouse, addr: "ch:9000", user: reasonr, password_env: CH_PASSWORD }
analytics: analytics
```

`addr` is the native protocol's addresses (`a:9000,b:9000`); `addr_env` names the variable that holds them instead, `password_env` the password's, as a deployment gives them. The store turns `async_insert` off: a batch is one synchronous block, so its deduplication token holds.

## A cluster

On a cluster of servers that each keep the whole data set, `cluster` names it in the servers' `remote_servers`. A tenant's database is made on every server with the engines of copies the server has — a database engine and its tables' MergeTree engines of one prefix, found in `system.table_engines` and `system.database_engines` (`engine_prefix` sets it) — so its tables' changes go through the database's log and its rows to every server through ClickHouse Keeper.

```yaml
analytics: { type: clickhouse, addr: "ch-0:9000,ch-1:9000,ch-2:9000", user: reasonr, password_env: CH_PASSWORD, cluster: reasonr }
```

The first server that answers takes the queries and the next one when it is lost. A block is written when most servers have it and a read sees every such block, so a tenant's applied position is never behind its rows. A change of a database or a table waits for the servers that answer; a lost server takes it from the log when back. reasonr-deploy makes such a cluster of three servers, Keeper on each.

Tests: `make ch-up`, then `REASONR_TEST_CLICKHOUSE=localhost:19010,reasonr,reasonr make check`, or `REASONR_TEST_CLICKHOUSE=host:9000,user,password go test ./...` runs the engine's analytics conformance suite (`port/porttest.RunAnalytics`); on a cluster, `a:9000|b:9000,user,password,cluster`.
