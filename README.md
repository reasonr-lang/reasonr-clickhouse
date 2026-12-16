# reasonr-clickhouse

ReasonR's analytics store on ClickHouse (compiler plan 0047): the rows of every event of every entity and the aggregate searches over them, for large tenants.

- **A database per tenant** (`an_<tenant>`): a tenant's BI user is given its own database and reaches no other tenant's rows.
- **One wide table** (`rows`) of every event of every type, `MergeTree` partitioned by month and ordered by `(type, event, at, position, seq)`; a column per field of each type's events, `<Type>/<field>` with slashes for the dots of the type and of a value's path (`Booking/Ride/price/amount`: a dotted array column would belong to a `Nested` structure), empty for the other events. A model's release adds its new columns (`ADD COLUMN`, no row rewritten).
- **Exactly once without transactions:** a block of a batch carries a deduplication token of its rows' positions, and rows at or below the tenant's applied position are not sent again.
- **Exact aggregates** on every store (D5): `uniqExact`, and the quantile as `percentile_disc` over the group's sorted values.

```yaml
stores:
  main:      { type: postgres, dsn: "postgres://app@db/main" }
  analytics: { type: clickhouse, addr: "ch:9000", user: reasonr, password_env: CH_PASSWORD }
analytics: analytics
```

`addr` is the native protocol's addresses (`a:9000,b:9000`); `addr_env` names the variable that holds them instead, `password_env` the password's, as a deployment gives them. The store turns `async_insert` off: a batch is one synchronous block, so its deduplication token holds.

Tests: `REASONR_TEST_CLICKHOUSE=host:9000,user,password go test ./...` runs the engine's analytics conformance suite (`port/porttest.RunAnalytics`).
