# Stage 13 capacity and soak harness

This harness is deliberately separate from application code. It seeds only a deterministic high-ID
namespace in an already-created, isolated schema, drives binary Protobuf WebSockets, and leaves the
schema in place for inspection. It never creates or drops a database.

## Preconditions

- The selected schema is not `slg`, `slg_dev`, or `slg_test`, and has exact migrations `1..28`.
- The candidate Compose project is running and its Gateway is reachable from the load-generator host.
- Node.js 22 or newer is installed; the client reuses `tools/web-test-client`'s `protobufjs` dependency.
- `SLG_JWT_SECRET` exactly matches the candidate stack. The secret is used locally to sign one access
  token per seeded account and is never written to the JSON report.

The default fixture contains 1,000 accounts/players/cities/buildings, four resource rows per player,
100,000 future pending tasks, and 16 real `city.building.complete.v1` tasks. After bulk seeding,
`activate-due.sql` schedules those tasks 10 minutes into the formal run and creates 16 targeted
deliveries, so both task latency and delivery ACK are measured rather than completed before load.
Re-running the seed resets only this namespace to the declared starting state.

## Formal 30-minute run

From the server repository root:

```powershell
$env:SLG_JWT_SECRET = '<same secret as the isolated candidate stack>'
pwsh ops/stage13/run-soak.ps1 `
  -ComposeProject slg-stage13-candidate `
  -Schema slg_stage13_candidate
```

Defaults are 1,000 distinct authenticated WebSockets, 200
`player.snapshot.request.v1` requests per second, and 1,800 seconds. The client records successful
response latency p50/p95/p99, error rate and categories, connection/reconnection counts, generation
shortfall, and durable-delivery ACK activity in JSON. A separate JSON line reports due-task p50/p95/p99.

The command exits non-zero when any Stage 13 threshold fails: request p95/p99, task p95/p99 inside the
load window, server error rate, 99% achieved send rate, continuously established connections, protocol
decode, targeted-delivery count, or confirmed ACK count. Reports retain the raw counters and percentile
samples for candidate-ledger evidence.

## Explicit short smoke

A duration below 1,800 seconds is rejected unless both the wrapper switch and the client environment
explicitly allow it:

```powershell
$env:SLG_JWT_SECRET = '<candidate secret>'
pwsh ops/stage13/run-soak.ps1 `
  -ComposeProject slg-stage13-candidate `
  -Schema slg_stage13_candidate `
  -Players 10 -RequestsPerSecond 5 -BacklogTasks 1000 -DueTasks 4 `
  -DueDelaySeconds 10 -DurationSeconds 30 -AllowShort
```

`-AllowShort` also explicitly permits a fixture below 100,000 backlog tasks. Such a run verifies tool
wiring only and is never capacity or candidate-release evidence.

Validate configuration without a network connection:

```powershell
Set-Location tools/web-test-client
$env:SLG_SOAK_DRY_RUN = 'true'
$env:SLG_SOAK_DURATION_SECONDS = '30'
$env:SLG_SOAK_ALLOW_SHORT = 'true'
npm run soak
Remove-Item Env:SLG_SOAK_DRY_RUN, Env:SLG_SOAK_DURATION_SECONDS, Env:SLG_SOAK_ALLOW_SHORT
```

## Cleanup

Cleanup is intentionally opt-in. Stop clients and application writers first, then either pass
`-CleanupAfter` to the wrapper or run `cleanup.sql` through the same isolated MySQL container. The SQL
deletes only the fixed Stage 13 namespace and refuses default schema names; it does not drop the schema,
database, volume, or Compose project.

Reports default to `_build/stage13-soak/`, which is already build output rather than source input.
