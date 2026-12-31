---
title: TickerQ scheduling
---

Use one TickerQ adapter per application. Both support scheduled publish, scheduled queue send, and cancellation through InterBus.

| InterBus package | TickerQ version | Target framework | Microsoft.Extensions |
| --- | --- | --- | --- |
| `InterBus.TickerQ.OpenSource` | `TickerQ` and `TickerQ.Utilities` pinned to 10.4.0 | .NET 10 and .NET 11 | Core references 10.0.16 for dependency injection, hosting, logging, and options abstractions |
| `InterBus.TickerQ` | 10.6.1 | .NET 10 and .NET 11 | Core references the same 10.0.16 abstractions. TickerQ 10.6.1 declares 10.0.0 minimums for its Microsoft.Extensions dependencies |

When installing a TickerQ storage provider, use the same full TickerQ version as the adapter's tested line. The open-source adapter's package bounds keep its scheduler and utility assemblies on 10.4.0.

The commercial adapter currently uses TickerQ 10.6.1 on both .NET targets. Upstream ships the same commercial release as 11.6.1 for .NET 11. The adapter's integration tests cover 10.6.1 as listed above. [TickerQ release history](https://tickerq.net/docs/changelog)

## Open-source host

Install `InterBus.TickerQ.OpenSource` and import `InterBus.TickerQ.OpenSource.Extensions`. Register TickerQ in the application with `services.AddTickerQ(...)`, add the InterBus scheduler provider, and call `UseTickerQ()` on the built host. TickerQ 10.4.0 can run without a license certificate or application namespace.

## Commercial host

Install `InterBus.TickerQ` and import `InterBus.TickerQ.Extensions`. The following ASP.NET Core example adds the scheduler to the host’s InterBus registration.

```csharp
using InterBus.Extensions;
using InterBus.TickerQ.Extensions;
using TickerQ.DependencyInjection;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddInterBus(bus =>
{
    // Keep your transport and consumer registrations here.
    bus.AddScheduling(scheduler => scheduler.Directly().AddTickerQScheduler());
});

var certificatePath = builder.Configuration["TickerQ:LicensePath"]
    ?? throw new InvalidOperationException("Configure TickerQ:LicensePath.");
var applicationNamespace = builder.Configuration["TickerQ:ApplicationNamespace"]
    ?? throw new InvalidOperationException("Configure TickerQ:ApplicationNamespace.");

builder.Services.AddTickerQ(options =>
{
    options.UseLicense(certificatePath);
    options.UseApplicationNamespace(applicationNamespace);
});

var app = builder.Build();
app.UseTickerQ();
app.Run();
```

Mount the authorized `.tqlicense` file outside source control and grant the host identity read access. Set `TickerQ__LicensePath` and `TickerQ__ApplicationNamespace` when using environment-based configuration. Use one stable namespace for every replica of the same application. Give other applications sharing the store their own namespaces.

TickerQ 10.6.1 manages reconciliation epochs automatically by default. Use `UseReconciliationEpoch(...)` only for manual epoch control as described in the upstream rollout guide. When managing epochs manually, configure matching replicas with the same positive deployment epoch and advance it according to TickerQ's activation rules. [TickerQ licensing](https://tickerq.net/docs/getting-started/licensing) · [TickerQ changelog](https://tickerq.net/docs/changelog)

### Schedule in the business transaction

In the commercial host example, use `AddTransactionalTickerQScheduler()` to opt in to staging both scheduled publishes and queue sends. The extension registers direct scheduling. Configure your application's scoped relational EF Core context in TickerQ and apply the migrations for the combined business and TickerQ model before starting the host. For SQLite, add `TickerQ.EntityFrameworkCore` 10.6.1 and `Microsoft.EntityFrameworkCore.Sqlite`.

```csharp
using Microsoft.EntityFrameworkCore;
using TickerQ.EntityFrameworkCore.Customizer;
using TickerQ.EntityFrameworkCore.DependencyInjection;

// In the AddInterBus callback
bus.AddScheduling(scheduler => scheduler.AddTransactionalTickerQScheduler());

// In application service registration
builder.Services.AddDbContext<OrdersDbContext>(db => db.UseSqlite(connectionString));

// In the existing AddTickerQ callback, alongside the license and namespace
options.AddOperationalStore(store =>
    store.UseApplicationDbContext<OrdersDbContext>(ConfigurationType.UseModelCustomizer));
```

Inject `IScheduler` and `OrdersDbContext` into the same scoped service, or resolve both from the same explicit DI scope. Await operations on that context sequentially.

```csharp
await using var transaction = await db.Database.BeginTransactionAsync(cancellationToken);
db.Orders.Add(order);
var scheduleId = await scheduler.SchedulePublishAsync(
    new OrderCreated(order.Id), dueAt, cancellationToken);
await db.SaveChangesAsync(cancellationToken);
await transaction.CommitAsync(cancellationToken);
```

Staging returns a schedule ID before any writes. The ID becomes durable after commit, or after a successful `SaveChangesAsync` when EF owns the transaction. Rolling back discards the business change and the scheduled delivery. Cancel committed deliveries through `CancelAsync`, which runs independently of the business transaction.

Transactional scheduling requires `UseApplicationDbContext` and a DI-scoped application context. TickerQ reports unsupported setups such as a dedicated TickerQ context, in-memory storage, or a manager resolved from the root provider. With `AddTickerQScheduler()`, scheduling uses independent persistence and continues to support other TickerQ stores. [TickerQ transactional scheduling](https://tickerq.net/docs/entity-framework/transactional-scheduling)

### Schedule through a command consumer

`ViaPublish()` and `ViaRequest()` send a scheduling command to a separate consumer scope, even when the caller and consumer run in the same host. The consumer cannot join the caller's EF transaction. Register `AddTickerQScheduler()` alongside `AddSchedulingConsumer()` so the receiver persists the job before publishing `ScheduleCreatedEvent` or sending the request reply.

The built-in scheduling consumer publishes the event and sends any reply as soon as the provider returns. It never saves or commits the application context itself. If it receives a transactional provider, the returned ID identifies a job staged in the receiver's context. Without a save and commit in that scope, the job is discarded when the scope ends. Any receiver-side transaction applies only to work inside that scope, and creation events and replies need to be deferred until that transaction commits.

With `ViaPublish()` and an EF Core outbox on the caller, the business changes and the scheduling command can commit together. The receiving consumer creates the TickerQ job later, in a separate persistence operation.

## Move persisted schedules from 10.4.0

Rehearse the [TickerQ upgrade procedure](https://tickerq.net/docs/getting-started/migration) and [provider-specific storage upgrade](https://tickerq.net/docs/guides/storage-upgrade) against a copy of your store. Back up the store and any persistent Data Protection key ring, verify the rollback procedure, then drain legacy writers before adopting the first runtime partition. Identify the application that owns each legacy job. For EF Core, generate and apply an application-owned migration against the target TickerQ model before starting upgraded scheduler nodes.

For stores with a supported adoption path, follow the provider's legacy adoption procedure using the intended application namespace and its rollout settings. TickerQ owns schema updates and partition adoption. The InterBus adapter continues to use the same delivery function name, request fields, and GUID schedule IDs. After adoption, verify that a previously pending job delivers and that another pending job can be cancelled using its original schedule ID. Follow the storage provider's rollback limits before restarting legacy writers.

### Redis drain and cutover

TickerQ 10.6.1's Redis adoption scans a partitioned key prefix and leaves 10.4.0's unpartitioned job keys in the old store. Existing Redis schedules and their IDs stay with 10.4.0. [TickerQ 10.6.1 Redis adoption source](https://github.com/Arcenox-co/TickerQ/blob/487d1c5e02acc7ab5e068908b988b720644460d4/src/TickerQ.Caching.StackExchangeRedis/Infrastructure/BaseRedisPersistenceProvider.cs#L371)

1. Back up the legacy Redis store. Pause all producers and any recurring schedules that would create more work in it. Keep the 10.4.0 workers running so they can finish jobs already in the store.
2. Check that the legacy store has no pending, queued, or executing jobs before stopping the legacy hosts. Leave any future-dated jobs that must retain their IDs on 10.4.0 until they run or are cancelled.
3. Start 10.6.1 with its certificate and stable application namespace against a fresh Redis store. Verify scheduled delivery and cancellation there, then resume producers and enable recurring schedules there as needed. Retain the old store for history and rollback planning.

If a 10.4.0 worker reports a deserialization error for `TimeTickerEntity.Children`, check for the upstream Redis bug that represents an empty collection as `{}`. The cutover test uses `LegacyRedisJsonContext` through the Redis provider's `JsonSerializerContext` option to read that shape on the legacy host. Rehearse this configuration against a copy of the store if the issue affects your backlog. [TickerQ issue #856](https://github.com/Arcenox-co/TickerQ/issues/856)

## Integration tests

Run the OpenSource suite without a license certificate.

```bash
dotnet test --project tests/InterBus.TickerQ.OpenSource.Tests/InterBus.TickerQ.OpenSource.Tests.csproj
```

To run the commercial suite, set `INTERBUS_TICKERQ_LICENSE_PATH` to an absolute path to an authorized certificate outside source control before running the tests.

```bash
dotnet test --project tests/InterBus.TickerQ.Tests/InterBus.TickerQ.Tests.csproj
```

The commercial suite verifies EF Core commit and rollback with SQLite. The licensed run also verifies delivery after commit and includes the commercial in-memory scheduling test. On pushes to `main`, GitHub Actions decodes the `INTERBUS_TICKERQ_LICENSE_BASE64` secret into a private temporary file and removes it after the tests.

### Redis cutover test

Start two empty, disposable standalone Redis instances, for example on local ports 16379 and 16380. Set `INTERBUS_TICKERQ_LICENSE_PATH` as above and run one target framework per cutover. The first test persists and finishes the legacy backlog, stops the host, and writes a completion marker. The second requires that marker and an empty Redis database before it starts 10.6.1 and checks delivery and cancellation.

```bash
state_dir=$(mktemp -d)
export INTERBUS_TICKERQ_CUTOVER_STATE="$state_dir/drained"

INTERBUS_TICKERQ_CUTOVER_REDIS=127.0.0.1:16379 \
  dotnet test --project tests/InterBus.TickerQ.OpenSource.Tests/InterBus.TickerQ.OpenSource.Tests.csproj --framework net10.0 &&
INTERBUS_TICKERQ_CUTOVER_REDIS=127.0.0.1:16380 \
  dotnet test --project tests/InterBus.TickerQ.Tests/InterBus.TickerQ.Tests.csproj --framework net10.0
```
