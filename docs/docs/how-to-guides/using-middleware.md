---
title: Using middleware
sidebar_position: 7
---

This guide is for application developers adding built-in or existing middleware
to an InterBus configuration. If you need to implement a middleware class, see
[Writing middleware](./writing-middleware.md).

## Choose where to register it

| Middleware interface | Registration | When it runs |
| --- | --- | --- |
| `IDispatchMiddleware` | `consumer.UseDispatchMiddleware<T>()` | Incoming dispatch for that consumer, before deserialization |
| `IConsumeMiddleware` | `consumer.UseConsumeMiddleware<T>()` | Around that consumer's handler, after deserialization |
| `IPublishMiddleware` | `bus.UsePublishMiddleware<T>()` or `consumer.UsePublishMiddleware<T>()` | On a typed outgoing message before serialization, for both `PublishAsync` and `SendAsync` |
| `ISendMiddleware` | `bus.UseSendMiddleware<T>()` or `consumer.UseSendMiddleware<T>()` | On a serialized outgoing message before sending it to the transport |

Use the feature's configuration extension when it supplies settings or registers
dependencies. For example, `UsePumpCircuitBreaker` registers and configures
dispatch middleware for one consumer.

```csharp
bus.AddConsumer<OrderPlacedConsumer>(consumer =>
{
    consumer.UsePumpCircuitBreaker(options => options.MinimumThroughput = 10);
});
```

To register an existing middleware class, use the builder method for the
interface it implements. For example, an application with a
`StampTenantHeader` publish middleware can register it in both outgoing contexts.

```csharp
bus.UsePublishMiddleware<StampTenantHeader>();
bus.AddConsumer<OrderPlacedConsumer>(consumer =>
{
    consumer.UsePublishMiddleware<StampTenantHeader>();
});
```

For each outgoing stage, InterBus selects registrations using the current
consume context. A publish or send from `OrderPlacedConsumer`'s typed consume
scope uses that consumer's registrations. A standalone call uses the bus
registrations. The two sets are selected separately, so register middleware in
both places when it should apply in both contexts. Builder methods register
middleware classes as scoped services.

## Registration order

The first middleware registered in a stage is outermost. For registrations `A`
then `B`, the call enters `A`, then `B`, runs the inner step, and returns through
`B` and `A`. InterBus registers dispatch and publish telemetry first in the
applicable pipelines.

Register the pump circuit breaker before dispatch retry or recovery middleware
to sample the disposition after that step finishes. A dispatch breaker also wraps
the typed consume pipeline, including any handler retry configured there. See
[Consumption circuit breaker](../reference/message-pumps.md#consumption-circuit-breaker)
for how the two breaker types interact.
