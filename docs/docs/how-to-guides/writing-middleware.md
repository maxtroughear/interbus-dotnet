---
title: Writing middleware
sidebar_position: 8
---

This guide is for developers implementing custom middleware. Choose the stage
that exposes the data and outcome your code needs. If you already have middleware
to add to an application, see [Using middleware](./using-middleware.md).

## Choose a middleware type

| Interface | Runs around | Use it for |
| --- | --- | --- |
| `IDispatchMiddleware` | An incoming delivery's dispatch, including deserialization, consume middleware, and the handler | Decompressing the raw payload, measuring dispatch outcomes, or pausing intake based on those outcomes |
| `IConsumeMiddleware` | The handler after deserialization, with a typed message | Validation, handler retry, or a transaction around handler work |
| `IPublishMiddleware` | A typed outgoing message before serialization, including calls to both `PublishAsync` and `SendAsync` | Stamping headers, inspecting the message, or measuring a logical publish or send |
| `ISendMiddleware` | A serialized outgoing message immediately before transport delivery | Compressing bytes, inspecting the destination, or measuring transport sends, including paths that send serialized payloads directly |

On receipt, the pump hands the payload and headers to the dispatch pipeline.
Dispatch middleware wraps deserialization and the typed consume pipeline. The
consume result flows back to dispatch, and the pump settles the delivery after
dispatch completes. Use `context.Result` in dispatch middleware to inspect the
requested disposition. A handler failure can already be expressed as `Release`
or `DeadLetter` by the time control returns. A successful dispatch result tells
you which action the pump will attempt. Broker acceptance happens during settlement.

On `IPublisher.PublishAsync` or `IPublisher.SendAsync`, publish middleware wraps
serialization and the send pipeline. Send middleware then wraps the configured
transport's send call. An integration that starts at the send pipeline, such as an
outbox forwarding a stored payload, bypasses the typed publish pipeline.

## Write a middleware step

Implement the interface for your stage. Constructor injection is available.
Pass the context and cancellation token to `next` and await it when you need to
inspect the result or run cleanup. Use `finally` for cleanup that must run on failure
or cancellation. Let exceptions propagate unless your middleware explicitly owns
recovery. Keep per-call state in local variables because a publisher scope can
serve multiple operations.

This dispatch middleware logs the disposition after the wrapped stages finish.

```csharp
using InterBus.Dispatching;
using Microsoft.Extensions.Logging;

public sealed class LogDispatchOutcome(ILogger<LogDispatchOutcome> logger) : IDispatchMiddleware
{
    public async Task InvokeAsync(
        DispatchContext context,
        Func<DispatchContext, CancellationToken, Task> next,
        CancellationToken cancellationToken = default)
    {
        await next(context, cancellationToken);
        logger.LogDebug("Dispatch for {Consumer} requested {Disposition}",
            context.Descriptor.ConsumerType.Name, context.Result.Kind);
    }
}
```

Call `next` once for a normal pass. If an incoming middleware deliberately skips
the handler, set `context.Result` to the desired disposition and return. The
default is `Success`, which requests acknowledgment. If outgoing middleware
returns without calling `next`, that pipeline invocation sends nothing.

Once the class is ready, [register it in the application](./using-middleware.md#choose-where-to-register-it).
