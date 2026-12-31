using InterBus.Scheduling;
using Microsoft.Extensions.DependencyInjection;
using TickerQ.DependencyInjection;

namespace InterBus.TickerQ.Extensions;

/// <summary>Extension methods for configuring the TickerQ scheduler on a <see cref="SchedulerBuilder"/>.</summary>
public static class TickerQSchedulerBuilderExtensions
{
    /// <param name="builder">The InterBus scheduling builder.</param>
    extension(SchedulerBuilder builder)
    {
        /// <summary>
        /// Registers the TickerQ scheduling provider and maps the <c>TickerQDeliverFunction</c> handler.
        /// Call during service registration for the application host. The host configures and starts
        /// TickerQ separately and owns its storage configuration and lifetime.
        /// </summary>
        /// <returns>The scheduling builder for further configuration.</returns>
        public SchedulerBuilder AddTickerQScheduler()
        {
            builder.Services.MapTicker<TickerQDeliverFunction, ScheduledDeliveryRequest>();
            builder.Services.AddSingleton<IMessageSchedulingProvider, TickerQMessageScheduler>();

            return builder;
        }

        /// <summary>
        /// Registers direct scheduling that stages new deliveries in the application's EF Core context.
        /// The application configures TickerQ with <c>UseApplicationDbContext&lt;TContext&gt;()</c> and
        /// resolves <see cref="IScheduler"/> and its context from the same DI scope.
        /// </summary>
        /// <remarks>
        /// Await scheduling calls sequentially within a scope and pass the caller's cancellation token.
        /// TickerQ reports staging errors, including unsupported storage and scope configuration.
        /// The application owns saving and committing. The returned schedule ID becomes durable only
        /// on commit. Cancellation of an existing schedule is independent and requires a committed ID.
        /// Use <see cref="AddTickerQScheduler"/> with the built-in scheduling consumer, which publishes
        /// creation events and replies when the provider returns and does not save or commit the context.
        /// </remarks>
        /// <returns>The scheduling builder for further configuration.</returns>
        public SchedulerBuilder AddTransactionalTickerQScheduler()
        {
            builder.Directly();
            builder.Services.MapTicker<TickerQDeliverFunction, ScheduledDeliveryRequest>();
            builder.Services.AddScoped<IMessageSchedulingProvider, TransactionalTickerQMessageScheduler>();

            return builder;
        }
    }
}
