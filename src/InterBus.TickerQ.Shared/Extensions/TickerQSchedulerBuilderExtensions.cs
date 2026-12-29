using InterBus.Scheduling;
using Microsoft.Extensions.DependencyInjection;
using TickerQ.DependencyInjection;

#if TICKERQ_OPEN_SOURCE
namespace InterBus.TickerQ.OpenSource.Extensions;
#else
namespace InterBus.TickerQ.Extensions;
#endif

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
    }
}
