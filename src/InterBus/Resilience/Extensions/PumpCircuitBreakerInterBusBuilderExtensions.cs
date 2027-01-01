using InterBus.Consuming;
using InterBus.Resilience;
using InterBus.MessagePumps;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using InterBus.Dispatching;
using Microsoft.Extensions.DependencyInjection;

namespace InterBus;

/// <summary>Configures consumer-wide circuit admission without rejecting accepted deliveries.</summary>
public static class PumpCircuitBreakerInterBusBuilderExtensions
{
    /// <summary>Enables consumption-driven intake pausing for this consumer.</summary>
    /// <remarks>Register before retry or recovery dispatch middleware to sample the outcome it produces.</remarks>
    /// <param name="builder">Consumer to configure.</param>
    /// <param name="configure">Optional policy settings.</param>
    /// <returns>The consumer builder.</returns>
    /// <exception cref="InvalidOperationException">A pump circuit breaker is already configured for this consumer.</exception>
    public static ConsumerBuilder UsePumpCircuitBreaker(this ConsumerBuilder builder, Action<PumpCircuitBreakerOptions>? configure = null)
    {
        var key = builder.Descriptor.ConsumerType;
        if (builder.Services.Any(service => service.IsKeyedService &&
            service.ServiceType == typeof(PumpCircuitBreakerOptions) && Equals(service.ServiceKey, key)))
            throw new InvalidOperationException("A pump circuit breaker is already configured for this consumer");

        var options = new PumpCircuitBreakerOptions();
        configure?.Invoke(options);
        options.Validate();

        builder.Services.TryAddSingleton<TimeProvider>(TimeProvider.System);
        builder.Services.AddKeyedSingleton<PumpCircuitBreakerOptions>(key, options);
        builder.Services.AddKeyedSingleton<IDispatchMiddleware>(key, (services, _) =>
            new PumpCircuitBreakerDispatchMiddleware(services.GetRequiredKeyedService<PumpCircuitBreakerOptions>(key),
                services.GetRequiredService<TimeProvider>(),
                services.GetService<PumpController>(), services.GetRequiredService<ILogger<PumpCircuitBreakerDispatchMiddleware>>()));
        return builder;
    }
}
