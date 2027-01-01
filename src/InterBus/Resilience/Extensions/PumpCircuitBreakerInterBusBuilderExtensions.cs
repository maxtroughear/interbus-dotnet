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
    /// <exception cref="InvalidOperationException">Dispatch-only circuit middleware is already configured.</exception>
    public static ConsumerBuilder UsePumpCircuitBreaker(this ConsumerBuilder builder, Action<PumpCircuitBreakerOptions>? configure = null)
    {
        var options = new PumpCircuitBreakerOptions();
        configure?.Invoke(options);
        options.Validate();
        ValidateConfiguration(builder.Services, builder.Descriptor, enabling: true);
        if (IsConfigured(builder.Services, builder.Descriptor.ConsumerType))
            throw new InvalidOperationException("A pump circuit breaker is already configured for this consumer");
        var key = builder.Descriptor.ConsumerType;
        builder.Services.TryAddSingleton<TimeProvider>(TimeProvider.System);
        builder.Services.AddKeyedSingleton<IDispatchMiddleware>(key, (services, _) =>
            new PumpCircuitBreakerDispatchMiddleware(options, services.GetRequiredService<TimeProvider>(),
                services.GetService<PumpController>(), services.GetRequiredService<ILogger<PumpCircuitBreakerDispatchMiddleware>>()));
        builder.Services.AddKeyedSingleton<PumpCircuitBreakerOptions>(key, options);
        return builder;
    }

    internal static bool IsConfigured(IServiceCollection services, Type consumerType) =>
        services.Any(service => service.IsKeyedService && service.ServiceType == typeof(PumpCircuitBreakerOptions) &&
            Equals(service.ServiceKey, consumerType));

    internal static void ValidateConfiguration(IServiceCollection services, ConsumerDescriptor descriptor, bool enabling = false)
    {
        if ((enabling || IsConfigured(services, descriptor.ConsumerType)) && services.Any(service =>
            service.IsKeyedService && service.ServiceType == typeof(IDispatchMiddleware) &&
            Equals(service.ServiceKey, descriptor.ConsumerType) &&
            service.KeyedImplementationType == typeof(CircuitBreakerDispatchMiddleware)))
            throw new InvalidOperationException("UsePumpCircuitBreaker cannot be combined with UseCircuitBreakerMiddleware: dispatch-only admission can reject already accepted work");
    }
}
