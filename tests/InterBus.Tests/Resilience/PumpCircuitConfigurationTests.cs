using InterBus.Consuming;
using InterBus.Dispatching;
using InterBus.Extensions;
using InterBus.Resilience;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace InterBus.Tests.Resilience;

public sealed class PumpCircuitConfigurationTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void BothBreakers_CanBeRegisteredInEitherOrder(bool pumpFirst)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddInterBus(bus =>
            bus.RegisterConsumer<ConfigurationConsumer>(consumer =>
            {
                if (pumpFirst) consumer.UsePumpCircuitBreaker();
                consumer.UseCircuitBreakerMiddleware();
                if (!pumpFirst) consumer.UsePumpCircuitBreaker();
                consumer.Dispatch((_, _, _, _) => Task.CompletedTask);
            }));

        using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var middleware = scope.ServiceProvider.GetKeyedServices<IDispatchMiddleware>(typeof(ConfigurationConsumer)).ToArray();
        Assert.Equal(3, middleware.Length);
        Assert.IsType<Telemetry.TelemetryDispatchMiddleware>(middleware[0]);
        Assert.IsType<CircuitBreakerDispatchMiddleware>(middleware[pumpFirst ? 2 : 1]);
    }

    [Fact]
    public void DifferentConsumers_CanUseDifferentCircuitFeatures()
    {
        var services = new ServiceCollection();
        var dispatch = new ConsumerBuilder(new ConsumerDescriptor(typeof(ConfigurationConsumer), new Uri("memory://dispatch")), services);
        var pump = new ConsumerBuilder(new ConsumerDescriptor(typeof(PumpCircuitTests), new Uri("memory://pump")), services);
        dispatch.UseCircuitBreakerMiddleware();
        pump.UsePumpCircuitBreaker();
    }

    private sealed class ConfigurationConsumer : IConsumer;

    [Fact]
    public void DuplicatePumpBreaker_IsRejected()
    {
        var builder = new ConsumerBuilder(new ConsumerDescriptor(typeof(ConfigurationConsumer), new Uri("memory://test")), new ServiceCollection());
        builder.UsePumpCircuitBreaker();
        Assert.Throws<InvalidOperationException>(() => builder.UsePumpCircuitBreaker());
    }

    [Fact]
    public void InvalidConfiguration_IsRejected()
    {
        var builder = new ConsumerBuilder(new ConsumerDescriptor(typeof(PumpCircuitTests), new Uri("memory://test")), new ServiceCollection());
        Assert.Throws<ArgumentOutOfRangeException>(() => builder.UsePumpCircuitBreaker(o => o.FailureThreshold = double.NaN));
        Assert.Throws<ArgumentOutOfRangeException>(() => builder.UsePumpCircuitBreaker(o => o.MinimumThroughput = 0));
    }

    [Fact]
    public void RejectsBreakDurationBeyondTimerLimit()
    {
        var builder = new ConsumerBuilder(new ConsumerDescriptor(typeof(PumpCircuitTests), new Uri("memory://test")), new ServiceCollection());
        Assert.Throws<ArgumentOutOfRangeException>(() => builder.UsePumpCircuitBreaker(options =>
            options.BreakDuration = TimeSpan.FromMilliseconds(uint.MaxValue)));
    }

}
