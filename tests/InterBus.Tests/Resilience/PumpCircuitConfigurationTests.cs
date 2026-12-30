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
    public void ConflictingMiddleware_IsRejectedInEitherOrder(bool pumpFirst)
    {
        var builder = new ConsumerBuilder(new ConsumerDescriptor(typeof(PumpCircuitTests), new Uri("memory://test")), new ServiceCollection());
        if (pumpFirst)
        {
            builder.UsePumpCircuitBreaker();
            Assert.Throws<InvalidOperationException>(() => builder.UseCircuitBreakerMiddleware());
        }
        else
        {
            builder.UseCircuitBreakerMiddleware();
            Assert.Throws<InvalidOperationException>(() => builder.UsePumpCircuitBreaker());
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void DirectMiddlewareRegistration_IsValidatedWithoutBuilderState(bool pumpFirst)
    {
        var services = new ServiceCollection();
        Assert.Throws<InvalidOperationException>(() => services.AddInterBus(bus =>
            bus.RegisterConsumer<ConfigurationConsumer>(consumer =>
            {
                if (pumpFirst) consumer.UsePumpCircuitBreaker();
                consumer.UseDispatchMiddleware<CircuitBreakerDispatchMiddleware>();
                if (!pumpFirst) consumer.UsePumpCircuitBreaker();
            })));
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
