using InterBus.Extensions;
using InterBus.RabbitMQ.Extensions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Testcontainers.RabbitMq;

namespace InterBus.RabbitMQ.Tests;

[TestFixture]
public sealed class CallbackBreakerTests
{
    [TestCaseSource(typeof(CallbackBreakerScenarios), nameof(CallbackBreakerScenarios.StopDuringBreakCases))]
    public async Task AutomaticPause_DrainsAndResumesOrStops(bool stopDuringBreak)
    {
        var token = TestContext.CurrentContext.CancellationToken;
        await using var container = new RabbitMqBuilder("rabbitmq:4-alpine").Build();
        await container.StartAsync(token);
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddInterBus(bus =>
        {
            bus.AddRabbitMqTransport(options => options.Uri = container.GetConnectionString());
            CallbackBreakerScenarios.Configure(bus);
        });
        using var host = builder.Build();
        await host.StartAsync(token);
        try { await host.Services.GetRequiredService<CallbackBreakerScenarios>().RunAsync(host.Services, stopDuringBreak, token); }
        finally
        {
            using var shutdown = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            await host.StopAsync(shutdown.Token);
        }
    }
}
