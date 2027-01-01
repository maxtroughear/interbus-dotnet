using InterBus.Extensions;
using InterBus.InMemory.Extensions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace InterBus.Tests.InMemory;

public sealed class PollingBreakerTests
{
    [Fact]
    public async Task Breaker_PausesAndResumesPolling()
    {
        var token = TestContext.Current.CancellationToken;
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddInterBus(bus =>
        {
            bus.AddInMemoryTransport();
            PollingBreakerScenarios.Configure(bus);
        });
        using var host = builder.Build();
        await host.StartAsync(token);
        try { await host.Services.GetRequiredService<PollingBreakerScenarios>().RunAsync(host.Services, token); }
        finally
        {
            using var shutdown = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            await host.StopAsync(shutdown.Token);
        }
    }
}
