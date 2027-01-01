using Microsoft.Extensions.DependencyInjection;

namespace InterBus.PostgreSQL.Tests;

public sealed class PollingBreakerTests(string imageTag, PostgreSqlMessagePumpMode mode)
    : PostgreSqlFixtureBase(imageTag, mode, PollingBreakerScenarios.Configure)
{
    [Test]
    public Task Breaker_PausesAndResumesPolling() =>
        Provider.GetRequiredService<PollingBreakerScenarios>().RunAsync(Provider, TestContext.CurrentContext.CancellationToken);
}
