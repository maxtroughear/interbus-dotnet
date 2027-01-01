using InterBus.Tests.Common;
using Microsoft.Extensions.DependencyInjection;

namespace InterBus.AmazonSqs.Tests;

[TestFixture]
public sealed class PollingBreakerTests() : LocalstackTestFixtureBase(PollingBreakerScenarios.Configure)
{
    [Test]
    public Task Breaker_PausesAndResumesPolling() =>
        Provider.GetRequiredService<PollingBreakerScenarios>().RunAsync(Provider, TestContext.CurrentContext.CancellationToken);
}
