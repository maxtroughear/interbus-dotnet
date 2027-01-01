using Microsoft.Extensions.DependencyInjection;

namespace InterBus.AzureServiceBus.Tests;

[TestFixture(false)]
[TestFixture(true)]
public sealed class CallbackBreakerTests(bool sessions) : ServiceBusFixture(bus => CallbackBreakerScenarios.Configure(bus, sessions))
{
    protected override bool IsolateEntities => true;

    [TestCaseSource(typeof(CallbackBreakerScenarios), nameof(CallbackBreakerScenarios.StopDuringBreakCases))]
    public Task AutomaticPause_DrainsAndResumesOrStops(bool stopDuringBreak) =>
        Provider.GetRequiredService<CallbackBreakerScenarios>().RunAsync(Provider, stopDuringBreak,
            TestContext.CurrentContext.CancellationToken);
}
