using InterBus.Dispatching;
using InterBus.Consuming;
using System.Collections.Concurrent;
using InterBus.MessagePumps;
using Xunit;

namespace InterBus.Tests.Resilience;

public sealed partial class PumpCircuitTests
{
    private static Task FailFirst(DispatchContext context, CancellationToken token)
    {
        if (context.Payload[0] == 1) context.Result = DispatchResult.Release(new TimeoutException());
        return Task.CompletedTask;
    }

    [Fact]
    public async Task BufferedIntake_PausesWhileAcceptedBatchDrains_AndResumesNormally()
    {
        var first = new Delivery(1);
        var buffered = new Delivery(2);
        var later = new Delivery(3);
        var source = new BufferedSource(first, buffered);
        await using var test = new PumpTest(source, FailFirst);
        var release = test.Gate();
        first.SettlementGate = release.Task;
        await test.StartAsync();
        await first.Settling.Task.WaitAsync(TimeSpan.FromSeconds(5), Token);
        await UntilAsync(() => test.Clock.TimerCount > 0);
        source.Enqueue(later);
        release.SetResult();
        await UntilAsync(() => buffered.Disposed);
        Assert.False(later.Disposed);

        await test.AdvanceBreakAsync();
        await UntilAsync(() => later.Disposed);
        Assert.Equal(0, test.Clock.TimerCount);
        Assert.Equal(1, first.Settlements);
        Assert.Equal(1, buffered.Settlements);
    }

    [Fact]
    public async Task ScopedIntake_PausesBeforeNextAcquisition()
    {
        var source = new ScopedSource();
        var first = new Delivery(1);
        source.Enqueue(first);
        await using var test = new PumpTest(source, FailFirst);
        var release = test.Gate();
        first.SettlementGate = release.Task;
        await test.StartAsync();
        await first.Settling.Task.WaitAsync(TimeSpan.FromSeconds(5), Token);
        await UntilAsync(() => test.Clock.TimerCount > 0);
        var next = new Delivery(2);
        source.Enqueue(next);
        release.SetResult();
        await UntilAsync(() => first.Disposed);
        Assert.Equal(1, source.Calls);

        await test.AdvanceBreakAsync();
        await UntilAsync(() => next.Disposed);
        Assert.Equal(0, test.Clock.TimerCount);
    }

    [Fact]
    public async Task CallbackRecovery_PreservesManualPause()
    {
        var source = new CallbackSource();
        await using var test = new PumpTest(source, FailFirst);
        var release = test.Gate();
        var delivery = new Delivery(1) { SettlementGate = release.Task };
        await test.StartAsync();
        source.Active = source.Handler!(delivery, Token);
        await source.Pausing.Task.WaitAsync(TimeSpan.FromSeconds(5), Token);
        Assert.False(delivery.Disposed);
        var manualPause = test.Lifetime.PauseAsync(Token);
        release.SetResult();
        await manualPause.WaitAsync(TimeSpan.FromSeconds(5), Token);
        await test.AdvanceBreakAsync();
        await UntilAsync(() => test.Clock.TimerCount == 0);
        Assert.Equal(0, source.Resumes);
        await test.Lifetime.ResumeAsync(Token);
        await UntilAsync(() => source.Resumes == 1);
        Assert.True(delivery.Disposed);
    }

    [Fact]
    public async Task StopDuringAutomaticCallbackPause_DrainsWithoutFaultingOrResuming()
    {
        var source = new CallbackSource();
        await using var test = new PumpTest(source, FailFirst);
        var release = test.Gate();
        var delivery = new Delivery(1) { SettlementGate = release.Task };
        await test.StartAsync();
        source.Active = source.Handler!(delivery, Token);
        await source.Pausing.Task.WaitAsync(TimeSpan.FromSeconds(5), Token);
        var stopping = test.Lifetime.StopAsync(Token);
        Assert.False(delivery.Disposed);
        release.SetResult();
        await stopping.WaitAsync(TimeSpan.FromSeconds(5), Token);
        test.Clock.Advance(TimeSpan.FromMinutes(1));
        Assert.True(delivery.Disposed);
        Assert.False(test.Lifetime.Fault.IsCompleted);
        Assert.Equal(PumpState.Stopped, test.Lifetime.State);
        Assert.Equal(0, source.Resumes);
    }

    [Fact]
    public async Task DecodeAndSettlementFailures_DoNotCountAsConsumptionFailures()
    {
        var invalid = new Delivery { DecodeError = new FormatException() };
        var unsettled = new Delivery { ThrowSettlement = true };
        await using var test = new PumpTest(new BufferedSource(invalid, unsettled), FailFirst);
        await test.StartAsync();
        await UntilAsync(() => invalid.Disposed && unsettled.Disposed);
        Assert.Equal(0, test.Clock.TimerCount);
        Assert.Equal(1, invalid.Settlements);
        Assert.Equal(1, unsettled.Settlements);
    }

    [Fact]
    public async Task DispatchRecoveredByMiddleware_OnlySamplesFinalOutcome()
    {
        var delivery = new Delivery(1);
        await using var test = new PumpTest(new BufferedSource(delivery), FailFirst, recoverInMiddleware: true);
        await test.StartAsync();
        await UntilAsync(() => delivery.Disposed);
        Assert.Equal(DispatchResultKind.Success, delivery.Result!.Kind);
        Assert.Equal(0, test.Clock.TimerCount);
    }

    public sealed class RecoveringMiddleware : IDispatchMiddleware
    {
        public async Task InvokeAsync(DispatchContext context, Func<DispatchContext, CancellationToken, Task> next,
            CancellationToken cancellationToken)
        {
            await next(context, cancellationToken);
            context.Result = DispatchResult.Success;
        }
    }

    [Fact]
    public async Task RegisteredObservers_ReceiveFinalOutcomeAndAreIsolated()
    {
        var delivery = new Delivery(1);
        await using var test = new PumpTest(new BufferedSource(delivery), FailFirst,
            recoverInMiddleware: true, addObservers: true);
        await test.StartAsync();
        await UntilAsync(() => delivery.Disposed);
        Assert.Same(DispatchResult.Success, Assert.Single(test.Outcomes.Results));
        Assert.Same(DispatchResult.Success, delivery.Result);
    }

    [Fact]
    public async Task CallbackPauseLeases_ResumeOnlyAfterTheLastLeaseIsReleased()
    {
        var source = new CallbackSource();
        await using var test = new PumpTest(source);
        await test.StartAsync();
        await using var first = await test.Lifetime.AcquirePauseAsync();
        await using var second = await test.Lifetime.AcquirePauseAsync();
        await first.DisposeAsync();
        Assert.Equal(0, source.Resumes);
        await second.DisposeAsync();
        Assert.Equal(1, source.Resumes);
    }

    public sealed class OutcomeLog
    {
        public ConcurrentQueue<DispatchResult> Results { get; } = new();
    }

    public sealed class RecordingObserver(OutcomeLog log) : IDispatchOutcomeObserver
    {
        public void Observe(ConsumerDescriptor consumer, DispatchResult result) => log.Results.Enqueue(result);
    }

    public sealed class ThrowingObserver : IDispatchOutcomeObserver
    {
        public void Observe(ConsumerDescriptor consumer, DispatchResult result) => throw new InvalidOperationException();
    }

    [Fact]
    public async Task SuccessfulOutcome_CanBringFailureWindowToMinimumThroughput()
    {
        var first = new Delivery(1);
        var second = new Delivery(2);
        var source = new BufferedSource(first);
        await using var test = new PumpTest(source, FailFirst, options => options.MinimumThroughput = 2);
        await test.StartAsync();
        await UntilAsync(() => first.Disposed);
        Assert.Equal(0, test.Clock.TimerCount);
        source.Enqueue(second);
        await UntilAsync(() => second.Disposed);
        await UntilAsync(() => test.Clock.TimerCount > 0);
    }
}
