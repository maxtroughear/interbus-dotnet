using InterBus.Dispatching;
using InterBus.Consuming;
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
        var next = new Delivery(2);
        source.Enqueue(first);
        source.Enqueue(next);
        await using var test = new PumpTest(source, FailFirst);
        var release = test.Gate();
        var breakStartedAtSettlement = false;
        first.OnSettling = () => breakStartedAtSettlement = test.Clock.TimerCount == 1;
        first.SettlementGate = release.Task;
        await test.StartAsync();
        await first.Settling.Task.WaitAsync(TimeSpan.FromSeconds(5), Token);
        Assert.True(breakStartedAtSettlement);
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
        var active = Signal();
        var source = new CallbackSource { Active = active.Task };
        await using var test = new PumpTest(source, FailFirst);
        var release = test.Gate();
        var delivery = new Delivery(1) { SettlementGate = release.Task };
        await test.StartAsync();
        var processing = source.Handler!(delivery, Token);
        await source.Pausing.Task.WaitAsync(TimeSpan.FromSeconds(5), Token);
        Assert.False(delivery.Disposed);
        var manualPause = test.Lifetime.PauseAsync(Token);
        release.SetResult();
        try { await processing.WaitAsync(TimeSpan.FromSeconds(5), Token); }
        finally { active.TrySetResult(); }
        await manualPause.WaitAsync(TimeSpan.FromSeconds(5), Token);
        await test.AdvanceBreakAsync();
        await UntilAsync(() => test.Clock.TimerCount == 0);
        Assert.Equal(0, source.Resumes);
        await test.Lifetime.ResumeAsync(Token);
        await UntilAsync(() => source.Resumes == 1);
        Assert.True(delivery.Disposed);
    }

    [Fact]
    public async Task CallbackFailureDuringResume_ReopensCircuit()
    {
        var resumedDelivery = new Delivery(1);
        var source = new CallbackSource { DeliveryOnResume = resumedDelivery };
        await using var test = new PumpTest(source, FailFirst);
        await test.StartAsync();
        await source.Handler!(new Delivery(1), Token);

        await test.AdvanceBreakAsync();

        await UntilAsync(() => Volatile.Read(ref source.Pauses) == 2);
        Assert.True(resumedDelivery.Disposed);
        Assert.Equal(1, source.Resumes);
    }

    [Fact]
    public async Task StopDuringAutomaticCallbackPause_DrainsWithoutFaultingOrResuming()
    {
        var active = Signal();
        var source = new CallbackSource { Active = active.Task };
        await using var test = new PumpTest(source, FailFirst);
        var release = test.Gate();
        var delivery = new Delivery(1) { SettlementGate = release.Task };
        await test.StartAsync();
        var processing = source.Handler!(delivery, Token);
        await source.Pausing.Task.WaitAsync(TimeSpan.FromSeconds(5), Token);
        var stopping = test.Lifetime.StopAsync(Token);
        Assert.False(delivery.Disposed);
        release.SetResult();
        try { await processing.WaitAsync(TimeSpan.FromSeconds(5), Token); }
        finally { active.TrySetResult(); }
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

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RecoveryMiddleware_AffectsSampleAccordingToRegistrationOrder(bool breakerFirst)
    {
        var delivery = new Delivery(1);
        Action<ConsumerBuilder> recover = consumer => consumer.UseDispatchMiddleware<RecoveringMiddleware>();
        await using var test = new PumpTest(new BufferedSource(delivery), FailFirst,
            beforeBreaker: breakerFirst ? null : recover, afterBreaker: breakerFirst ? recover : null);
        await test.StartAsync();
        await UntilAsync(() => delivery.Disposed);
        Assert.Same(DispatchResult.Success, delivery.Result);
        if (breakerFirst) Assert.Equal(0, test.Clock.TimerCount);
        else await UntilAsync(() => test.Clock.TimerCount > 0);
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

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EscapingMiddlewareFailure_PreservesOriginalError(bool classifierThrows)
    {
        var delivery = new Delivery(1);
        DispatchResult? sampled = null;
        await using var test = new PumpTest(new BufferedSource(delivery), configure: options =>
        {
            options.IsFailure = result =>
            {
                sampled = result;
                if (classifierThrows) throw new InvalidOperationException("Classifier failed");
                return true;
            };
        }, afterBreaker: consumer => consumer.UseDispatchMiddleware<ThrowingMiddleware>());
        await test.StartAsync();
        await UntilAsync(() => delivery.Disposed);
        Assert.Equal(DispatchResultKind.Release, delivery.Result!.Kind);
        Assert.IsType<TimeoutException>(delivery.Result.Exception);
        Assert.Same(delivery.Result.Exception, sampled?.Exception);
        if (classifierThrows) Assert.Equal(0, test.Clock.TimerCount);
        else await UntilAsync(() => test.Clock.TimerCount > 0);
    }

    public sealed class ThrowingMiddleware : IDispatchMiddleware
    {
        public Task InvokeAsync(DispatchContext context, Func<DispatchContext, CancellationToken, Task> next,
            CancellationToken cancellationToken) => throw new TimeoutException();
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

    [Theory]
    [InlineData(-1, 0.5, true)]
    [InlineData(0, 0.5, false)]
    [InlineData(1, 0.5, false)]
    [InlineData(-1, 0.51, false)]
    public async Task SamplingWindow_ExpiresAtBoundaryAndOpensAtThreshold(int offsetTicks, double threshold, bool opens)
    {
        var first = new Delivery(1);
        var second = new Delivery(2);
        var source = new ScopedSource();
        var duration = TimeSpan.FromSeconds(10);
        await using var test = new PumpTest(source, FailFirst, options =>
        {
            options.MinimumThroughput = 2;
            options.SamplingDuration = duration;
            options.FailureThreshold = threshold;
        });
        await test.StartAsync();
        source.Enqueue(first);
        await UntilAsync(() => first.Disposed);

        test.Clock.Advance(duration + TimeSpan.FromTicks(offsetTicks));
        source.Enqueue(second);
        await UntilAsync(() => second.Disposed);

        Assert.Equal(opens ? 1 : 0, test.Clock.TimerCount);
    }
}
