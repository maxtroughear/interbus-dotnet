namespace InterBus.MessagePumps;

internal abstract class PollingConsumerRuntime(Action<Exception>? reportFailure) : ConsumerRuntime(reportFailure)
{
    protected IntakePause Intake { get; } = new();

    internal override Task SetPausedAsync(object owner, bool paused, CancellationToken token, bool lifetimeControl)
    {
        token.ThrowIfCancellationRequested();
        Intake.Set(owner, paused);
        return Task.CompletedTask;
    }

    protected sealed class AcceptedIterationException(Exception error)
        : Exception("Scoped iteration failed after delivery acceptance", error);

    protected async Task PollAsync(IConsumerSource source, Func<Task<PollResult?>> iteration, CancellationToken token)
    {
        var attempt = 0;
        try
        {
            while (!token.IsCancellationRequested)
            {
                PollResult result;
                try
                {
                    await Intake.WaitAsync(token);
                    token.ThrowIfCancellationRequested();
                    if (await iteration() is not { } acquired) continue;
                    result = acquired;
                    attempt = 0;
                }
                catch (OperationCanceledException) when (token.IsCancellationRequested) { return; }
                catch (Exception error)
                {
                    var delay = error is AcceptedIterationException ? null : (source as IPollingRetryPolicy)?.GetRetryDelay(error, ++attempt);
                    if (delay is null) throw;
                    ArgumentOutOfRangeException.ThrowIfLessThan(delay.Value, TimeSpan.Zero);
                    await Task.Delay(delay.Value, token);
                    continue;
                }
                if (result.IdleWait is { } wait) await wait(token);
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested) { }
        catch (Exception error) { ReportFailure?.Invoke(error); throw; }
    }
}
