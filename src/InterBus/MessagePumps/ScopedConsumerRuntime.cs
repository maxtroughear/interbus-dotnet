using InterBus.Consuming;

namespace InterBus.MessagePumps;

internal sealed class ScopedConsumerRuntime(ConsumerDescriptor descriptor, IScopedPollingSource source,
    DeliveryProcessor processor, Action<Exception>? reportFailure) : PollingConsumerRuntime(reportFailure)
{
    private protected override async Task RunCoreAsync(CancellationToken intakeToken, CancellationToken processingToken)
    {
        using var intake = CancellationTokenSource.CreateLinkedTokenSource(intakeToken);
        var run = RunWorkersAsync(descriptor.ConcurrencyCount, token => PollAsync(source, async () =>
        {
            if (Intake.IsPaused) return null;
            var accepted = false;
            try
            {
                return await source.ProcessOnceAsync(async (delivery, ct) =>
                {
                    if (accepted) throw new InvalidOperationException("Scoped iteration accepted multiple deliveries");
                    accepted = true;
                    await processor.ProcessAsync(descriptor, delivery, ct);
                }, token, processingToken);
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested || processingToken.IsCancellationRequested) { throw; }
            catch (Exception error) when (accepted) { throw new AcceptedIterationException(error); }
        }, token), intake.Token);
        await ObserveSourceAsync(run, source.Failure, intake);
    }

    /// <summary>Runs a fixed set of core workers over an existing transport input, without adding another queue.</summary>
    /// <remarks>A worker stops reading when intake is canceled and awaits its accepted delivery before returning.
    /// A worker fault stops sibling intake; every worker is awaited before this operation completes.</remarks>
    private static async Task RunWorkersAsync(int workerCount, Func<CancellationToken, Task> worker,
        CancellationToken intakeToken)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(workerCount, 1);
        using var intake = CancellationTokenSource.CreateLinkedTokenSource(intakeToken);
        await Task.WhenAll(Enumerable.Range(0, workerCount).Select(_ => RunAsync()));
        async Task RunAsync()
        {
            try { await worker(intake.Token); }
            catch (OperationCanceledException) when (intake.IsCancellationRequested) { }
            catch { await intake.CancelAsync(); throw; }
        }
    }
}
