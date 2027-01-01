using InterBus.Consuming;

namespace InterBus.MessagePumps;

internal sealed class CallbackConsumerRuntime(ConsumerDescriptor descriptor, ICallbackSource source,
    DeliveryProcessor processor, Action<Exception>? reportFailure) : ConsumerRuntime(reportFailure)
{
    private readonly CallbackIntake _intake = new(source);

    internal override Task SetPausedAsync(object owner, bool paused, CancellationToken token, bool lifetimeControl) =>
        _intake.SetPausedAsync(owner, paused, token, lifetimeControl);

    internal override Task WaitUntilStartedAsync(CancellationToken token) => _intake.Started.WaitAsync(token);
    internal override void BeginStop() => _intake.BeginStop();

    private protected override async Task RunCoreAsync(CancellationToken intakeToken, CancellationToken processingToken)
    {
        using var intake = CancellationTokenSource.CreateLinkedTokenSource(intakeToken);
        await ObserveSourceAsync(RunCallbacksAsync(), _intake.Failure, intake);

        async Task RunCallbacksAsync()
        {
            try
            {
                await _intake.StartAsync((delivery, token) => processor.ProcessAsync(descriptor, delivery, token),
                    processingToken, intake.Token);
                await Task.Delay(Timeout.Infinite, intake.Token);
            }
            catch (OperationCanceledException) when (intake.IsCancellationRequested) { }
            finally { await _intake.StopAsync(); }
        }
    }
}
