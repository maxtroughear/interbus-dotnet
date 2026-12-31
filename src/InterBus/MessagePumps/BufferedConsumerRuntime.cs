using InterBus.Consuming;

namespace InterBus.MessagePumps;

internal sealed class BufferedConsumerRuntime(ConsumerDescriptor descriptor, IBufferedPollingSource source,
    DeliveryProcessor processor, Action<Exception>? reportFailure) : PollingConsumerRuntime(reportFailure)
{
    private readonly int _capacity = GetCapacity(descriptor, source);

    private static int GetCapacity(ConsumerDescriptor descriptor, IBufferedPollingSource source)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(source.PrefetchCount);
        ArgumentOutOfRangeException.ThrowIfLessThan(source.MaxBatchSize, 1);
        return checked(descriptor.ConcurrencyCount + source.PrefetchCount);
    }

    public override async Task RunAsync(CancellationToken intakeToken, CancellationToken processingToken)
    {
        var sink = new DeliverySink(_capacity);
        using var intake = CancellationTokenSource.CreateLinkedTokenSource(intakeToken);
        using var concurrency = new SemaphoreSlim(descriptor.ConcurrencyCount);
        var producers = Enumerable.Range(0, descriptor.PumpCount).Select(_ => ProduceAsync()).ToArray();
        var drain = DrainAsync();
        try
        {
            await ObserveSourceAsync(Task.WhenAll(producers), source.Failure, intake);
        }
        finally { sink.Complete(); await drain; }

        async Task ProduceAsync()
        {
            try
            {
                await PollAsync(source, async () =>
                {
                    var reservations = new List<DeliverySink.Reservation> { await sink.ReserveAsync(intake.Token) };
                    using var batch = new ReceiveBatch(reservations);
                    while (reservations.Count < source.MaxBatchSize && sink.TryReserve() is { } extra)
                        reservations.Add(extra);
                    if (Intake.IsPaused) return null;
                    return await source.ReceiveOnceAsync(batch, intake.Token);
                }, intake.Token);
            }
            catch (OperationCanceledException) when (intake.IsCancellationRequested) { }
            catch (Exception error) { ReportFailure?.Invoke(error); await intake.CancelAsync(); throw; }
        }

        async Task DrainAsync()
        {
            var active = new List<Task>();
            var tails = new Dictionary<string, Task>(StringComparer.Ordinal);
            await foreach (var entry in sink.Reader.ReadAllAsync())
            {
                active.RemoveAll(task => task.IsCompletedSuccessfully);
                var key = entry.Delivery.OrderingKey;
                var previous = key is not null && tails.TryGetValue(key, out var tail) ? tail : Task.CompletedTask;
                var task = ProcessAsync(entry, previous);
                active.Add(task);
                if (key is not null) tails[key] = task;
                foreach (var completed in tails.Where(pair => pair.Value.IsCompletedSuccessfully).Select(pair => pair.Key).ToArray())
                    tails.Remove(completed);
            }
            await Task.WhenAll(active);
        }

        async Task ProcessAsync(DeliverySink.Entry entry, Task previous)
        {
            var entered = false;
            var transferred = false;
            try
            {
                await previous;
                await concurrency.WaitAsync(processingToken);
                entered = true;
                transferred = true;
                await processor.ProcessAsync(descriptor, entry.Delivery, processingToken);
            }
            catch (OperationCanceledException) when (processingToken.IsCancellationRequested) { }
            catch (Exception error) { ReportFailure?.Invoke(error); await intake.CancelAsync(); throw; }
            finally
            {
                try { if (!transferred) await entry.Delivery.DisposeAsync(); }
                finally { if (entered) concurrency.Release(); entry.Capacity.Release(); }
            }
        }
    }
}
