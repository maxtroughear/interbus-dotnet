using InterBus.Generated;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;

namespace InterBus.AmazonSqs.Tests;

[TestFixture]
public class ConcurrencyTests() : LocalstackTestFixtureBase(bus =>
{
    bus.Services.AddSingleton(new OrderPlacedTracker());
    bus.AddConsumer<ConcurrencyTestConsumer>(cfg => cfg.WithConcurrency(50).WithPumpCount(5));
})
{
    /// <summary>Number of concurrent publishers used in the concurrency test.</summary>
    private const int PublisherCount = 50;

    private const int EmulatorMessagesPerPublisher = 200;
    private const int AwsMessagesPerPublisher = 1000;

    private OrderPlacedTracker Tracker => Provider.GetRequiredService<OrderPlacedTracker>();

    [Test]
    public async Task LotsOfPublishedMessages_AllAreConsumed()
    {
        // The emulator handles SNS publishing and SQS settlement on the same runner.
        var messagesPerPublisher = TestHelpers.UseRealAws ? AwsMessagesPerPublisher : EmulatorMessagesPerPublisher;
        var totalMessages = PublisherCount * messagesPerPublisher;

        var allMessages = Enumerable.Range(0, totalMessages)
            .Select(i => new OrderPlaced(Guid.CreateVersion7(), $"test{i}@test.com", i))
            .ToArray();

        var cancellationToken = TestContext.CurrentContext.CancellationToken;
        var stopwatch = Stopwatch.StartNew();

        await Parallel.ForEachAsync(
            allMessages.Chunk(messagesPerPublisher),
            new ParallelOptions
            {
                MaxDegreeOfParallelism = PublisherCount,
                CancellationToken = cancellationToken,
            },
            async (batch, ct) =>
            {
                await using var scope = Provider.CreateAsyncScope();
                var publisher = scope.ServiceProvider.GetRequiredService<IPublisher>();

                foreach (var message in batch)
                {
                    if (ct.IsCancellationRequested)
                        break;

                    await publisher.PublishAsync(message, ct);
                }
            });

        var publishElapsed = stopwatch.Elapsed;
        var consumedAtPublishCompletion = Tracker.Messages.Count;
        await WaitUntilAsync(
            () => Tracker.Messages.Count >= totalMessages,
            timeoutMs: 120_000,
            cancellationToken: cancellationToken);

        var elapsed = stopwatch.Elapsed;
        var consumedCount = Tracker.Messages.Count;
        await TestContext.Out.WriteLineAsync(
            $"Published {totalMessages} messages in {publishElapsed.TotalSeconds:F1}s " +
            $"({consumedAtPublishCompletion} consumed by then)");
        await TestContext.Out.WriteLineAsync(
            $"Consumed {consumedCount}/{totalMessages} messages in {elapsed.TotalSeconds:F1}s " +
            $"({consumedCount / elapsed.TotalSeconds:F2}/second, " +
            $"{(elapsed - publishElapsed).TotalSeconds:F1}s after publishing)");

        Assert.That(Tracker.Messages, Has.Count.EqualTo(totalMessages));
        Assert.That(
            Tracker.Messages.Select(m => m.OrderId),
            Is.EquivalentTo(allMessages.Select(m => m.OrderId)));
    }
}
