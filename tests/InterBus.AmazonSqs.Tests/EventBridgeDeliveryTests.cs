using Amazon.Scheduler;
using InterBus.AmazonSqs.Extensions;
using InterBus.Extensions;
using InterBus.Generated;
using Microsoft.Extensions.DependencyInjection;

namespace InterBus.AmazonSqs.Tests;

/// <summary>
/// Verifies delivery from EventBridge Scheduler to an SQS consumer on MiniStack or real AWS.
/// </summary>
[TestFixture]
public sealed class EventBridgeDeliveryTests() : LocalstackTestFixtureBase(bus =>
{
    bus.Services.AddAWSService<IAmazonScheduler>();
    bus.Services.AddSingleton<OrderPlacedTracker>();
    bus.AddConsumer<OrderPlacedConsumer>();
    bus.AddScheduling(sched =>
        sched.Directly().AddEventBridgeScheduler(opts => opts.TargetRoleArn = SchedulerRoleArn));
}, resourcePrefix: "eb-")
{
    /// <summary>
    /// Real AWS uses the role configured by <c>INTERBUS_EVENTBRIDGE_TARGET_ROLE_ARN</c>
    /// in the <c>test-aws-live</c> workflow job. The role must trust
    /// <c>scheduler.amazonaws.com</c> and allow <c>sqs:SendMessage</c> on the target queue.
    /// </summary>
    private static string SchedulerRoleArn => TestHelpers.UseRealAws
        ? Environment.GetEnvironmentVariable("INTERBUS_EVENTBRIDGE_TARGET_ROLE_ARN")
          ?? "arn:aws:iam::123456789012:role/eventbridge-role"
        : "arn:aws:iam::000000000000:role/eventbridge-role";

    private OrderPlacedTracker OrderTracker => Provider.GetRequiredService<OrderPlacedTracker>();

    [Test]
    [CancelAfter(12 * 60 * 1_000)]
    public async Task EventBridgeScheduler_DirectSendToConsumerQueue_MessageIsDelivered()
    {
        var ct = TestContext.CurrentContext.CancellationToken;
        var scheduleDelay = TestHelpers.UseRealAws ? TimeSpan.FromMinutes(2) : TimeSpan.FromSeconds(10);
        var deliveryTimeoutMs = TestHelpers.UseRealAws ? 8 * 60 * 1_000 : 45_000;
        var pollIntervalMs = TestHelpers.UseRealAws ? 5_000 : 250;

        using var scope = Provider.CreateScope();
        var publisher = scope.ServiceProvider.GetRequiredService<IPublisher>();
        var scheduler = scope.ServiceProvider.GetRequiredService<IScheduler>();

        var directMsg = new OrderPlaced(Guid.NewGuid(), "direct@test.com", 1.00m);
        await publisher.SendAsync<OrderPlacedConsumer, OrderPlaced>(directMsg, ct);

        await WaitUntilAsync(
            () => OrderTracker.Messages.Contains(directMsg),
            timeoutMs: 30_000,
            intervalMs: 1_000,
            cancellationToken: ct);

        Assert.That(OrderTracker.Messages, Does.Contain(directMsg), "The consumer did not receive the direct send.");

        var scheduledAt = DateTimeOffset.UtcNow + scheduleDelay;
        var scheduledMsg = new OrderPlaced(Guid.NewGuid(), "eventbridge@test.com", 42.00m);
        await scheduler.ScheduleSendAsync<OrderPlacedConsumer, OrderPlaced>(scheduledMsg, scheduledAt, ct);

        await WaitUntilAsync(
            () => OrderTracker.Messages.Contains(scheduledMsg),
            timeoutMs: deliveryTimeoutMs,
            intervalMs: pollIntervalMs,
            cancellationToken: ct);

        Assert.That(OrderTracker.Messages, Does.Contain(scheduledMsg),
            "The consumer did not receive the EventBridge scheduled message.");
    }
}
