using Amazon.Scheduler;
using Amazon.Scheduler.Model;
using Amazon.SecurityToken;
using Amazon.SimpleNotificationService;
using Amazon.SQS;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace InterBus.AmazonSqs.Tests;

/// <summary>
/// Integration tests for <see cref="EventBridgeSchedulingProvider"/> using LocalStack.
/// </summary>
[TestFixture]
public sealed class EventBridgeSchedulerTests() : LocalstackTestFixtureBase(_ => { })
{
    private SnsSqsNaming _naming;
    private SnsSqsTopologyBuilder _topologyBuilder;
    private readonly List<(string ScheduleId, string GroupName)> _createdSchedules = [];
    private readonly List<string> _createdGroups = [];

    private IAmazonSQS SqsClient => Provider.GetRequiredService<IAmazonSQS>();

    private IAmazonSimpleNotificationService SnsClient =>
        Provider.GetRequiredService<IAmazonSimpleNotificationService>();

    private IAmazonScheduler SchedulerClient => Provider.GetRequiredService<IAmazonScheduler>();

    private static string TargetRoleArn =>
        Environment.GetEnvironmentVariable("INTERBUS_EVENTBRIDGE_TARGET_ROLE_ARN")
        ?? "arn:aws:iam::123456789012:role/eventbridge-role";

    [SetUp]
    public void Setup()
    {
        _createdSchedules.Clear();
        _createdGroups.Clear();

        var awsOptions = TestHelpers.CreateAwsOptions(Container);
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAWSService<IAmazonSQS>(awsOptions);
        services.AddAWSService<IAmazonSimpleNotificationService>(awsOptions);
        services.AddAWSService<IAmazonSecurityTokenService>(awsOptions);
        services.AddAWSService<IAmazonScheduler>(awsOptions);
        Provider = services.BuildServiceProvider();

        var transportOptions = new SnsSqsTransportOptions { QueuePrefix = QueuePrefix, TopicPrefix = TopicPrefix };
        _naming = new SnsSqsNaming(transportOptions);
        var logger = Provider.GetRequiredService<ILogger<SnsSqsTopologyBuilder>>();
        _topologyBuilder = new SnsSqsTopologyBuilder(
            SnsClient, SqsClient,
            Provider.GetRequiredService<IAmazonSecurityTokenService>(),
            _naming,
            transportOptions,
            new InterBusOptions(),
            logger);
    }

    [TearDown]
    public async Task TearDown()
    {
        using var cleanup = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        foreach (var (scheduleId, groupName) in _createdSchedules)
        {
            try
            {
                await SchedulerClient.DeleteScheduleAsync(new DeleteScheduleRequest
                {
                    Name = scheduleId,
                    GroupName = groupName,
                }, cleanup.Token);
            }
            catch
            {
                /* best-effort cleanup */
            }
        }

        foreach (var groupName in _createdGroups)
        {
            try
            {
                await SchedulerClient.DeleteScheduleGroupAsync(
                    new DeleteScheduleGroupRequest { Name = groupName }, cleanup.Token);
            }
            catch
            {
                /* best-effort cleanup */
            }
        }
    }

    #region ScheduleAsync - creates EventBridge schedule

    [Test]
    public async Task ScheduleAsync_WithQueueUri_CreatesSchedule_WithSqsTargetArn()
    {
        var ct = TestContext.CurrentContext.CancellationToken;
        var queue = RoutingConventions.QueueUri(SqsTransport.QueueScheme, "my-queue");
        await _topologyBuilder.EnsureQueueAsync(queue, ct);

        var scheduleId = await BuildProvider().ScheduleAsync(
            queue,
            [1, 2, 3], new MessageHeaders { [InterBusHeaders.MessageType] = "MyEvent" },
            DateTimeOffset.UtcNow.AddHours(1), ct);
        _createdSchedules.Add((scheduleId, "default"));

        var schedule = await SchedulerClient.GetScheduleAsync(
            new GetScheduleRequest { Name = scheduleId, GroupName = "default" }, ct);

        using (Assert.EnterMultipleScope())
        {
            Assert.That(schedule.Target.Arn, Contains.Substring("my-queue"));
            Assert.That(schedule.Target.RoleArn, Is.EqualTo(TargetRoleArn));
            Assert.That(schedule.ActionAfterCompletion, Is.EqualTo(ActionAfterCompletion.DELETE));
            Assert.That(schedule.FlexibleTimeWindow.Mode, Is.EqualTo(FlexibleTimeWindowMode.OFF));
            Assert.That(schedule.ScheduleExpressionTimezone, Is.EqualTo("UTC"));
        }
    }

    [Test]
    public async Task ScheduleAsync_WithTopicUri_CreatesSchedule_WithSnsTargetArn()
    {
        var ct = TestContext.CurrentContext.CancellationToken;
        var topic = RoutingConventions.TopicUri(SnsTransport.TopicScheme, "my-topic");
        var topicArn = await _topologyBuilder.EnsureTopicAsync(topic, ct);

        var scheduleId = await BuildProvider().ScheduleAsync(
            topic,
            [], new MessageHeaders(), DateTimeOffset.UtcNow.AddHours(1), ct);
        _createdSchedules.Add((scheduleId, "default"));

        var schedule = await SchedulerClient.GetScheduleAsync(
            new GetScheduleRequest { Name = scheduleId, GroupName = "default" }, ct);

        Assert.That(schedule.Target.Arn, Is.EqualTo(topicArn));
    }

    [Test]
    public async Task ScheduleAsync_InputIsSnsSqsMessageEnvelope_ContainsPayloadAndHeaders()
    {
        var ct = TestContext.CurrentContext.CancellationToken;
        var queue = RoutingConventions.QueueUri(SqsTransport.QueueScheme, "test-queue");
        await _topologyBuilder.EnsureQueueAsync(queue, ct);

        var payload = new byte[] { 10, 20, 30 };
        var headers = new MessageHeaders { [InterBusHeaders.MessageType] = "TestEvent" };
        var scheduleId = await BuildProvider().ScheduleAsync(
            queue,
            payload, headers, DateTimeOffset.UtcNow.AddMinutes(5), ct);
        _createdSchedules.Add((scheduleId, "default"));

        var schedule = await SchedulerClient.GetScheduleAsync(
            new GetScheduleRequest { Name = scheduleId, GroupName = "default" }, ct);

        Assert.Multiple(() =>
        {
            Assert.That(schedule.Target.Input, Does.Contain(Convert.ToBase64String(payload)));
            Assert.That(schedule.Target.Input, Does.Contain("TestEvent"));
        });
    }

    [Test]
    public async Task ScheduleAsync_ScheduleExpression_UsesAtFormatWithUtcTime()
    {
        var ct = TestContext.CurrentContext.CancellationToken;
        var queue = RoutingConventions.QueueUri(SqsTransport.QueueScheme, "test");
        await _topologyBuilder.EnsureQueueAsync(queue, ct);

        var scheduledAt = new DateTimeOffset(2030, 6, 15, 10, 30, 0, TimeSpan.Zero);
        var scheduleId = await BuildProvider().ScheduleAsync(
            queue,
            [], new MessageHeaders(), scheduledAt, ct);
        _createdSchedules.Add((scheduleId, "default"));

        var schedule = await SchedulerClient.GetScheduleAsync(
            new GetScheduleRequest { Name = scheduleId, GroupName = "default" }, ct);

        Assert.That(schedule.ScheduleExpression, Is.EqualTo("at(2030-06-15T10:30:00)"));
    }

    [Test]
    public async Task ScheduleAsync_UsesCustomScheduleGroupName()
    {
        var groupName = $"{QueuePrefix}my-custom-group";
        var ct = TestContext.CurrentContext.CancellationToken;
        var queue = RoutingConventions.QueueUri(SqsTransport.QueueScheme, "test");
        await _topologyBuilder.EnsureQueueAsync(queue, ct);
        await SchedulerClient.CreateScheduleGroupAsync(
            new CreateScheduleGroupRequest { Name = groupName }, ct);
        _createdGroups.Add(groupName);

        var scheduleId = await BuildProvider(groupName: groupName).ScheduleAsync(
            queue,
            [], new MessageHeaders(), DateTimeOffset.UtcNow.AddHours(1), ct);
        _createdSchedules.Add((scheduleId, groupName));

        var schedule = await SchedulerClient.GetScheduleAsync(
            new GetScheduleRequest { Name = scheduleId, GroupName = groupName }, ct);

        Assert.That(schedule.GroupName, Is.EqualTo(groupName));
    }

    #endregion

    #region CancelAsync - deletes EventBridge schedule

    [Test]
    public async Task CancelAsync_DeletesSchedule()
    {
        var ct = TestContext.CurrentContext.CancellationToken;
        var queue = RoutingConventions.QueueUri(SqsTransport.QueueScheme, "test");
        await _topologyBuilder.EnsureQueueAsync(queue, ct);
        var provider = BuildProvider();

        var scheduleId = await provider.ScheduleAsync(
            queue,
            [], new MessageHeaders(), DateTimeOffset.UtcNow.AddHours(1), ct);
        _createdSchedules.Add((scheduleId, "default"));

        await provider.CancelAsync(scheduleId, ct);

        Assert.That(() => SchedulerClient.GetScheduleAsync(
                new GetScheduleRequest { Name = scheduleId, GroupName = "default" }, ct),
            Throws.TypeOf<ResourceNotFoundException>());
    }

    [Test]
    public async Task CancelAsync_WithCustomGroupName_DeletesFromCorrectGroup()
    {
        var groupName = $"{QueuePrefix}my-group";
        var ct = TestContext.CurrentContext.CancellationToken;
        var queue = RoutingConventions.QueueUri(SqsTransport.QueueScheme, "test");
        await _topologyBuilder.EnsureQueueAsync(queue, ct);
        await SchedulerClient.CreateScheduleGroupAsync(
            new CreateScheduleGroupRequest { Name = groupName }, ct);
        _createdGroups.Add(groupName);

        var provider = BuildProvider(groupName: groupName);
        var scheduleId = await provider.ScheduleAsync(
            queue,
            [], new MessageHeaders(), DateTimeOffset.UtcNow.AddHours(1), ct);
        _createdSchedules.Add((scheduleId, groupName));

        await provider.CancelAsync(scheduleId, ct);

        Assert.That(() => SchedulerClient.GetScheduleAsync(
                new GetScheduleRequest { Name = scheduleId, GroupName = groupName }, ct),
            Throws.TypeOf<ResourceNotFoundException>());
    }

    #endregion

    #region Helpers

    private EventBridgeSchedulingProvider BuildProvider(
        string? roleArn = null,
        string groupName = "default") =>
        new(SchedulerClient, _naming, _topologyBuilder, new SnsSqsMessageEnvelope(),
            new EventBridgeSchedulerOptions
            {
                TargetRoleArn = roleArn ?? TargetRoleArn,
                ScheduleGroupName = groupName,
            });

    #endregion
}
