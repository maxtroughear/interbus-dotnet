using System.Reflection;
using InterBus.Consuming;
using InterBus.Extensions;
using InterBus.MessagePumps;
using InterBus.RabbitMQ.Extensions;
using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.Client;

namespace InterBus.RabbitMQ.Tests;

[TestFixture]
public class StartupCancellationTests
{
    [TestCase(false)]
    [TestCase(true)]
    public async Task CanceledResume_ReportsOnlyManualControlFailure(bool automatic)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddInterBus(bus => bus.AddRabbitMqTransport());
        await using var provider = services.BuildServiceProvider();
        var descriptor = new ConsumerDescriptor(typeof(StartupCancellationTests), new Uri("rabbitmqqueue://startup"));
        var source = (ICallbackSource)provider.GetRequiredService<IConsumerSourceFactory>().Create(descriptor);
        var channel = DispatchProxy.Create<IChannel, StartupChannel>();
        var proxy = (StartupChannel)(object)channel;
        proxy.BlockResume = true;
        source.GetType().GetField("_channel", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(source, channel);
        await CallbackBreakerScenarios.CancelResumeAsync(provider.GetRequiredService<DeliveryProcessor>(), descriptor,
            new InitializedSource(source), proxy.Entered.Task, automatic,
            TestContext.CurrentContext.CancellationToken);
    }

    [TestCase(true)]
    [TestCase(false)]
    public async Task SubscriptionCancellation_IsReturnedWithoutPublishingSourceFailure(bool startup)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddInterBus(bus => bus.AddRabbitMqTransport());
        await using var provider = services.BuildServiceProvider();
        var descriptor = new ConsumerDescriptor(typeof(StartupCancellationTests), new Uri("rabbitmqqueue://startup"));
        await using var source = (ICallbackSource)provider.GetRequiredService<IConsumerSourceFactory>().Create(descriptor);
        var channel = DispatchProxy.Create<IChannel, StartupChannel>();
        var proxy = (StartupChannel)(object)channel;
        source.GetType().GetField("_channel", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(source, channel);
        if (!startup) await source.StartAsync((_, _) => Task.CompletedTask, default, default);
        proxy.Block = true;
        using var operation = new CancellationTokenSource();
        var subscribe = startup
            ? source.StartAsync((_, _) => Task.CompletedTask, default, operation.Token)
            : source.ResumeAsync(operation.Token);
        await proxy.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        operation.Cancel();
        await Assert.CatchAsync<OperationCanceledException>(async () => await subscribe);
        Assert.That(source.Failure.IsCompleted, Is.False);
        await source.PauseAsync(default);
    }

    public class StartupChannel : DispatchProxy
    {
        public bool Block;
        public bool BlockResume;
        private int _subscriptions;
        public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        protected override object? Invoke(MethodInfo? method, object?[]? args) => method!.Name switch
        {
            nameof(IChannel.BasicConsumeAsync) => SubscribeAsync(args!.OfType<CancellationToken>().Single()),
            nameof(IAsyncDisposable.DisposeAsync) => ValueTask.CompletedTask,
            _ => throw new NotSupportedException(method.Name)
        };
        private async Task<string> SubscribeAsync(CancellationToken token)
        {
            if (++_subscriptions > 1 && BlockResume || Block)
            {
                Entered.TrySetResult();
                await Task.Delay(Timeout.Infinite, token);
            }
            return "test-consumer";
        }
    }

    private sealed class InitializedSource(ICallbackSource source) : ICallbackSource
    {
        public Task Ready => source.Ready;
        public Task<Exception> Failure => source.Failure;
        public Task InitializeAsync(CancellationToken token) => Task.CompletedTask;
        public Task StartAsync(DeliveryHandler process, CancellationToken processingToken, CancellationToken operationToken) =>
            source.StartAsync(process, processingToken, operationToken);
        public Task PauseAsync(CancellationToken token) => source.PauseAsync(token);
        public Task ResumeAsync(CancellationToken token) => source.ResumeAsync(token);
        public ValueTask DisposeAsync() => source.DisposeAsync();
    }
}
