using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using System.Collections.Concurrent;

namespace InterBus.AzureServiceBus;

/// <summary>
/// Singleton service that manages the <see cref="ServiceBusClient"/> and
/// <see cref="ServiceBusAdministrationClient"/> for the Azure Service Bus transport.
/// <para>
/// Maintains a cache of <see cref="ServiceBusSender"/> instances keyed by entity path so that
/// senders are reused across DI scopes. <see cref="ServiceBusSender"/> is thread-safe and
/// designed to be long-lived.
/// </para>
/// </summary>
internal sealed class AzureServiceBusClientProvider : IAsyncDisposable
{
    private readonly ServiceBusClient _client;

    private readonly ConcurrentDictionary<string, ServiceBusSender> _senders
        = new(StringComparer.Ordinal);

    public AzureServiceBusClientProvider(AzureServiceBusTransportOptions options)
    {
        if (!string.IsNullOrWhiteSpace(options.FullyQualifiedNamespace))
        {
            var credential = options.Credential ?? throw new ArgumentException(
                "Credential is required when FullyQualifiedNamespace is configured", nameof(options));
            _client = new ServiceBusClient(options.FullyQualifiedNamespace, credential);
            AdminClient = new ServiceBusAdministrationClient(options.FullyQualifiedNamespace, credential);
            return;
        }

        _client = new ServiceBusClient(options.ConnectionString);
        var adminConnectionString = options.AdminConnectionString ?? options.ConnectionString;
        AdminClient = new ServiceBusAdministrationClient(adminConnectionString);
    }

    internal AzureServiceBusClientProvider(ServiceBusClient client, ServiceBusAdministrationClient adminClient)
    {
        _client = client;
        AdminClient = adminClient;
    }

    /// <summary>The administration client for managing topics, queues, and subscriptions.</summary>
    public ServiceBusAdministrationClient AdminClient { get; }

    /// <summary>
    /// Returns a cached <see cref="ServiceBusSender"/> for the given entity path, creating one
    /// on first use.
    /// </summary>
    public ServiceBusSender GetOrCreateSender(string entityPath) =>
        _senders.GetOrAdd(entityPath, _client.CreateSender);

    /// <summary>Creates a <see cref="ServiceBusProcessor"/> for the given queue.</summary>
    public ServiceBusProcessor CreateQueueProcessor(string queueName, ServiceBusProcessorOptions processorOptions) =>
        _client.CreateProcessor(queueName, processorOptions);

    /// <summary>Creates a <see cref="ServiceBusSessionProcessor"/> for the given session-enabled queue.</summary>
    public ServiceBusSessionProcessor CreateQueueSessionProcessor(
        string queueName,
        ServiceBusSessionProcessorOptions processorOptions) =>
        _client.CreateSessionProcessor(queueName, processorOptions);

    /// <summary>
    /// Accepts a specific session on <paramref name="queueName"/> for point-in-time message receive.
    /// </summary>
    public Task<ServiceBusSessionReceiver> AcceptSessionAsync(
        string queueName,
        string sessionId,
        CancellationToken cancellationToken = default) =>
        _client.AcceptSessionAsync(queueName, sessionId, cancellationToken: cancellationToken);

    internal ServiceBusReceiver CreateProbeReceiver(string queueName) =>
        _client.CreateReceiver(queueName, new ServiceBusReceiverOptions { ReceiveMode = ServiceBusReceiveMode.PeekLock, PrefetchCount = 0 });

    internal Task<ServiceBusSessionReceiver> AcceptProbeSessionAsync(string queueName, CancellationToken token) =>
        _client.AcceptNextSessionAsync(queueName, new ServiceBusSessionReceiverOptions
        { ReceiveMode = ServiceBusReceiveMode.PeekLock, PrefetchCount = 0 }, token);

    /// <summary>Creates a <see cref="ServiceBusProcessor"/> for the given topic subscription.</summary>
    public ServiceBusProcessor CreateSubscriptionProcessor(
        string topicName,
        string subscriptionName,
        ServiceBusProcessorOptions processorOptions) =>
        _client.CreateProcessor(topicName, subscriptionName, processorOptions);

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        foreach (var sender in _senders.Values)
            await sender.DisposeAsync();
        _senders.Clear();

        await _client.DisposeAsync();
    }
}
