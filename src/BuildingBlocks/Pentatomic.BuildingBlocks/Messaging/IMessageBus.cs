using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Pentatomic.BuildingBlocks.Messaging;

public sealed record MessageEnvelope(
    string EventType,
    string PayloadJson,
    string CorrelationId,
    string? TraceParent);

public interface IMessageBus
{
    Task PublishAsync(MessageEnvelope envelope, CancellationToken ct);
    Task SubscribeAsync(string subscriptionName, IReadOnlyCollection<string> routingKeys, Func<MessageEnvelope, CancellationToken, Task> handler, CancellationToken ct);
}

public sealed class RabbitMqOptions
{
    public const string SectionName = "RabbitMq";
    public string HostName { get; set; } = string.Empty;
    public int Port { get; set; } = 5672;
    public string UserName { get; set; } = "guest";
    public string Password { get; set; } = "guest";
    public string ExchangeName { get; set; } = "pentatomic.events";
    public bool Enabled => !string.IsNullOrWhiteSpace(HostName);
}

public sealed class InMemoryMessageBus : IMessageBus
{
    private readonly ConcurrentDictionary<string, List<(string Pattern, Func<MessageEnvelope, CancellationToken, Task> Handler)>> _subscriptions = new();

    public Task PublishAsync(MessageEnvelope envelope, CancellationToken ct)
    {
        var tasks = new List<Task>();
        foreach (var entry in _subscriptions.Values)
        {
            List<(string Pattern, Func<MessageEnvelope, CancellationToken, Task> Handler)> snapshot;
            lock (entry) snapshot = entry.ToList();
            foreach (var (pattern, handler) in snapshot)
            {
                if (pattern == envelope.EventType || pattern == "#")
                {
                    tasks.Add(handler(envelope, ct));
                }
            }
        }
        return Task.WhenAll(tasks);
    }

    public Task SubscribeAsync(string subscriptionName, IReadOnlyCollection<string> routingKeys, Func<MessageEnvelope, CancellationToken, Task> handler, CancellationToken ct)
    {
        var list = _subscriptions.GetOrAdd(subscriptionName, _ => []);
        lock (list)
        {
            foreach (var key in routingKeys)
            {
                list.Add((key, handler));
            }
        }
        return Task.CompletedTask;
    }
}

public sealed class RabbitMqMessageBus(IOptions<RabbitMqOptions> options, ILogger<RabbitMqMessageBus> logger) : IMessageBus, IAsyncDisposable
{
    private readonly RabbitMqOptions _options = options.Value;
    private readonly SemaphoreSlim _connLock = new(1, 1);
    private IConnection? _connection;
    private readonly List<IChannel> _consumerChannels = [];

    private async Task<IConnection> GetConnectionAsync(CancellationToken ct)
    {
        if (_connection is { IsOpen: true }) return _connection;
        await _connLock.WaitAsync(ct);
        try
        {
            if (_connection is { IsOpen: true }) return _connection;
            var factory = new ConnectionFactory
            {
                HostName = _options.HostName,
                Port = _options.Port,
                UserName = _options.UserName,
                Password = _options.Password,
                AutomaticRecoveryEnabled = true
            };
            _connection = await factory.CreateConnectionAsync(ct);
            return _connection;
        }
        finally
        {
            _connLock.Release();
        }
    }

    public async Task PublishAsync(MessageEnvelope envelope, CancellationToken ct)
    {
        var conn = await GetConnectionAsync(ct);
        await using var channel = await conn.CreateChannelAsync(cancellationToken: ct);
        await channel.ExchangeDeclareAsync(_options.ExchangeName, ExchangeType.Topic, durable: true, autoDelete: false, cancellationToken: ct);

        var props = new BasicProperties
        {
            ContentType = "application/json",
            DeliveryMode = DeliveryModes.Persistent,
            CorrelationId = envelope.CorrelationId,
            Headers = new Dictionary<string, object?>
            {
                ["traceparent"] = envelope.TraceParent ?? Activity.Current?.Id ?? string.Empty
            }
        };

        var body = Encoding.UTF8.GetBytes(envelope.PayloadJson);
        await channel.BasicPublishAsync(_options.ExchangeName, envelope.EventType, mandatory: false, basicProperties: props, body: body, cancellationToken: ct);
    }

    public async Task SubscribeAsync(string subscriptionName, IReadOnlyCollection<string> routingKeys, Func<MessageEnvelope, CancellationToken, Task> handler, CancellationToken ct)
    {
        var conn = await GetConnectionAsync(ct);
        var channel = await conn.CreateChannelAsync(cancellationToken: ct);
        _consumerChannels.Add(channel);

        var dlxName = $"{_options.ExchangeName}.dlx";
        var dlqName = $"{subscriptionName}.dlq";
        await channel.ExchangeDeclareAsync(_options.ExchangeName, ExchangeType.Topic, durable: true, autoDelete: false, cancellationToken: ct);
        await channel.ExchangeDeclareAsync(dlxName, ExchangeType.Direct, durable: true, autoDelete: false, cancellationToken: ct);
        await channel.QueueDeclareAsync(dlqName, durable: true, exclusive: false, autoDelete: false, cancellationToken: ct);
        await channel.QueueBindAsync(dlqName, dlxName, subscriptionName, cancellationToken: ct);

        var args = new Dictionary<string, object?>
        {
            ["x-dead-letter-exchange"] = dlxName,
            ["x-dead-letter-routing-key"] = subscriptionName
        };
        await channel.QueueDeclareAsync(subscriptionName, durable: true, exclusive: false, autoDelete: false, arguments: args, cancellationToken: ct);
        foreach (var key in routingKeys)
        {
            await channel.QueueBindAsync(subscriptionName, _options.ExchangeName, key, cancellationToken: ct);
        }

        await channel.BasicQosAsync(0, prefetchCount: 16, global: false, cancellationToken: ct);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            var payload = Encoding.UTF8.GetString(ea.Body.ToArray());
            string? traceParent = null;
            if (ea.BasicProperties.Headers is not null && ea.BasicProperties.Headers.TryGetValue("traceparent", out var raw) && raw is byte[] bytes)
            {
                traceParent = Encoding.UTF8.GetString(bytes);
            }

            var env = new MessageEnvelope(ea.RoutingKey, payload, ea.BasicProperties.CorrelationId ?? string.Empty, traceParent);
            try
            {
                await handler(env, ct);
                await channel.BasicAckAsync(ea.DeliveryTag, multiple: false, cancellationToken: ct);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Consumer {Subscription} failed on {RoutingKey}; routing to DLQ", subscriptionName, ea.RoutingKey);
                await channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: false, cancellationToken: ct);
            }
        };

        await channel.BasicConsumeAsync(subscriptionName, autoAck: false, consumer: consumer, cancellationToken: ct);
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var ch in _consumerChannels) await ch.DisposeAsync();
        if (_connection is not null) await _connection.DisposeAsync();
        _connLock.Dispose();
    }
}
