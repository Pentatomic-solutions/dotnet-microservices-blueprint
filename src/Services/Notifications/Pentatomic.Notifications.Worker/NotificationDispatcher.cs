using System.Collections.Concurrent;
using System.Text.Json;
using Pentatomic.BuildingBlocks.Contracts;
using Pentatomic.BuildingBlocks.Messaging;
using Pentatomic.BuildingBlocks.Persistence;

namespace Pentatomic.Notifications.Worker;

public sealed record NotificationMessage(Guid EventId, Guid OrderId, string RecipientEmail, string Template, string Summary, DateTimeOffset SentAtUtc);

public interface INotificationSink
{
    Task SendAsync(NotificationMessage message, CancellationToken ct);
}

public sealed class LoggingNotificationSink(ILogger<LoggingNotificationSink> logger) : INotificationSink
{
    public Task SendAsync(NotificationMessage message, CancellationToken ct)
    {
        logger.LogInformation("Notification dispatched: template={Template} orderId={OrderId} recipient={Recipient} summary={Summary}",
            message.Template, message.OrderId, message.RecipientEmail, message.Summary);
        return Task.CompletedTask;
    }
}

public sealed class NotificationsEventHandler(INotificationSink sink)
{
    private readonly ConcurrentDictionary<Guid, byte> _processed = new();

    public async Task HandleAsync(MessageEnvelope envelope, CancellationToken ct)
    {
        NotificationMessage? msg = envelope.EventType switch
        {
            EventNames.PaymentAuthorized => Deserialize<PaymentAuthorizedEvent>(envelope.PayloadJson) is { } ok
                ? new NotificationMessage(ok.EventId, ok.OrderId, ok.CustomerEmail, "order-confirmed", $"Order confirmed for {ok.Amount:F2}.", DateTimeOffset.UtcNow)
                : null,
            EventNames.PaymentFailed => Deserialize<PaymentFailedEvent>(envelope.PayloadJson) is { } pf
                ? new NotificationMessage(pf.EventId, pf.OrderId, pf.CustomerEmail, "order-payment-declined", pf.Reason, DateTimeOffset.UtcNow)
                : null,
            EventNames.StockReservationFailed => Deserialize<StockReservationFailedEvent>(envelope.PayloadJson) is { } sf
                ? new NotificationMessage(sf.EventId, sf.OrderId, sf.CustomerEmail, "order-out-of-stock", sf.Reason, DateTimeOffset.UtcNow)
                : null,
            _ => null
        };

        if (msg is null) return;
        if (!_processed.TryAdd(msg.EventId, 0)) return;
        await sink.SendAsync(msg, ct);
    }

    private static T? Deserialize<T>(string json) => JsonSerializer.Deserialize<T>(json, JsonDefaults.Options);
}

public sealed class NotificationsConsumerWorker(IMessageBus bus, NotificationsEventHandler handler) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await bus.SubscribeAsync(
            "notifications-worker-events",
            [EventNames.PaymentAuthorized, EventNames.PaymentFailed, EventNames.StockReservationFailed],
            handler.HandleAsync,
            stoppingToken);
        await Task.Delay(Timeout.Infinite, stoppingToken);
    }
}
