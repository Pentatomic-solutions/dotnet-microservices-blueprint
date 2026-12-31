using Microsoft.EntityFrameworkCore;
using Pentatomic.BuildingBlocks.Contracts;
using Pentatomic.BuildingBlocks.Messaging;

namespace Pentatomic.Orders.Api;

public sealed class OutboxPublisherWorker(IServiceScopeFactory scopeFactory, IMessageBus bus, ILogger<OutboxPublisherWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var backoffMs = 500;
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                using var scope = scopeFactory.CreateScope();
                var db = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
                // UUIDv7 gives timestamp locality (index-friendly), NOT strict cross-node FIFO ordering.
                // Where strict ordering is required, add a DB sequence column or order by (CreatedAtUtc, Id).
                var batch = await db.OutboxMessages
                    .Where(x => x.PublishedAtUtc == null)
                    .OrderBy(x => x.Id)
                    .Take(25)
                    .ToListAsync(stoppingToken);

                foreach (var msg in batch)
                {
                    await bus.PublishAsync(new MessageEnvelope(msg.EventType, msg.PayloadJson, msg.CorrelationId, msg.TraceParent), stoppingToken);
                    msg.PublishedAtUtc = DateTimeOffset.UtcNow;
                    msg.Attempts++;
                }

                if (batch.Count > 0)
                {
                    await db.SaveChangesAsync(stoppingToken);
                    backoffMs = 250;
                }
                else
                {
                    backoffMs = Math.Min(backoffMs * 2, 2000);
                }
            }
            catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
            {
                logger.LogWarning(ex, "Orders outbox publish iteration failed; backing off {Backoff}ms", backoffMs);
                backoffMs = Math.Min(backoffMs * 2, 5000);
            }

            await Task.Delay(backoffMs, stoppingToken);
        }
    }
}

public sealed class OrdersEventConsumerWorker(IServiceScopeFactory scopeFactory, IMessageBus bus) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await bus.SubscribeAsync(
            OrdersService.ConsumerName,
            [EventNames.PaymentAuthorized, EventNames.PaymentFailed, EventNames.StockReservationFailed],
            async (envelope, ct) =>
            {
                using var scope = scopeFactory.CreateScope();
                var service = scope.ServiceProvider.GetRequiredService<OrdersService>();
                await service.HandleEventAsync(envelope, ct);
            },
            stoppingToken);

        await Task.Delay(Timeout.Infinite, stoppingToken);
    }
}
