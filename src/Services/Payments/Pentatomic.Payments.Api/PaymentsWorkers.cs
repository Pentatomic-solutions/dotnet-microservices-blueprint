using Microsoft.EntityFrameworkCore;
using Pentatomic.BuildingBlocks.Contracts;
using Pentatomic.BuildingBlocks.Messaging;

namespace Pentatomic.Payments.Api;

public sealed class PaymentsOutboxWorker(IServiceScopeFactory scopeFactory, IMessageBus bus, ILogger<PaymentsOutboxWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var backoffMs = 500;
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                using var scope = scopeFactory.CreateScope();
                var db = scope.ServiceProvider.GetRequiredService<PaymentsDbContext>();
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
                logger.LogWarning(ex, "Payments outbox publish failed; backing off {Backoff}ms", backoffMs);
                backoffMs = Math.Min(backoffMs * 2, 5000);
            }

            await Task.Delay(backoffMs, stoppingToken);
        }
    }
}

public sealed class PaymentsConsumerWorker(IServiceScopeFactory scopeFactory, IMessageBus bus) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await bus.SubscribeAsync(
            PaymentsService.ConsumerName,
            [EventNames.StockReserved],
            async (envelope, ct) =>
            {
                using var scope = scopeFactory.CreateScope();
                var service = scope.ServiceProvider.GetRequiredService<PaymentsService>();
                await service.HandleEventAsync(envelope, ct);
            },
            stoppingToken);

        await Task.Delay(Timeout.Infinite, stoppingToken);
    }
}
