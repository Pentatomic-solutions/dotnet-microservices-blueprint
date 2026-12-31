using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using Pentatomic.BuildingBlocks.Contracts;
using Pentatomic.BuildingBlocks.Messaging;
using Pentatomic.BuildingBlocks.Persistence;

namespace Pentatomic.Payments.Api;

public sealed class PaymentsService(PaymentsDbContext db, IOptions<PaymentsOptions> options)
{
    public const string ConsumerName = "payments-api-events";

    public async Task<PaymentResponse?> GetByOrderIdAsync(Guid orderId, CancellationToken ct)
    {
        var p = await db.Payments.AsNoTracking().FirstOrDefaultAsync(x => x.OrderId == orderId, ct);
        return p is null ? null : new PaymentResponse(p.Id, p.OrderId, p.Amount, p.Status.ToString(), p.DeclineReason, p.ProcessedAtUtc);
    }

    public async Task HandleEventAsync(MessageEnvelope envelope, CancellationToken ct)
    {
        if (envelope.EventType != EventNames.StockReserved) return;
        var evt = JsonSerializer.Deserialize<StockReservedEvent>(envelope.PayloadJson, JsonDefaults.Options);
        if (evt is null) return;

        await using var tx = await db.Database.BeginTransactionAsync(ct);
        if (await db.ProcessedMessages.AnyAsync(x => x.EventId == evt.EventId && x.ConsumerName == ConsumerName, ct))
        {
            return;
        }

        var maxLimit = options.Value.MaxAutoApproveAmount;
        var approved = evt.TotalAmount <= maxLimit;
        var declineReason = approved ? null : $"Amount {evt.TotalAmount:F2} exceeds auto-authorization limit {maxLimit:F2}.";

        var payment = new Payment
        {
            OrderId = evt.OrderId,
            TenantId = evt.TenantId,
            Amount = evt.TotalAmount,
            Status = approved ? PaymentStatus.Authorized : PaymentStatus.Declined,
            DeclineReason = declineReason
        };
        db.Payments.Add(payment);

        if (approved)
        {
            var ok = new PaymentAuthorizedEvent
            {
                OrderId = evt.OrderId,
                PaymentId = payment.Id,
                TenantId = evt.TenantId,
                CustomerEmail = evt.CustomerEmail,
                Amount = evt.TotalAmount,
                CorrelationId = evt.CorrelationId,
                TraceParent = evt.TraceParent
            };
            db.OutboxMessages.Add(OutboxMessage.FromEvent(ok, ok.EventType, evt.CorrelationId, evt.TraceParent));
        }
        else
        {
            var fail = new PaymentFailedEvent
            {
                OrderId = evt.OrderId,
                TenantId = evt.TenantId,
                CustomerEmail = evt.CustomerEmail,
                Sku = evt.Sku,
                Quantity = evt.Quantity,
                Reason = declineReason!,
                CorrelationId = evt.CorrelationId,
                TraceParent = evt.TraceParent
            };
            db.OutboxMessages.Add(OutboxMessage.FromEvent(fail, fail.EventType, evt.CorrelationId, evt.TraceParent));
        }

        db.ProcessedMessages.Add(new ProcessedMessage { EventId = evt.EventId, ConsumerName = ConsumerName });
        await db.SaveChangesAsync(ct);
        await tx.CommitAsync(ct);
    }
}
