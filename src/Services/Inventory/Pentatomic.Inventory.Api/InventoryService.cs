using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Pentatomic.BuildingBlocks.Contracts;
using Pentatomic.BuildingBlocks.Messaging;
using Pentatomic.BuildingBlocks.Persistence;

namespace Pentatomic.Inventory.Api;

public sealed class InventoryService(InventoryDbContext db)
{
    public const string ConsumerName = "inventory-api-events";

    public async Task<InventoryItemResponse> UpsertItemAsync(UpsertInventoryRequest request, CancellationToken ct)
    {
        var sku = request.Sku.Trim().ToUpperInvariant();
        var item = await db.Items.FirstOrDefaultAsync(x => x.Sku == sku, ct);
        if (item is null)
        {
            item = new InventoryItem
            {
                Sku = sku,
                Name = request.Name.Trim(),
                UnitPrice = request.UnitPrice,
                AvailableQuantity = request.AvailableQuantity
            };
            db.Items.Add(item);
        }
        else
        {
            item.Name = request.Name.Trim();
            item.UnitPrice = request.UnitPrice;
            item.AvailableQuantity = request.AvailableQuantity;
            item.RowVersion++;
        }

        await db.SaveChangesAsync(ct);
        return ToResponse(item);
    }

    public async Task<InventoryItemResponse?> GetBySkuAsync(string sku, CancellationToken ct)
    {
        var normalized = sku.Trim().ToUpperInvariant();
        var item = await db.Items.AsNoTracking().FirstOrDefaultAsync(x => x.Sku == normalized, ct);
        return item is null ? null : ToResponse(item);
    }

    public async Task<IReadOnlyList<InventoryItemResponse>> ListAsync(CancellationToken ct) =>
        await db.Items.AsNoTracking().OrderBy(x => x.Sku).Select(x => ToResponse(x)).ToListAsync(ct);

    public async Task HandleEventAsync(MessageEnvelope envelope, CancellationToken ct)
    {
        switch (envelope.EventType)
        {
            case EventNames.OrderSubmitted:
            {
                var evt = JsonSerializer.Deserialize<OrderSubmittedEvent>(envelope.PayloadJson, JsonDefaults.Options);
                if (evt is null) return;
                await ReserveStockAsync(evt, ct);
                break;
            }
            case EventNames.PaymentFailed:
            {
                var evt = JsonSerializer.Deserialize<PaymentFailedEvent>(envelope.PayloadJson, JsonDefaults.Options);
                if (evt is null) return;
                await ReleaseStockAsync(evt, ct);
                break;
            }
        }
    }

    private async Task ReserveStockAsync(OrderSubmittedEvent evt, CancellationToken ct)
    {
        await using var tx = await db.Database.BeginTransactionAsync(ct);
        if (await db.ProcessedMessages.AnyAsync(x => x.EventId == evt.EventId && x.ConsumerName == ConsumerName, ct))
        {
            return;
        }

        var sku = evt.Sku.Trim().ToUpperInvariant();
        var item = await db.Items.FirstOrDefaultAsync(x => x.Sku == sku, ct);
        if (item is null || item.AvailableQuantity < evt.Quantity)
        {
            var reason = item is null ? $"SKU '{sku}' does not exist." : $"Insufficient stock for '{sku}'. Available={item.AvailableQuantity}, Requested={evt.Quantity}.";
            var failed = new StockReservationFailedEvent
            {
                OrderId = evt.OrderId,
                TenantId = evt.TenantId,
                CustomerEmail = evt.CustomerEmail,
                Sku = sku,
                Reason = reason,
                CorrelationId = evt.CorrelationId,
                TraceParent = evt.TraceParent
            };
            db.OutboxMessages.Add(OutboxMessage.FromEvent(failed, failed.EventType, evt.CorrelationId, evt.TraceParent));
        }
        else
        {
            item.AvailableQuantity -= evt.Quantity;
            item.ReservedQuantity += evt.Quantity;
            item.RowVersion++;

            var reservation = new StockReservation
            {
                OrderId = evt.OrderId,
                Sku = sku,
                Quantity = evt.Quantity
            };
            db.Reservations.Add(reservation);

            var reserved = new StockReservedEvent
            {
                OrderId = evt.OrderId,
                ReservationId = reservation.Id,
                TenantId = evt.TenantId,
                CustomerEmail = evt.CustomerEmail,
                Sku = sku,
                Quantity = evt.Quantity,
                TotalAmount = evt.TotalAmount,
                CorrelationId = evt.CorrelationId,
                TraceParent = evt.TraceParent
            };
            db.OutboxMessages.Add(OutboxMessage.FromEvent(reserved, reserved.EventType, evt.CorrelationId, evt.TraceParent));
        }

        db.ProcessedMessages.Add(new ProcessedMessage { EventId = evt.EventId, ConsumerName = ConsumerName });
        await db.SaveChangesAsync(ct);
        await tx.CommitAsync(ct);
    }

    // Compensating transaction when downstream Payment fails
    private async Task ReleaseStockAsync(PaymentFailedEvent evt, CancellationToken ct)
    {
        await using var tx = await db.Database.BeginTransactionAsync(ct);
        if (await db.ProcessedMessages.AnyAsync(x => x.EventId == evt.EventId && x.ConsumerName == ConsumerName, ct))
        {
            return;
        }

        var reservation = await db.Reservations.FirstOrDefaultAsync(x => x.OrderId == evt.OrderId && !x.Released, ct);
        if (reservation is not null)
        {
            var item = await db.Items.FirstOrDefaultAsync(x => x.Sku == reservation.Sku, ct);
            if (item is not null)
            {
                item.AvailableQuantity += reservation.Quantity;
                item.ReservedQuantity = Math.Max(0, item.ReservedQuantity - reservation.Quantity);
                item.RowVersion++;
            }
            reservation.Released = true;
        }

        db.ProcessedMessages.Add(new ProcessedMessage { EventId = evt.EventId, ConsumerName = ConsumerName });
        await db.SaveChangesAsync(ct);
        await tx.CommitAsync(ct);
    }

    private static InventoryItemResponse ToResponse(InventoryItem x) =>
        new(x.Sku, x.Name, x.UnitPrice, x.AvailableQuantity, x.ReservedQuantity);
}
