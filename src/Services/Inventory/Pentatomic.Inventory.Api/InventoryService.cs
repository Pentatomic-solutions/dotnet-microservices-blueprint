using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using Pentatomic.BuildingBlocks.Contracts;
using Pentatomic.BuildingBlocks.Messaging;
using Pentatomic.BuildingBlocks.Persistence;

namespace Pentatomic.Inventory.Api;

public sealed class InventoryService(InventoryDbContext db, IOptions<InventoryOptions>? options = null)
{
    public const string ConsumerName = "inventory-api-events";
    private const int MaxConcurrencyRetries = 3;
    private readonly InventoryOptions _options = options?.Value ?? new InventoryOptions();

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
                PriceVersion = 1,
                AvailableQuantity = request.AvailableQuantity
            };
            db.Items.Add(item);
        }
        else
        {
            if (item.UnitPrice != request.UnitPrice)
            {
                item.PriceVersion++;
            }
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
        for (var attempt = 1; attempt <= MaxConcurrencyRetries; attempt++)
        {
            await using var tx = await db.Database.BeginTransactionAsync(ct);
            try
            {
                if (await db.ProcessedMessages.AnyAsync(x => x.EventId == evt.EventId && x.ConsumerName == ConsumerName, ct))
                {
                    return;
                }

                // Guard against out-of-order PaymentFailedEvent arriving before OrderSubmittedEvent
                var existingReservation = await db.Reservations.AsNoTracking().FirstOrDefaultAsync(x => x.OrderId == evt.OrderId, ct);
                if (existingReservation is not null)
                {
                    db.ProcessedMessages.Add(new ProcessedMessage { EventId = evt.EventId, ConsumerName = ConsumerName });
                    await db.SaveChangesAsync(ct);
                    await tx.CommitAsync(ct);
                    return;
                }

                var sku = evt.Sku.Trim().ToUpperInvariant();
                var item = await db.Items.FirstOrDefaultAsync(x => x.Sku == sku, ct);

                string? failureReason = null;
                if (item is null)
                {
                    failureReason = $"SKU '{sku}' does not exist.";
                }
                else if (_options.RejectOnPriceChange && item.PriceVersion != evt.PriceVersion)
                {
                    failureReason = $"Price changed for '{sku}' (snapshot v{evt.PriceVersion}, current v{item.PriceVersion}). Please resubmit order.";
                }
                else if (item.AvailableQuantity < evt.Quantity)
                {
                    failureReason = $"Insufficient stock for '{sku}'. Available={item.AvailableQuantity}, Requested={evt.Quantity}.";
                }

                if (failureReason is not null)
                {
                    var failed = new StockReservationFailedEvent
                    {
                        OrderId = evt.OrderId,
                        TenantId = evt.TenantId,
                        CustomerEmail = evt.CustomerEmail,
                        Sku = sku,
                        Reason = failureReason,
                        CorrelationId = evt.CorrelationId,
                        TraceParent = evt.TraceParent
                    };
                    db.OutboxMessages.Add(OutboxMessage.FromEvent(failed, failed.EventType, evt.CorrelationId, evt.TraceParent));
                }
                else
                {
                    item!.AvailableQuantity -= evt.Quantity;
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
                return;
            }
            catch (DbUpdateConcurrencyException) when (attempt < MaxConcurrencyRetries)
            {
                // Optimistic concurrency collision on item.RowVersion; rollback and retry cleanly
                await tx.RollbackAsync(ct);
                db.ChangeTracker.Clear();
            }
            catch (DbUpdateException)
            {
                // Concurrent duplicate (EventId, ConsumerName) or OrderId tombstone under READ COMMITTED: safe no-op
                await tx.RollbackAsync(ct);
                db.ChangeTracker.Clear();
                if (await db.ProcessedMessages.AsNoTracking().AnyAsync(x => x.EventId == evt.EventId && x.ConsumerName == ConsumerName, ct))
                {
                    return;
                }
                throw;
            }
        }
    }

    // Compensating transaction when downstream Payment fails (handles duplicates & out-of-order arrival)
    private async Task ReleaseStockAsync(PaymentFailedEvent evt, CancellationToken ct)
    {
        for (var attempt = 1; attempt <= MaxConcurrencyRetries; attempt++)
        {
            await using var tx = await db.Database.BeginTransactionAsync(ct);
            try
            {
                if (await db.ProcessedMessages.AnyAsync(x => x.EventId == evt.EventId && x.ConsumerName == ConsumerName, ct))
                {
                    return;
                }

                var reservation = await db.Reservations.FirstOrDefaultAsync(x => x.OrderId == evt.OrderId, ct);
                if (reservation is null)
                {
                    // Out-of-order arrival before OrderSubmittedEvent: record tombstone so late reservation is skipped
                    db.Reservations.Add(new StockReservation
                    {
                        OrderId = evt.OrderId,
                        Sku = evt.Sku.Trim().ToUpperInvariant(),
                        Quantity = 0,
                        Released = true
                    });
                }
                else if (!reservation.Released)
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
                return;
            }
            catch (DbUpdateConcurrencyException) when (attempt < MaxConcurrencyRetries)
            {
                await tx.RollbackAsync(ct);
                db.ChangeTracker.Clear();
            }
            catch (DbUpdateException)
            {
                // Duplicate ProcessedMessage PK collision under READ COMMITTED: treat as safe idempotent no-op
                await tx.RollbackAsync(ct);
                db.ChangeTracker.Clear();
                if (await db.ProcessedMessages.AsNoTracking().AnyAsync(x => x.EventId == evt.EventId && x.ConsumerName == ConsumerName, ct))
                {
                    return;
                }
                throw;
            }
        }
    }

    private static InventoryItemResponse ToResponse(InventoryItem x) =>
        new(x.Sku, x.Name, x.UnitPrice, x.PriceVersion, x.AvailableQuantity, x.ReservedQuantity);
}
