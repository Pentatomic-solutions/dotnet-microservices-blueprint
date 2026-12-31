using System.Diagnostics;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Pentatomic.BuildingBlocks.Contracts;
using Pentatomic.BuildingBlocks.Messaging;
using Pentatomic.BuildingBlocks.Pagination;
using Pentatomic.BuildingBlocks.Persistence;

namespace Pentatomic.Orders.Api;

public interface IInventoryClient
{
    Task<InventoryLookupResponse?> GetItemAsync(string sku, CancellationToken ct);
}

public sealed class HttpInventoryClient(HttpClient http) : IInventoryClient
{
    public async Task<InventoryLookupResponse?> GetItemAsync(string sku, CancellationToken ct)
    {
        using var resp = await http.GetAsync($"/api/inventory/items/{Uri.EscapeDataString(sku)}", ct);
        if (resp.StatusCode == System.Net.HttpStatusCode.NotFound) return null;
        resp.EnsureSuccessStatusCode();
        return await JsonSerializer.DeserializeAsync<InventoryLookupResponse>(
            await resp.Content.ReadAsStreamAsync(ct), JsonDefaults.Options, ct);
    }
}

public sealed record OrderCreateResult(int StatusCode, OrderResponse? Order, string? ErrorMessage, bool Replayed);

public sealed class OrdersService(OrdersDbContext db, IInventoryClient inventoryClient)
{
    public const string ConsumerName = "orders-api-events";

    public async Task<OrderCreateResult> CreateOrderAsync(
        CreateOrderRequest request,
        string tenantId,
        string idempotencyKey,
        string correlationId,
        CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(tenantId))
        {
            return new OrderCreateResult(StatusCodes.Status401Unauthorized, null, "Authenticated tenant identity is required.", false);
        }

        if (string.IsNullOrWhiteSpace(request.CustomerEmail) || string.IsNullOrWhiteSpace(request.Sku) || request.Quantity <= 0)
        {
            return new OrderCreateResult(StatusCodes.Status400BadRequest, null, "CustomerEmail, Sku, and positive Quantity are required.", false);
        }

        if (string.IsNullOrWhiteSpace(idempotencyKey))
        {
            return new OrderCreateResult(StatusCodes.Status400BadRequest, null, "Idempotency-Key header is required.", false);
        }

        var payloadHash = ComputeSha256(JsonSerializer.Serialize(request, JsonDefaults.Options));
        var existingRecord = await db.IdempotencyRecords
            .AsNoTracking()
            .FirstOrDefaultAsync(x => x.TenantId == tenantId && x.Key == idempotencyKey, ct);

        if (existingRecord is not null)
        {
            return ResolveExistingIdempotencyRecord(existingRecord, payloadHash);
        }

        // Synchronous read check to verify SKU exists & capture authoritative unit price + version snapshot
        var item = await inventoryClient.GetItemAsync(request.Sku, ct);
        if (item is null)
        {
            return new OrderCreateResult(StatusCodes.Status404NotFound, null, $"SKU '{request.Sku}' not found in Inventory.", false);
        }

        var order = new Order
        {
            Id = Guid.CreateVersion7(),
            TenantId = tenantId,
            CustomerEmail = request.CustomerEmail.Trim(),
            Sku = item.Sku,
            Quantity = request.Quantity,
            UnitPrice = item.UnitPrice,
            PriceVersion = item.PriceVersion,
            TotalAmount = Math.Round(item.UnitPrice * request.Quantity, 2, MidpointRounding.ToEven),
            Status = OrderStatus.Pending,
            CorrelationId = correlationId
        };

        var traceParent = Activity.Current?.Id;
        var evt = new OrderSubmittedEvent
        {
            OrderId = order.Id,
            TenantId = tenantId,
            CustomerEmail = order.CustomerEmail,
            Sku = order.Sku,
            Quantity = order.Quantity,
            UnitPrice = order.UnitPrice,
            PriceVersion = order.PriceVersion,
            TotalAmount = order.TotalAmount,
            CorrelationId = correlationId,
            TraceParent = traceParent
        };

        var response = ToResponse(order);
        var outbox = OutboxMessage.FromEvent(evt, evt.EventType, correlationId, traceParent);
        var idemRecord = new IdempotencyRecord
        {
            TenantId = tenantId,
            Key = idempotencyKey,
            RequestHashSha256 = payloadHash,
            StatusCode = StatusCodes.Status202Accepted,
            ResponseJson = JsonSerializer.Serialize(response, JsonDefaults.Options)
        };

        // Atomic write: Order + Outbox event + Idempotency record in a single local transaction
        await using var tx = await db.Database.BeginTransactionAsync(ct);
        db.Orders.Add(order);
        db.OutboxMessages.Add(outbox);
        db.IdempotencyRecords.Add(idemRecord);
        try
        {
            await db.SaveChangesAsync(ct);
            await tx.CommitAsync(ct);
            return new OrderCreateResult(StatusCodes.Status202Accepted, response, null, false);
        }
        catch (DbUpdateException)
        {
            // Race condition: two concurrent requests passed AsNoTracking() and collided on (TenantId, Key) PK
            await tx.RollbackAsync(ct);
            db.ChangeTracker.Clear();

            var winner = await db.IdempotencyRecords
                .AsNoTracking()
                .FirstOrDefaultAsync(x => x.TenantId == tenantId && x.Key == idempotencyKey, ct);
            if (winner is not null)
            {
                return ResolveExistingIdempotencyRecord(winner, payloadHash);
            }
            throw;
        }
    }

    private static OrderCreateResult ResolveExistingIdempotencyRecord(IdempotencyRecord record, string payloadHash)
    {
        if (!string.Equals(record.RequestHashSha256, payloadHash, StringComparison.Ordinal))
        {
            return new OrderCreateResult(StatusCodes.Status409Conflict, null, "Idempotency-Key reused with a different request payload.", false);
        }
        var cached = JsonSerializer.Deserialize<OrderResponse>(record.ResponseJson, JsonDefaults.Options);
        return new OrderCreateResult(record.StatusCode, cached, null, true);
    }

    public async Task<OrderResponse?> GetByIdAsync(Guid id, string tenantId, CancellationToken ct)
    {
        var order = await db.Orders.AsNoTracking().FirstOrDefaultAsync(x => x.Id == id && x.TenantId == tenantId, ct);
        return order is null ? null : ToResponse(order);
    }

    public async Task<KeysetPage<OrderResponse>> ListAsync(string tenantId, Guid? cursor, int limit, CancellationToken ct)
    {
        var pageSize = Math.Clamp(limit, 1, 100);
        var query = db.Orders.AsNoTracking().Where(x => x.TenantId == tenantId);
        if (cursor.HasValue)
        {
            query = query.Where(x => x.Id.CompareTo(cursor.Value) < 0);
        }

        var rows = await query
            .OrderByDescending(x => x.Id)
            .Take(pageSize + 1)
            .ToListAsync(ct);

        var hasMore = rows.Count > pageSize;
        var items = rows.Take(pageSize).Select(ToResponse).ToList();
        var nextCursor = hasMore ? items[^1].Id.ToString() : null;
        return new KeysetPage<OrderResponse>(items, nextCursor, hasMore);
    }

    public async Task HandleEventAsync(MessageEnvelope envelope, CancellationToken ct)
    {
        switch (envelope.EventType)
        {
            case EventNames.PaymentAuthorized:
            {
                var evt = JsonSerializer.Deserialize<PaymentAuthorizedEvent>(envelope.PayloadJson, JsonDefaults.Options);
                if (evt is null) return;
                await TransitionOrderAsync(evt.EventId, evt.OrderId, OrderStatus.Confirmed, null, ct);
                break;
            }
            case EventNames.PaymentFailed:
            {
                var evt = JsonSerializer.Deserialize<PaymentFailedEvent>(envelope.PayloadJson, JsonDefaults.Options);
                if (evt is null) return;
                await TransitionOrderAsync(evt.EventId, evt.OrderId, OrderStatus.Rejected, evt.Reason, ct);
                break;
            }
            case EventNames.StockReservationFailed:
            {
                var evt = JsonSerializer.Deserialize<StockReservationFailedEvent>(envelope.PayloadJson, JsonDefaults.Options);
                if (evt is null) return;
                await TransitionOrderAsync(evt.EventId, evt.OrderId, OrderStatus.Rejected, evt.Reason, ct);
                break;
            }
        }
    }

    private async Task TransitionOrderAsync(Guid eventId, Guid orderId, OrderStatus nextStatus, string? reason, CancellationToken ct)
    {
        await using var tx = await db.Database.BeginTransactionAsync(ct);
        var alreadyProcessed = await db.ProcessedMessages.AnyAsync(x => x.EventId == eventId && x.ConsumerName == ConsumerName, ct);
        if (alreadyProcessed) return;

        // Guard terminal states: only Pending orders may transition to Confirmed or Rejected
        var order = await db.Orders.FirstOrDefaultAsync(x => x.Id == orderId, ct);
        if (order is not null && order.Status == OrderStatus.Pending)
        {
            order.Status = nextStatus;
            order.FailureReason = reason;
            order.UpdatedAtUtc = DateTimeOffset.UtcNow;
        }

        db.ProcessedMessages.Add(new ProcessedMessage { EventId = eventId, ConsumerName = ConsumerName });
        try
        {
            await db.SaveChangesAsync(ct);
            await tx.CommitAsync(ct);
        }
        catch (DbUpdateException)
        {
            // Duplicate (EventId, ConsumerName) race under READ COMMITTED: treat as safe idempotent no-op
            await tx.RollbackAsync(ct);
            db.ChangeTracker.Clear();
        }
    }

    private static OrderResponse ToResponse(Order o) =>
        new(o.Id, o.CustomerEmail, o.Sku, o.Quantity, o.UnitPrice, o.PriceVersion, o.TotalAmount, o.Status.ToString(), o.FailureReason, o.CreatedAtUtc);

    private static string ComputeSha256(string input) =>
        Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(input)));
}
