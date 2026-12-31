using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using Pentatomic.BuildingBlocks.Contracts;
using Pentatomic.BuildingBlocks.Messaging;
using Pentatomic.BuildingBlocks.Persistence;
using Pentatomic.Inventory.Api;
using Pentatomic.Notifications.Worker;
using Pentatomic.Orders.Api;
using Pentatomic.Payments.Api;
using Xunit;

namespace Pentatomic.Microservices.Tests;

public sealed class MicroservicesFlowTests
{
    private sealed class StubInventoryClient(InventoryService inventoryService) : IInventoryClient
    {
        public async Task<InventoryLookupResponse?> GetItemAsync(string sku, CancellationToken ct)
        {
            var item = await inventoryService.GetBySkuAsync(sku, ct);
            return item is null ? null : new InventoryLookupResponse(item.Sku, item.UnitPrice, item.PriceVersion, item.AvailableQuantity);
        }
    }

    private sealed class CapturingNotificationSink : INotificationSink
    {
        public List<NotificationMessage> Sent { get; } = [];
        public Task SendAsync(NotificationMessage message, CancellationToken ct)
        {
            Sent.Add(message);
            return Task.CompletedTask;
        }
    }

    private static (SqliteConnection Conn, TDb Db) CreateDb<TDb>(Func<DbContextOptions<TDb>, TDb> factory) where TDb : DbContext
    {
        var conn = new SqliteConnection("Data Source=:memory:");
        conn.Open();
        var options = new DbContextOptionsBuilder<TDb>().UseSqlite(conn).Options;
        var db = factory(options);
        db.Database.EnsureCreated();
        return (conn, db);
    }

    private static async Task<int> DrainOutboxAsync(DbContext db, IQueryable<OutboxMessage> set, IMessageBus bus, CancellationToken ct)
    {
        var pending = await set.Where(x => x.PublishedAtUtc == null).OrderBy(x => x.Id).ToListAsync(ct);
        foreach (var msg in pending)
        {
            await bus.PublishAsync(new MessageEnvelope(msg.EventType, msg.PayloadJson, msg.CorrelationId, msg.TraceParent), ct);
            msg.PublishedAtUtc = DateTimeOffset.UtcNow;
            msg.Attempts++;
        }
        await db.SaveChangesAsync(ct);
        return pending.Count;
    }

    private async Task<(OrdersDbContext OrdersDb, OrdersService Orders, InventoryDbContext InvDb, InventoryService Inv, PaymentsDbContext PayDb, PaymentsService Pay, CapturingNotificationSink Sink, InMemoryMessageBus Bus, IDisposable Cleanup)> BuildClusterAsync(decimal maxAutoApprove = 5000m, bool rejectOnPriceChange = false)
    {
        var (oc, ordersDb) = CreateDb<OrdersDbContext>(o => new OrdersDbContext(o));
        var (ic, invDb) = CreateDb<InventoryDbContext>(o => new InventoryDbContext(o));
        var (pc, payDb) = CreateDb<PaymentsDbContext>(o => new PaymentsDbContext(o));

        var inv = new InventoryService(invDb, Options.Create(new InventoryOptions { RejectOnPriceChange = rejectOnPriceChange }));
        var pay = new PaymentsService(payDb, Options.Create(new PaymentsOptions { MaxAutoApproveAmount = maxAutoApprove }));
        var orders = new OrdersService(ordersDb, new StubInventoryClient(inv));
        var sink = new CapturingNotificationSink();
        var notifier = new NotificationsEventHandler(sink);
        var bus = new InMemoryMessageBus();

        await bus.SubscribeAsync(InventoryService.ConsumerName, [EventNames.OrderSubmitted, EventNames.PaymentFailed], inv.HandleEventAsync, CancellationToken.None);
        await bus.SubscribeAsync(PaymentsService.ConsumerName, [EventNames.StockReserved], pay.HandleEventAsync, CancellationToken.None);
        await bus.SubscribeAsync(OrdersService.ConsumerName, [EventNames.PaymentAuthorized, EventNames.PaymentFailed, EventNames.StockReservationFailed], orders.HandleEventAsync, CancellationToken.None);
        await bus.SubscribeAsync("notifications", [EventNames.PaymentAuthorized, EventNames.PaymentFailed, EventNames.StockReservationFailed], notifier.HandleAsync, CancellationToken.None);

        await inv.UpsertItemAsync(new UpsertInventoryRequest("CLOUD-GATEWAY-PRO", "Cloud Gateway License", 149m, 10), CancellationToken.None);
        await inv.UpsertItemAsync(new UpsertInventoryRequest("HIGH-VALUE-APPLIANCE", "Enterprise Compute Node", 12000m, 5), CancellationToken.None);

        return (ordersDb, orders, invDb, inv, payDb, pay, sink, bus, new Disposer(ordersDb, invDb, payDb, oc, ic, pc));
    }

    private sealed class Disposer(params IDisposable[] items) : IDisposable
    {
        public void Dispose() { foreach (var i in items) i.Dispose(); }
    }

    [Fact]
    public async Task HappyPath_EndToEnd_ConfirmsOrderReservesStockAuthorizesPaymentAndNotifies()
    {
        var c = await BuildClusterAsync();
        using var _ = c.Cleanup;

        var res = await c.Orders.CreateOrderAsync(new CreateOrderRequest("cto@acme.io", "CLOUD-GATEWAY-PRO", 2), "tenant-a", "idem-1", "corr-1", CancellationToken.None);
        Assert.Equal(202, res.StatusCode);
        Assert.Equal("Pending", res.Order!.Status);

        await DrainOutboxAsync(c.OrdersDb, c.OrdersDb.OutboxMessages, c.Bus, CancellationToken.None);
        await DrainOutboxAsync(c.InvDb, c.InvDb.OutboxMessages, c.Bus, CancellationToken.None);
        await DrainOutboxAsync(c.PayDb, c.PayDb.OutboxMessages, c.Bus, CancellationToken.None);

        var finalOrder = await c.Orders.GetByIdAsync(res.Order.Id, "tenant-a", CancellationToken.None);
        Assert.Equal("Confirmed", finalOrder!.Status);

        var stock = await c.Inv.GetBySkuAsync("CLOUD-GATEWAY-PRO", CancellationToken.None);
        Assert.Equal(8, stock!.AvailableQuantity);
        Assert.Equal(2, stock.ReservedQuantity);

        var payment = await c.Pay.GetByOrderIdAsync(res.Order.Id, CancellationToken.None);
        Assert.Equal("Authorized", payment!.Status);
        Assert.Single(c.Sink.Sent);
        Assert.Equal("order-confirmed", c.Sink.Sent[0].Template);
    }

    [Fact]
    public async Task PaymentDecline_CompensatesByReleasingReservedStockAndRejectsOrder()
    {
        var c = await BuildClusterAsync(maxAutoApprove: 5000m);
        using var _ = c.Cleanup;

        var res = await c.Orders.CreateOrderAsync(new CreateOrderRequest("finance@acme.io", "HIGH-VALUE-APPLIANCE", 1), "tenant-a", "idem-decline", "corr-2", CancellationToken.None);
        Assert.Equal(202, res.StatusCode);

        await DrainOutboxAsync(c.OrdersDb, c.OrdersDb.OutboxMessages, c.Bus, CancellationToken.None);
        await DrainOutboxAsync(c.InvDb, c.InvDb.OutboxMessages, c.Bus, CancellationToken.None);
        await DrainOutboxAsync(c.PayDb, c.PayDb.OutboxMessages, c.Bus, CancellationToken.None);

        var finalOrder = await c.Orders.GetByIdAsync(res.Order!.Id, "tenant-a", CancellationToken.None);
        Assert.Equal("Rejected", finalOrder!.Status);

        var stock = await c.Inv.GetBySkuAsync("HIGH-VALUE-APPLIANCE", CancellationToken.None);
        Assert.Equal(5, stock!.AvailableQuantity);
        Assert.Equal(0, stock.ReservedQuantity);
        Assert.Equal("order-payment-declined", c.Sink.Sent[0].Template);
    }

    [Fact]
    public async Task InsufficientStock_RejectsOrderWithoutChargingPayment()
    {
        var c = await BuildClusterAsync();
        using var _ = c.Cleanup;

        var res = await c.Orders.CreateOrderAsync(new CreateOrderRequest("ops@acme.io", "CLOUD-GATEWAY-PRO", 99), "tenant-a", "idem-oos", "corr-3", CancellationToken.None);
        await DrainOutboxAsync(c.OrdersDb, c.OrdersDb.OutboxMessages, c.Bus, CancellationToken.None);
        await DrainOutboxAsync(c.InvDb, c.InvDb.OutboxMessages, c.Bus, CancellationToken.None);

        var finalOrder = await c.Orders.GetByIdAsync(res.Order!.Id, "tenant-a", CancellationToken.None);
        Assert.Equal("Rejected", finalOrder!.Status);
        Assert.Null(await c.Pay.GetByOrderIdAsync(res.Order.Id, CancellationToken.None));
        Assert.Equal("order-out-of-stock", c.Sink.Sent[0].Template);
    }

    [Fact]
    public async Task IdempotencyKey_ReplaysCachedResponseAndRejectsHashMismatch()
    {
        var c = await BuildClusterAsync();
        using var _ = c.Cleanup;

        var first = await c.Orders.CreateOrderAsync(new CreateOrderRequest("a@acme.io", "CLOUD-GATEWAY-PRO", 1), "tenant-a", "same-key", "c1", CancellationToken.None);
        var replay = await c.Orders.CreateOrderAsync(new CreateOrderRequest("a@acme.io", "CLOUD-GATEWAY-PRO", 1), "tenant-a", "same-key", "c2", CancellationToken.None);
        var conflict = await c.Orders.CreateOrderAsync(new CreateOrderRequest("a@acme.io", "CLOUD-GATEWAY-PRO", 3), "tenant-a", "same-key", "c3", CancellationToken.None);

        Assert.True(replay.Replayed);
        Assert.Equal(first.Order!.Id, replay.Order!.Id);
        Assert.Equal(409, conflict.StatusCode);
        Assert.Single(await c.OrdersDb.Orders.ToListAsync());
    }

    [Fact]
    public async Task IdempotentConsumer_DuplicateEventDeliveryDoesNotDoubleReserveStock()
    {
        var c = await BuildClusterAsync();
        using var _ = c.Cleanup;

        var evt = new OrderSubmittedEvent
        {
            OrderId = Guid.CreateVersion7(),
            TenantId = "tenant-a",
            CustomerEmail = "dup@acme.io",
            Sku = "CLOUD-GATEWAY-PRO",
            Quantity = 2,
            UnitPrice = 149m,
            PriceVersion = 1,
            TotalAmount = 298m,
            CorrelationId = "dup-corr"
        };
        var env = new MessageEnvelope(evt.EventType, System.Text.Json.JsonSerializer.Serialize(evt, JsonDefaults.Options), evt.CorrelationId, null);

        await c.Inv.HandleEventAsync(env, CancellationToken.None);
        await c.Inv.HandleEventAsync(env, CancellationToken.None);

        var stock = await c.Inv.GetBySkuAsync("CLOUD-GATEWAY-PRO", CancellationToken.None);
        Assert.Equal(8, stock!.AvailableQuantity);
        Assert.Equal(2, stock.ReservedQuantity);
    }

    [Fact]
    public async Task OutOfOrderPaymentFailed_WritesTombstoneAndBlocksLateReservation()
    {
        var c = await BuildClusterAsync();
        using var _ = c.Cleanup;

        var orderId = Guid.CreateVersion7();
        var fail = new PaymentFailedEvent
        {
            OrderId = orderId,
            TenantId = "tenant-a",
            CustomerEmail = "race@acme.io",
            Sku = "CLOUD-GATEWAY-PRO",
            Quantity = 3,
            Reason = "Declined before reservation arrived",
            CorrelationId = "ooo-1"
        };
        var submit = new OrderSubmittedEvent
        {
            OrderId = orderId,
            TenantId = "tenant-a",
            CustomerEmail = "race@acme.io",
            Sku = "CLOUD-GATEWAY-PRO",
            Quantity = 3,
            UnitPrice = 149m,
            PriceVersion = 1,
            TotalAmount = 447m,
            CorrelationId = "ooo-1"
        };

        await c.Inv.HandleEventAsync(new MessageEnvelope(fail.EventType, System.Text.Json.JsonSerializer.Serialize(fail, JsonDefaults.Options), "ooo-1", null), CancellationToken.None);
        await c.Inv.HandleEventAsync(new MessageEnvelope(submit.EventType, System.Text.Json.JsonSerializer.Serialize(submit, JsonDefaults.Options), "ooo-1", null), CancellationToken.None);

        var stock = await c.Inv.GetBySkuAsync("CLOUD-GATEWAY-PRO", CancellationToken.None);
        Assert.Equal(10, stock!.AvailableQuantity);
        Assert.Equal(0, stock.ReservedQuantity);
    }

    [Fact]
    public async Task PriceVersionDrift_RejectsReservationWhenConfigured()
    {
        var c = await BuildClusterAsync(rejectOnPriceChange: true);
        using var _ = c.Cleanup;

        var res = await c.Orders.CreateOrderAsync(new CreateOrderRequest("buyer@acme.io", "CLOUD-GATEWAY-PRO", 1), "tenant-a", "price-drift-1", "pd-1", CancellationToken.None);
        // Simulate catalog price bump before async Inventory consumer runs
        await c.Inv.UpsertItemAsync(new UpsertInventoryRequest("CLOUD-GATEWAY-PRO", "Cloud Gateway License", 199m, 10), CancellationToken.None);

        await DrainOutboxAsync(c.OrdersDb, c.OrdersDb.OutboxMessages, c.Bus, CancellationToken.None);
        await DrainOutboxAsync(c.InvDb, c.InvDb.OutboxMessages, c.Bus, CancellationToken.None);

        var finalOrder = await c.Orders.GetByIdAsync(res.Order!.Id, "tenant-a", CancellationToken.None);
        Assert.Equal("Rejected", finalOrder!.Status);
        Assert.Contains("Price changed", finalOrder.FailureReason);
    }

    [Fact]
    public async Task MissingTenantId_ReturnsUnauthorized()
    {
        var c = await BuildClusterAsync();
        using var _ = c.Cleanup;

        var res = await c.Orders.CreateOrderAsync(new CreateOrderRequest("no-tenant@acme.io", "CLOUD-GATEWAY-PRO", 1), "", "no-t-1", "nt-1", CancellationToken.None);
        Assert.Equal(401, res.StatusCode);
    }

    [Fact]
    public async Task KeysetPagination_ReturnsStableNonOverlappingPages()
    {
        var c = await BuildClusterAsync();
        using var _ = c.Cleanup;

        for (var i = 0; i < 5; i++)
        {
            await c.Orders.CreateOrderAsync(new CreateOrderRequest($"u{i}@acme.io", "CLOUD-GATEWAY-PRO", 1), "tenant-a", $"page-{i}", $"c-{i}", CancellationToken.None);
        }

        var page1 = await c.Orders.ListAsync("tenant-a", null, 2, CancellationToken.None);
        Assert.Equal(2, page1.Items.Count);
        Assert.True(page1.HasMore);
        Assert.NotNull(page1.NextCursor);

        var page2 = await c.Orders.ListAsync("tenant-a", Guid.Parse(page1.NextCursor!), 2, CancellationToken.None);
        Assert.Equal(2, page2.Items.Count);
        Assert.True(page2.HasMore);

        var page3 = await c.Orders.ListAsync("tenant-a", Guid.Parse(page2.NextCursor!), 2, CancellationToken.None);
        Assert.Single(page3.Items);
        Assert.False(page3.HasMore);

        var allIds = page1.Items.Concat(page2.Items).Concat(page3.Items).Select(x => x.Id).Distinct().Count();
        Assert.Equal(5, allIds);
    }
}
