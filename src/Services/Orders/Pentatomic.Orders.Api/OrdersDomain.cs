using Microsoft.EntityFrameworkCore;
using Pentatomic.BuildingBlocks.Persistence;

namespace Pentatomic.Orders.Api;

public enum OrderStatus
{
    Pending = 0,
    Confirmed = 1,
    Rejected = 2
}

public sealed class Order
{
    public Guid Id { get; set; } = Guid.CreateVersion7();
    public string TenantId { get; set; } = string.Empty;
    public string CustomerEmail { get; set; } = string.Empty;
    public string Sku { get; set; } = string.Empty;
    public int Quantity { get; set; }
    public decimal UnitPrice { get; set; }
    public int PriceVersion { get; set; } = 1;
    public decimal TotalAmount { get; set; }
    public OrderStatus Status { get; set; } = OrderStatus.Pending;
    public string? FailureReason { get; set; }
    public string CorrelationId { get; set; } = string.Empty;
    public DateTimeOffset CreatedAtUtc { get; set; } = DateTimeOffset.UtcNow;
    public DateTimeOffset UpdatedAtUtc { get; set; } = DateTimeOffset.UtcNow;
}

public sealed record CreateOrderRequest(string CustomerEmail, string Sku, int Quantity);

public sealed record OrderResponse(
    Guid Id,
    string CustomerEmail,
    string Sku,
    int Quantity,
    decimal UnitPrice,
    int PriceVersion,
    decimal TotalAmount,
    string Status,
    string? FailureReason,
    DateTimeOffset CreatedAtUtc);

public sealed record InventoryLookupResponse(string Sku, decimal UnitPrice, int PriceVersion, int AvailableQuantity);

public sealed class OrdersDbContext(DbContextOptions<OrdersDbContext> options) : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();
    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();
    public DbSet<ProcessedMessage> ProcessedMessages => Set<ProcessedMessage>();
    public DbSet<IdempotencyRecord> IdempotencyRecords => Set<IdempotencyRecord>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.ConfigureReliabilityTables();
        modelBuilder.Entity<Order>(b =>
        {
            b.HasKey(x => x.Id);
            b.Property(x => x.TenantId).HasMaxLength(64).IsRequired();
            b.Property(x => x.CustomerEmail).HasMaxLength(256).IsRequired();
            b.Property(x => x.Sku).HasMaxLength(64).IsRequired();
            b.Property(x => x.UnitPrice).HasPrecision(18, 2);
            b.Property(x => x.TotalAmount).HasPrecision(18, 2);
            b.HasIndex(x => new { x.TenantId, x.CreatedAtUtc, x.Id });
        });
    }
}
