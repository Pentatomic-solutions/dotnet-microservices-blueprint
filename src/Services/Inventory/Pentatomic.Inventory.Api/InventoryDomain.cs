using Microsoft.EntityFrameworkCore;
using Pentatomic.BuildingBlocks.Persistence;

namespace Pentatomic.Inventory.Api;

public sealed class InventoryItem
{
    public string Sku { get; set; } = string.Empty;
    public string Name { get; set; } = string.Empty;
    public decimal UnitPrice { get; set; }
    public int PriceVersion { get; set; } = 1;
    public int AvailableQuantity { get; set; }
    public int ReservedQuantity { get; set; }
    public int RowVersion { get; set; } = 1;
}

public sealed class StockReservation
{
    public Guid Id { get; set; } = Guid.CreateVersion7();
    public Guid OrderId { get; set; }
    public string Sku { get; set; } = string.Empty;
    public int Quantity { get; set; }
    public bool Released { get; set; }
    public DateTimeOffset CreatedAtUtc { get; set; } = DateTimeOffset.UtcNow;
}

public sealed class InventoryOptions
{
    public const string SectionName = "Inventory";
    // When true, rejects async reservations whose PriceVersion no longer matches the current catalog price
    public bool RejectOnPriceChange { get; set; } = false;
}

public sealed record UpsertInventoryRequest(string Sku, string Name, decimal UnitPrice, int AvailableQuantity);
public sealed record InventoryItemResponse(string Sku, string Name, decimal UnitPrice, int PriceVersion, int AvailableQuantity, int ReservedQuantity);

public sealed class InventoryDbContext(DbContextOptions<InventoryDbContext> options) : DbContext(options)
{
    public DbSet<InventoryItem> Items => Set<InventoryItem>();
    public DbSet<StockReservation> Reservations => Set<StockReservation>();
    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();
    public DbSet<ProcessedMessage> ProcessedMessages => Set<ProcessedMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.ConfigureReliabilityTables();
        modelBuilder.Entity<InventoryItem>(b =>
        {
            b.HasKey(x => x.Sku);
            b.Property(x => x.Sku).HasMaxLength(64);
            b.Property(x => x.Name).HasMaxLength(200).IsRequired();
            b.Property(x => x.UnitPrice).HasPrecision(18, 2);
            b.Property(x => x.RowVersion).IsConcurrencyToken();
        });
        modelBuilder.Entity<StockReservation>(b =>
        {
            b.HasKey(x => x.Id);
            b.HasIndex(x => x.OrderId).IsUnique();
            b.Property(x => x.Sku).HasMaxLength(64).IsRequired();
        });
    }
}
