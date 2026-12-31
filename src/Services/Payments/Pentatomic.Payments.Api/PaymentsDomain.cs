using Microsoft.EntityFrameworkCore;
using Pentatomic.BuildingBlocks.Persistence;

namespace Pentatomic.Payments.Api;

public enum PaymentStatus
{
    Authorized = 0,
    Declined = 1
}

public sealed class Payment
{
    public Guid Id { get; set; } = Guid.CreateVersion7();
    public Guid OrderId { get; set; }
    public string TenantId { get; set; } = string.Empty;
    public decimal Amount { get; set; }
    public PaymentStatus Status { get; set; }
    public string? DeclineReason { get; set; }
    public DateTimeOffset ProcessedAtUtc { get; set; } = DateTimeOffset.UtcNow;
}

public sealed record PaymentResponse(Guid Id, Guid OrderId, decimal Amount, string Status, string? DeclineReason, DateTimeOffset ProcessedAtUtc);

public sealed class PaymentsOptions
{
    public const string SectionName = "Payments";
    public decimal MaxAutoApproveAmount { get; set; } = 5000.00m;
}

public sealed class PaymentsDbContext(DbContextOptions<PaymentsDbContext> options) : DbContext(options)
{
    public DbSet<Payment> Payments => Set<Payment>();
    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();
    public DbSet<ProcessedMessage> ProcessedMessages => Set<ProcessedMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.ConfigureReliabilityTables();
        modelBuilder.Entity<Payment>(b =>
        {
            b.HasKey(x => x.Id);
            b.HasIndex(x => x.OrderId).IsUnique();
            b.Property(x => x.Amount).HasPrecision(18, 2);
            b.Property(x => x.TenantId).HasMaxLength(64).IsRequired();
        });
    }
}
