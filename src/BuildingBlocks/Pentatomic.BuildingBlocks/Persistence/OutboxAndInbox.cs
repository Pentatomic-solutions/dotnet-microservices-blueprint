using System.Text.Json;
using Microsoft.EntityFrameworkCore;

namespace Pentatomic.BuildingBlocks.Persistence;

public sealed class OutboxMessage
{
    public Guid Id { get; set; } = Guid.CreateVersion7();
    public string EventType { get; set; } = string.Empty;
    public string PayloadJson { get; set; } = string.Empty;
    public string CorrelationId { get; set; } = string.Empty;
    public string? TraceParent { get; set; }
    public DateTimeOffset CreatedAtUtc { get; set; } = DateTimeOffset.UtcNow;
    public DateTimeOffset? PublishedAtUtc { get; set; }
    public int Attempts { get; set; }
    public string? LastError { get; set; }

    public static OutboxMessage FromEvent<T>(T evt, string eventType, string correlationId, string? traceParent)
    {
        return new OutboxMessage
        {
            Id = Guid.CreateVersion7(),
            EventType = eventType,
            PayloadJson = JsonSerializer.Serialize(evt, JsonDefaults.Options),
            CorrelationId = correlationId,
            TraceParent = traceParent,
            CreatedAtUtc = DateTimeOffset.UtcNow
        };
    }
}

public sealed class ProcessedMessage
{
    public Guid EventId { get; set; }
    public string ConsumerName { get; set; } = string.Empty;
    public DateTimeOffset ProcessedAtUtc { get; set; } = DateTimeOffset.UtcNow;
}

public sealed class IdempotencyRecord
{
    public string Key { get; set; } = string.Empty;
    public string TenantId { get; set; } = string.Empty;
    public string RequestHashSha256 { get; set; } = string.Empty;
    public int StatusCode { get; set; }
    public string ResponseJson { get; set; } = string.Empty;
    public DateTimeOffset CreatedAtUtc { get; set; } = DateTimeOffset.UtcNow;
}

public static class JsonDefaults
{
    public static readonly JsonSerializerOptions Options = new(JsonSerializerDefaults.Web)
    {
        WriteIndented = false
    };
}

public static class ReliabilityModelExtensions
{
    public static void ConfigureReliabilityTables(this ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<OutboxMessage>(b =>
        {
            b.HasKey(x => x.Id);
            b.Property(x => x.EventType).HasMaxLength(128).IsRequired();
            b.Property(x => x.CorrelationId).HasMaxLength(128);
            b.Property(x => x.TraceParent).HasMaxLength(256);
            // Partial index keeps the hot unpublished polling set tiny on PostgreSQL and SQLite
            b.HasIndex(x => x.Id).HasFilter("\"PublishedAtUtc\" IS NULL");
        });

        modelBuilder.Entity<ProcessedMessage>(b =>
        {
            b.HasKey(x => new { x.EventId, x.ConsumerName });
            b.Property(x => x.ConsumerName).HasMaxLength(128).IsRequired();
        });

        modelBuilder.Entity<IdempotencyRecord>(b =>
        {
            b.HasKey(x => new { x.TenantId, x.Key });
            b.Property(x => x.Key).HasMaxLength(128).IsRequired();
            b.Property(x => x.TenantId).HasMaxLength(64).IsRequired();
            b.Property(x => x.RequestHashSha256).HasMaxLength(64).IsRequired();
        });
    }
}
