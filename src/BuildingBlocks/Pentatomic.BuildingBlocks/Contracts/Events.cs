namespace Pentatomic.BuildingBlocks.Contracts;

public abstract record IntegrationEvent
{
    public Guid EventId { get; init; } = Guid.CreateVersion7();
    public string EventType { get; init; } = string.Empty;
    public DateTimeOffset OccurredAtUtc { get; init; } = DateTimeOffset.UtcNow;
    public string CorrelationId { get; init; } = string.Empty;
    public string? TraceParent { get; init; }
    public string TenantId { get; init; } = string.Empty;
}

public sealed record OrderSubmittedEvent : IntegrationEvent
{
    public Guid OrderId { get; init; }
    public string CustomerEmail { get; init; } = string.Empty;
    public string Sku { get; init; } = string.Empty;
    public int Quantity { get; init; }
    public decimal UnitPrice { get; init; }
    public int PriceVersion { get; init; } = 1;
    public decimal TotalAmount { get; init; }

    public OrderSubmittedEvent()
    {
        EventType = EventNames.OrderSubmitted;
    }
}

public sealed record StockReservedEvent : IntegrationEvent
{
    public Guid OrderId { get; init; }
    public Guid ReservationId { get; init; }
    public string CustomerEmail { get; init; } = string.Empty;
    public string Sku { get; init; } = string.Empty;
    public int Quantity { get; init; }
    public decimal TotalAmount { get; init; }

    public StockReservedEvent()
    {
        EventType = EventNames.StockReserved;
    }
}

public sealed record StockReservationFailedEvent : IntegrationEvent
{
    public Guid OrderId { get; init; }
    public string CustomerEmail { get; init; } = string.Empty;
    public string Sku { get; init; } = string.Empty;
    public string Reason { get; init; } = string.Empty;

    public StockReservationFailedEvent()
    {
        EventType = EventNames.StockReservationFailed;
    }
}

public sealed record PaymentAuthorizedEvent : IntegrationEvent
{
    public Guid OrderId { get; init; }
    public Guid PaymentId { get; init; }
    public string CustomerEmail { get; init; } = string.Empty;
    public decimal Amount { get; init; }

    public PaymentAuthorizedEvent()
    {
        EventType = EventNames.PaymentAuthorized;
    }
}

public sealed record PaymentFailedEvent : IntegrationEvent
{
    public Guid OrderId { get; init; }
    public string CustomerEmail { get; init; } = string.Empty;
    public string Sku { get; init; } = string.Empty;
    public int Quantity { get; init; }
    public string Reason { get; init; } = string.Empty;

    public PaymentFailedEvent()
    {
        EventType = EventNames.PaymentFailed;
    }
}

public static class EventNames
{
    public const string OrderSubmitted = "orders.submitted.v1";
    public const string StockReserved = "inventory.stock-reserved.v1";
    public const string StockReservationFailed = "inventory.stock-reservation-failed.v1";
    public const string PaymentAuthorized = "payments.authorized.v1";
    public const string PaymentFailed = "payments.failed.v1";
}
