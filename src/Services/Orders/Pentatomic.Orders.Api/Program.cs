using Microsoft.AspNetCore.Mvc;
using Pentatomic.BuildingBlocks.Observability;
using Pentatomic.Orders.Api;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddPentatomicServiceDefaults(builder.Configuration, "pentatomic-orders-api");
builder.Services.ConfigureMicroserviceDb<OrdersDbContext>(builder.Configuration, "orders.db");

var inventoryBaseUrl = builder.Configuration["Services:InventoryBaseUrl"] ?? "http://localhost:5002";
builder.Services.AddHttpClient<IInventoryClient, HttpInventoryClient>(c =>
{
    c.BaseAddress = new Uri(inventoryBaseUrl);
    c.Timeout = TimeSpan.FromSeconds(5);
}).AddStandardResilienceHandler();

builder.Services.AddScoped<OrdersService>();
builder.Services.AddHostedService<OutboxPublisherWorker>();
builder.Services.AddHostedService<OrdersEventConsumerWorker>();

var app = builder.Build();
app.UseExceptionHandler();

using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
    await db.Database.EnsureCreatedAsync();
}

app.MapPentatomicHealthEndpoints();

app.MapPost("/api/orders", async (
    CreateOrderRequest request,
    HttpContext ctx,
    OrdersService service,
    CancellationToken ct) =>
{
    var tenantId = ctx.Request.Headers.TryGetValue("X-Tenant-Id", out var t) && !string.IsNullOrWhiteSpace(t) ? t.ToString() : "default";
    var idempotencyKey = ctx.Request.Headers.TryGetValue("Idempotency-Key", out var k) ? k.ToString() : string.Empty;
    var correlationId = ctx.Request.Headers.TryGetValue("X-Correlation-Id", out var c) && !string.IsNullOrWhiteSpace(c)
        ? c.ToString()
        : Guid.CreateVersion7().ToString("N");

    var result = await service.CreateOrderAsync(request, tenantId, idempotencyKey, correlationId, ct);
    if (result.Replayed) ctx.Response.Headers["X-Idempotency-Replayed"] = "true";

    if (result.Order is null)
    {
        return Results.Problem(
            title: "Order request rejected",
            detail: result.ErrorMessage,
            statusCode: result.StatusCode);
    }

    return result.StatusCode == StatusCodes.Status202Accepted
        ? Results.Accepted($"/api/orders/{result.Order.Id}", result.Order)
        : Results.Json(result.Order, statusCode: result.StatusCode);
});

app.MapGet("/api/orders/{id:guid}", async (Guid id, HttpContext ctx, OrdersService service, CancellationToken ct) =>
{
    var tenantId = ctx.Request.Headers.TryGetValue("X-Tenant-Id", out var t) && !string.IsNullOrWhiteSpace(t) ? t.ToString() : "default";
    var order = await service.GetByIdAsync(id, tenantId, ct);
    return order is null ? Results.NotFound() : Results.Ok(order);
});

app.MapGet("/api/orders", async ([FromQuery] Guid? cursor, [FromQuery] int limit, HttpContext ctx, OrdersService service, CancellationToken ct) =>
{
    var tenantId = ctx.Request.Headers.TryGetValue("X-Tenant-Id", out var t) && !string.IsNullOrWhiteSpace(t) ? t.ToString() : "default";
    var page = await service.ListAsync(tenantId, cursor, limit <= 0 ? 20 : limit, ct);
    return Results.Ok(page);
});

app.Run();
