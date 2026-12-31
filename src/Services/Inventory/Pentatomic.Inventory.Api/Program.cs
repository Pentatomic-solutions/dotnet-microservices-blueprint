using Pentatomic.BuildingBlocks.Observability;
using Pentatomic.Inventory.Api;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddPentatomicServiceDefaults(builder.Configuration, "pentatomic-inventory-api");
builder.Services.ConfigureMicroserviceDb<InventoryDbContext>(builder.Configuration, "inventory.db");
builder.Services.AddScoped<InventoryService>();
builder.Services.AddHostedService<InventoryOutboxWorker>();
builder.Services.AddHostedService<InventoryConsumerWorker>();

var app = builder.Build();
app.UseExceptionHandler();

using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<InventoryDbContext>();
    await db.Database.EnsureCreatedAsync();
    if (!db.Items.Any())
    {
        db.Items.AddRange(
            new InventoryItem { Sku = "CLOUD-GATEWAY-PRO", Name = "Cloud Gateway License", UnitPrice = 149.00m, AvailableQuantity = 50 },
            new InventoryItem { Sku = "OBS-PACK-ENT", Name = "Observability Suite Pack", UnitPrice = 299.00m, AvailableQuantity = 25 },
            new InventoryItem { Sku = "HIGH-VALUE-APPLIANCE", Name = "Enterprise Compute Node", UnitPrice = 12000.00m, AvailableQuantity = 5 }
        );
        await db.SaveChangesAsync();
    }
}

app.MapPentatomicHealthEndpoints();
app.MapGet("/api/inventory/items", async (InventoryService svc, CancellationToken ct) => Results.Ok(await svc.ListAsync(ct)));
app.MapGet("/api/inventory/items/{sku}", async (string sku, InventoryService svc, CancellationToken ct) =>
{
    var item = await svc.GetBySkuAsync(sku, ct);
    return item is null ? Results.NotFound() : Results.Ok(item);
});
app.MapPost("/api/inventory/items", async (UpsertInventoryRequest req, InventoryService svc, CancellationToken ct) =>
{
    if (string.IsNullOrWhiteSpace(req.Sku) || req.UnitPrice < 0 || req.AvailableQuantity < 0)
        return Results.Problem("Invalid SKU, price, or quantity.", statusCode: StatusCodes.Status400BadRequest);
    var saved = await svc.UpsertItemAsync(req, ct);
    return Results.Ok(saved);
});

app.Run();
