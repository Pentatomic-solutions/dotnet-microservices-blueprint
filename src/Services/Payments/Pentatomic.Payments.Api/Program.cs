using Pentatomic.BuildingBlocks.Observability;
using Pentatomic.Payments.Api;

var builder = WebApplication.CreateBuilder(args);

builder.Services.Configure<PaymentsOptions>(builder.Configuration.GetSection(PaymentsOptions.SectionName));
builder.Services.AddPentatomicServiceDefaults(builder.Configuration, "pentatomic-payments-api");
builder.Services.ConfigureMicroserviceDb<PaymentsDbContext>(builder.Configuration, "payments.db");
builder.Services.AddScoped<PaymentsService>();
builder.Services.AddHostedService<PaymentsOutboxWorker>();
builder.Services.AddHostedService<PaymentsConsumerWorker>();

var app = builder.Build();
app.UseExceptionHandler();

using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<PaymentsDbContext>();
    await db.Database.EnsureCreatedAsync();
}

app.MapPentatomicHealthEndpoints();
app.MapGet("/api/payments/orders/{orderId:guid}", async (Guid orderId, PaymentsService svc, CancellationToken ct) =>
{
    var payment = await svc.GetByOrderIdAsync(orderId, ct);
    return payment is null ? Results.NotFound() : Results.Ok(payment);
});

app.Run();
