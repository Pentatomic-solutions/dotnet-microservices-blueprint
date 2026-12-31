using System.Threading.RateLimiting;
using Microsoft.AspNetCore.RateLimiting;
using Pentatomic.BuildingBlocks.Observability;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddPentatomicServiceDefaults(builder.Configuration, "pentatomic-gateway");
builder.Services.AddReverseProxy().LoadFromConfig(builder.Configuration.GetSection("ReverseProxy"));

builder.Services.AddRateLimiter(options =>
{
    options.RejectionStatusCode = StatusCodes.Status429TooManyRequests;
    options.AddFixedWindowLimiter("edge", opt =>
    {
        opt.Window = TimeSpan.FromSeconds(10);
        opt.PermitLimit = 100;
        opt.QueueLimit = 0;
        opt.QueueProcessingOrder = QueueProcessingOrder.OldestFirst;
    });
});

var app = builder.Build();
app.UseExceptionHandler();
app.UseRateLimiter();

app.Use(async (ctx, next) =>
{
    var correlationId = ctx.Request.Headers.TryGetValue("X-Correlation-Id", out var existing) && !string.IsNullOrWhiteSpace(existing)
        ? existing.ToString()
        : Guid.CreateVersion7().ToString("N");
    ctx.Request.Headers["X-Correlation-Id"] = correlationId;
    ctx.Response.Headers["X-Correlation-Id"] = correlationId;
    await next();
});

app.MapPentatomicHealthEndpoints();
app.MapReverseProxy().RequireRateLimiting("edge");

app.Run();
