using System.Text.RegularExpressions;
using System.Threading.RateLimiting;
using Pentatomic.BuildingBlocks.Observability;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddPentatomicServiceDefaults(builder.Configuration, "pentatomic-gateway");
builder.Services.AddReverseProxy().LoadFromConfig(builder.Configuration.GetSection("ReverseProxy"));

builder.Services.AddRateLimiter(options =>
{
    options.RejectionStatusCode = StatusCodes.Status429TooManyRequests;
    // Partition by authenticated tenant claim (or client IP) so one noisy tenant cannot exhaust global quota
    options.GlobalLimiter = PartitionedRateLimiter.Create<HttpContext, string>(ctx =>
    {
        var tenantClaim = ctx.User.FindFirst("tenant_id")?.Value;
        var partitionKey = !string.IsNullOrWhiteSpace(tenantClaim)
            ? $"tenant:{tenantClaim}"
            : $"ip:{ctx.Connection.RemoteIpAddress?.ToString() ?? "unknown"}";

        return RateLimitPartition.GetFixedWindowLimiter(partitionKey, _ => new FixedWindowRateLimiterOptions
        {
            Window = TimeSpan.FromSeconds(10),
            PermitLimit = 100,
            QueueLimit = 0,
            QueueProcessingOrder = QueueProcessingOrder.OldestFirst
        });
    });
});

var app = builder.Build();
app.UseExceptionHandler();

var allowLocalTenantHeader = builder.Configuration.GetValue<bool>("Gateway:AllowTenantHeaderForLocalDev");
var correlationIdRegex = new Regex("^[A-Za-z0-9._-]{1,64}$", RegexOptions.Compiled);

app.Use(async (ctx, next) =>
{
    // 1. Validate inbound X-Correlation-Id strictly (allowlist + max length); regenerate on invalid input
    var rawCorrelation = ctx.Request.Headers.TryGetValue("X-Correlation-Id", out var existing)
        ? existing.ToString().Trim()
        : string.Empty;
    var correlationId = correlationIdRegex.IsMatch(rawCorrelation)
        ? rawCorrelation
        : Guid.CreateVersion7().ToString("N");
    ctx.Request.Headers["X-Correlation-Id"] = correlationId;
    ctx.Response.Headers["X-Correlation-Id"] = correlationId;

    // 2. Zero-trust tenant boundary: never trust client-supplied X-Tenant-Id in production
    var verifiedTenant = ctx.User.FindFirst("tenant_id")?.Value;
    if (!string.IsNullOrWhiteSpace(verifiedTenant))
    {
        ctx.Request.Headers["X-Tenant-Id"] = verifiedTenant;
    }
    else if (!allowLocalTenantHeader)
    {
        ctx.Request.Headers.Remove("X-Tenant-Id");
    }

    await next();
});

app.UseRateLimiter();
app.MapPentatomicHealthEndpoints();
app.MapReverseProxy();

app.Run();
