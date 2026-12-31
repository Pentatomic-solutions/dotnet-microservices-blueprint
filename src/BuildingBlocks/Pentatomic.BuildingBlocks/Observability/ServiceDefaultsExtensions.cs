using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;
using Pentatomic.BuildingBlocks.Messaging;

namespace Pentatomic.BuildingBlocks.Observability;

public static class ServiceDefaultsExtensions
{
    public static IServiceCollection AddPentatomicServiceDefaults(this IServiceCollection services, IConfiguration config, string serviceName)
    {
        services.AddProblemDetails();
        services.AddHealthChecks();

        services.Configure<RabbitMqOptions>(config.GetSection(RabbitMqOptions.SectionName));
        var rabbitOpts = config.GetSection(RabbitMqOptions.SectionName).Get<RabbitMqOptions>() ?? new RabbitMqOptions();
        if (rabbitOpts.Enabled)
        {
            services.AddSingleton<IMessageBus, RabbitMqMessageBus>();
        }
        else
        {
            services.AddSingleton<IMessageBus, InMemoryMessageBus>();
        }

        var otlpEndpoint = config["OpenTelemetry:OtlpEndpoint"];
        services.AddOpenTelemetry()
            .ConfigureResource(r => r.AddService(serviceName))
            .WithTracing(t =>
            {
                t.AddAspNetCoreInstrumentation()
                 .AddHttpClientInstrumentation()
                 .AddSource(serviceName)
                 .AddSource("pentatomic.messaging");
                if (!string.IsNullOrWhiteSpace(otlpEndpoint))
                {
                    t.AddOtlpExporter(o => o.Endpoint = new Uri(otlpEndpoint));
                }
            })
            .WithMetrics(m =>
            {
                m.AddAspNetCoreInstrumentation()
                 .AddHttpClientInstrumentation();
                if (!string.IsNullOrWhiteSpace(otlpEndpoint))
                {
                    m.AddOtlpExporter(o => o.Endpoint = new Uri(otlpEndpoint));
                }
            });

        return services;
    }

    public static void ConfigureMicroserviceDb<TContext>(this IServiceCollection services, IConfiguration config, string sqliteFileName)
        where TContext : DbContext
    {
        var connStr = config.GetConnectionString("DefaultConnection");
        if (!string.IsNullOrWhiteSpace(connStr) && connStr.Contains("Host=", StringComparison.OrdinalIgnoreCase))
        {
            services.AddDbContext<TContext>(o => o.UseNpgsql(connStr));
        }
        else
        {
            var effective = string.IsNullOrWhiteSpace(connStr) ? $"Data Source={sqliteFileName}" : connStr;
            services.AddDbContext<TContext>(o => o.UseSqlite(effective));
        }
    }

    public static WebApplication MapPentatomicHealthEndpoints(this WebApplication app)
    {
        app.MapHealthChecks("/health/live");
        app.MapHealthChecks("/health/ready");
        app.MapGet("/health", () => Results.Ok(new { status = "healthy", utc = DateTimeOffset.UtcNow }));
        return app;
    }
}
