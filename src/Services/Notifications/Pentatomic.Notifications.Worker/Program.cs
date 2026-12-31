using Pentatomic.BuildingBlocks.Observability;
using Pentatomic.Notifications.Worker;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddPentatomicServiceDefaults(builder.Configuration, "pentatomic-notifications-worker");
builder.Services.AddSingleton<INotificationSink, LoggingNotificationSink>();
builder.Services.AddSingleton<NotificationsEventHandler>();
builder.Services.AddHostedService<NotificationsConsumerWorker>();

var host = builder.Build();
host.Run();
