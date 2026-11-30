using Pernix.OutboxRelay.Host.Configuration;
using Pernix.OutboxRelay.Host.Logging;
using Pernix.OutboxRelay.Host.Telemetry;
using Pernix.OutboxRelay.Credentials.Google;
using Pernix.OutboxRelay.Destination.Http;
using Pernix.OutboxRelay.Destination.Kafka;
using Pernix.OutboxRelay.Hosting;
using Pernix.OutboxRelay.Outbox.PostgreSql;

using var bootstrapLoggerFactory = LoggingRegistration.CreateBootstrapLoggerFactory();
var bootstrapLogger = bootstrapLoggerFactory.CreateLogger("Pernix.OutboxRelay.Host");

try
{
    var builder = WebApplication.CreateBuilder(args);

    var identity = RelayIdentity.From(builder.Configuration);

    builder.Services.Configure<HostOptions>(builder.Configuration.GetSection("HostOptions"));
    builder.AddRelayLogging();
    builder.AddOutboxRelay().AddPostgreSqlOutbox().AddKafkaDestination().AddHttpDestination().AddGoogleCredentials();
    builder.AddRelayTelemetry(identity);

    var app = builder.Build();
    app.MapOutboxRelayHealth();

    app.Logger.RelayStarting(
        identity.ServiceName,
        identity.Version,
        identity.Commit,
        identity.EnvironmentName,
        identity.ComponentName);

    await app.RunAsync();
    return 0;
}
// WebApplicationFactory stops the host with HostAbortedException. It must pass through.
catch (Exception ex) when (ex is not HostAbortedException)
{
    bootstrapLogger.StartupFailed(ex);
    return 1;
}

public partial class Program;
