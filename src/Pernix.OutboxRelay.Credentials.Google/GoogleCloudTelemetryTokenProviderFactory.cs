using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;

namespace Pernix.OutboxRelay.Credentials.Google;

public sealed class GoogleCloudTelemetryTokenProviderFactory : ITokenProviderFactory
{
    public const string KindName = "GoogleCloudTelemetry";

    private readonly ILoggerFactory loggerFactory;
    private readonly TimeProvider time;

    public GoogleCloudTelemetryTokenProviderFactory(ILoggerFactory loggerFactory, TimeProvider time)
    {
        this.loggerFactory = loggerFactory ?? throw new ArgumentNullException(nameof(loggerFactory));
        this.time = time ?? throw new ArgumentNullException(nameof(time));
    }

    public string Kind => KindName;

    public IReadOnlyList<string> Validate(IConfigurationSection settings, string path)
    {
        ArgumentNullException.ThrowIfNull(settings);
        ArgumentNullException.ThrowIfNull(path);

        var failures = new List<string>();
        var options = RelayOptionsBinder.BindSection<GoogleCloudTelemetryOptions>(settings, path, failures);
        GoogleOptionsValidation.Validate(null, options.Scopes, path, failures);
        return failures;
    }

    public ITokenProvider Create(string name, IConfigurationSection settings)
    {
        ArgumentNullException.ThrowIfNull(name);
        ArgumentNullException.ThrowIfNull(settings);

        var options = RelayOptionsBinder.BindSection<GoogleCloudTelemetryOptions>(settings, string.Empty, new List<string>());
        var logger = loggerFactory.CreateLogger("Pernix.OutboxRelay.Credentials.Google");

        // No Google doc confirms that telemetry.googleapis.com accepts self-signed JWTs, so key-file ADC exchanges its key for an OAuth access token.
        var source = new ApplicationDefaultAccessTokenSource(
            options.Scopes, GoogleCloudTelemetryOptions.DefaultScopes, resolveAccountEmail: true, requireOAuthAccessToken: true, time, logger,
            accountEmailBestEffort: true);
        return new GoogleCloudTelemetryTokenProvider(name, source, logger);
    }
}
