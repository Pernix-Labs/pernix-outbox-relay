using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;

namespace Pernix.OutboxRelay.Credentials.Google;

public sealed class GoogleCloudSqlTokenProviderFactory : ITokenProviderFactory
{
    public const string KindName = "GoogleCloudSql";

    private readonly ILoggerFactory loggerFactory;
    private readonly TimeProvider time;

    public GoogleCloudSqlTokenProviderFactory(ILoggerFactory loggerFactory, TimeProvider time)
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
        var options = RelayOptionsBinder.BindSection<GoogleCloudSqlOptions>(settings, path, failures);
        GoogleOptionsValidation.Validate(options.Principal, options.Scopes, path, failures);
        return failures;
    }

    public ITokenProvider Create(string name, IConfigurationSection settings)
    {
        ArgumentNullException.ThrowIfNull(name);
        ArgumentNullException.ThrowIfNull(settings);

        var options = RelayOptionsBinder.BindSection<GoogleCloudSqlOptions>(settings, string.Empty, new List<string>());
        var logger = loggerFactory.CreateLogger("Pernix.OutboxRelay.Credentials.Google");

        // Cloud SQL refuses self-signed JWTs, so key-file ADC must exchange its key for an OAuth access token.
        var source = new ApplicationDefaultAccessTokenSource(
            options.Scopes, [GoogleCloudSqlOptions.DefaultScope], resolveAccountEmail: options.Principal is null, requireOAuthAccessToken: true, time, logger);
        return new GoogleCloudSqlTokenProvider(name, options.Principal, source, logger);
    }
}
