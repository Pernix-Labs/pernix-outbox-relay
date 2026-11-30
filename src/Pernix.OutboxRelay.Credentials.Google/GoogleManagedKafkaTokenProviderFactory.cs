using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;

namespace Pernix.OutboxRelay.Credentials.Google;

public sealed class GoogleManagedKafkaTokenProviderFactory : ITokenProviderFactory
{
    public const string KindName = "GoogleManagedKafka";

    private readonly ILoggerFactory loggerFactory;
    private readonly TimeProvider time;

    public GoogleManagedKafkaTokenProviderFactory(ILoggerFactory loggerFactory, TimeProvider time)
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
        var options = RelayOptionsBinder.BindSection<GoogleManagedKafkaOptions>(settings, path, failures);
        if (options.Principal is not null && string.IsNullOrWhiteSpace(options.Principal))
        {
            failures.Add($"{path}.{nameof(GoogleManagedKafkaOptions.Principal)}: must not be empty");
        }

        if (options.Scopes is { } scopes)
        {
            for (var i = 0; i < scopes.Length; i++)
            {
                if (!Uri.TryCreate(scopes[i], UriKind.Absolute, out var scope) || scope.Scheme != Uri.UriSchemeHttps)
                {
                    failures.Add($"{path}.{nameof(GoogleManagedKafkaOptions.Scopes)}[{i}]: must be an absolute https URI");
                }
            }
        }

        return failures;
    }

    public ITokenProvider Create(string name, IConfigurationSection settings)
    {
        ArgumentNullException.ThrowIfNull(name);
        ArgumentNullException.ThrowIfNull(settings);

        var options = RelayOptionsBinder.BindSection<GoogleManagedKafkaOptions>(settings, string.Empty, new List<string>());
        var logger = loggerFactory.CreateLogger("Pernix.OutboxRelay.Credentials.Google");
        var source = new ApplicationDefaultAccessTokenSource(options.Scopes, resolveAccountEmail: options.Principal is null, time, logger);
        return new GoogleManagedKafkaTokenProvider(name, options.Principal, source, time, logger);
    }
}
