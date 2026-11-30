using Google.Apis.Auth.OAuth2;
using Google.Apis.Auth.OAuth2.Responses;
using Microsoft.Extensions.Logging;

namespace Pernix.OutboxRelay.Credentials.Google;

internal sealed class ApplicationDefaultAccessTokenSource : IGoogleAccessTokenSource, IDisposable
{
    internal static readonly TimeSpan FallbackLifetime = TimeSpan.FromMinutes(5);

    private readonly string[] scopes;
    private readonly bool resolveAccountEmail;
    private readonly TimeProvider time;
    private readonly ILogger logger;
    private readonly Func<CancellationToken, Task<GoogleCredential>> credentialFactory;
    private readonly Uri metadataEmailUrl;
    private readonly HttpClient metadata;
    private GoogleCredential? credential;
    private string? computeEmail;
    private int expiryFallbackLogged;

    public ApplicationDefaultAccessTokenSource(IReadOnlyList<string>? scopes, bool resolveAccountEmail, TimeProvider time, ILogger logger)
        : this(scopes, resolveAccountEmail, time, logger, GoogleCredential.GetApplicationDefaultAsync,
            MetadataEmailUrl(Environment.GetEnvironmentVariable("GCE_METADATA_HOST")))
    {
    }

    internal static Uri MetadataEmailUrl(string? metadataHost) =>
        new($"http://{(string.IsNullOrWhiteSpace(metadataHost) ? "metadata.google.internal" : metadataHost.Trim())}/computeMetadata/v1/instance/service-accounts/default/email");

    // Test seam: ADC detection caches process-wide and may find a developer's gcloud file, so tests pass the credential directly.
    internal ApplicationDefaultAccessTokenSource(
        IReadOnlyList<string>? scopes,
        bool resolveAccountEmail,
        TimeProvider time,
        ILogger logger,
        Func<CancellationToken, Task<GoogleCredential>> credentialFactory,
        Uri metadataEmailUrl)
    {
        this.scopes = scopes is { Count: > 0 } ? [.. scopes] : [GoogleManagedKafkaOptions.DefaultScope];
        this.resolveAccountEmail = resolveAccountEmail;
        this.time = time ?? throw new ArgumentNullException(nameof(time));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        this.credentialFactory = credentialFactory ?? throw new ArgumentNullException(nameof(credentialFactory));
        this.metadataEmailUrl = metadataEmailUrl ?? throw new ArgumentNullException(nameof(metadataEmailUrl));
        metadata = new HttpClient { Timeout = TimeSpan.FromSeconds(10) };
    }

    public async ValueTask<GoogleAccessToken> GetAsync(CancellationToken cancellationToken)
    {
        credential ??= (await credentialFactory(cancellationToken).ConfigureAwait(false)).CreateScoped(scopes);
        var underlying = credential.UnderlyingCredential;
        var credentialType = underlying.GetType().Name;

        var accessToken = await ((ITokenAccess)credential).GetAccessTokenForRequestAsync(null, cancellationToken).ConfigureAwait(false);
        var expiresAt = ExpiryOf(underlying) ?? FallbackExpiry(credentialType);
        var email = resolveAccountEmail ? await AccountEmailAsync(underlying, cancellationToken).ConfigureAwait(false) : null;
        return new GoogleAccessToken(accessToken, expiresAt, email, credentialType);
    }

    public void Dispose() => metadata.Dispose();

    private static DateTimeOffset? ExpiryOf(ICredential underlying)
    {
        var token = underlying switch
        {
            ServiceCredential service => service.Token,
            UserCredential user => user.Token,
            _ => null,
        };
        return ExpiryOf(token);
    }

    private static DateTimeOffset? ExpiryOf(TokenResponse? token) =>
        token?.ExpiresInSeconds is { } seconds
            ? new DateTimeOffset(DateTime.SpecifyKind(token.IssuedUtc, DateTimeKind.Utc)).AddSeconds(seconds)
            : null;

    private DateTimeOffset FallbackExpiry(string credentialType)
    {
        if (Interlocked.Exchange(ref expiryFallbackLogged, 1) == 0)
        {
            logger.GoogleTokenExpiryUnknown(credentialType, FallbackLifetime);
        }

        return time.GetUtcNow() + FallbackLifetime;
    }

    private async ValueTask<string?> AccountEmailAsync(ICredential underlying, CancellationToken cancellationToken) =>
        underlying switch
        {
            ServiceAccountCredential account => account.Id,
            ImpersonatedCredential impersonated => impersonated.TargetPrincipal,
            ComputeCredential => computeEmail ??= await ComputeEmailAsync(cancellationToken).ConfigureAwait(false),
            _ => null,
        };

    private async Task<string> ComputeEmailAsync(CancellationToken cancellationToken)
    {
        using var request = new HttpRequestMessage(HttpMethod.Get, metadataEmailUrl);
        request.Headers.Add("Metadata-Flavor", "Google");
        using var response = await metadata.SendAsync(request, cancellationToken).ConfigureAwait(false);

        response.EnsureSuccessStatusCode();
        var email = (await response.Content.ReadAsStringAsync(cancellationToken).ConfigureAwait(false)).Trim();
        return email.Length > 0 ? email : throw new InvalidOperationException("Metadata server returned an empty service account email.");
    }
}
