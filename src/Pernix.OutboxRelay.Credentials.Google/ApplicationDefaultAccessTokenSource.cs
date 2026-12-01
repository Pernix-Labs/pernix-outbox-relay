using System.Buffers.Text;
using System.Text.Json;
using Google.Apis.Auth.OAuth2;
using Google.Apis.Auth.OAuth2.Responses;
using Microsoft.Extensions.Logging;

namespace Pernix.OutboxRelay.Credentials.Google;

internal sealed class ApplicationDefaultAccessTokenSource : IGoogleAccessTokenSource, IDisposable
{
    // Google.Apis.Auth 1.78.0 keeps returning a cached token until 60 s before its expiry. A fallback below that
    // can never outlive a token the library hands out, so it is safe for any credential whose expiry is unknown.
    internal static readonly TimeSpan FallbackLifetime = TimeSpan.FromSeconds(30);

    // Best-effort email lookup bound. Below the OTLP default HttpClient.Timeout (10 s) that also bounds the token wait.
    internal static readonly TimeSpan BestEffortEmailTimeout = TimeSpan.FromSeconds(2);

    private readonly string[] scopes;
    private readonly bool resolveAccountEmail;
    private readonly bool requireOAuthAccessToken;
    private readonly bool accountEmailBestEffort;
    private readonly TimeProvider time;
    private readonly ILogger logger;
    private readonly Func<CancellationToken, Task<GoogleCredential>> credentialFactory;
    private readonly Uri metadataEmailUrl;
    private readonly HttpClient metadata;
    private GoogleCredential? credential;
    private string? computeEmail;
    private bool accountEmailUnavailable;
    private int expiryFallbackLogged;

    public ApplicationDefaultAccessTokenSource(
        IReadOnlyList<string>? scopes,
        IReadOnlyList<string> defaultScopes,
        bool resolveAccountEmail,
        bool requireOAuthAccessToken,
        TimeProvider time,
        ILogger logger,
        bool accountEmailBestEffort = false)
        : this(scopes, defaultScopes, resolveAccountEmail, requireOAuthAccessToken, time, logger, GoogleCredential.GetApplicationDefaultAsync,
            MetadataEmailUrl(Environment.GetEnvironmentVariable("GCE_METADATA_HOST")), accountEmailBestEffort)
    {
    }

    internal static Uri MetadataEmailUrl(string? metadataHost) =>
        new($"http://{(string.IsNullOrWhiteSpace(metadataHost) ? "metadata.google.internal" : metadataHost.Trim())}/computeMetadata/v1/instance/service-accounts/default/email");

    // Test seam: ADC detection caches process-wide and may find a developer's gcloud file, so tests pass the credential directly.
    internal ApplicationDefaultAccessTokenSource(
        IReadOnlyList<string>? scopes,
        IReadOnlyList<string> defaultScopes,
        bool resolveAccountEmail,
        bool requireOAuthAccessToken,
        TimeProvider time,
        ILogger logger,
        Func<CancellationToken, Task<GoogleCredential>> credentialFactory,
        Uri metadataEmailUrl,
        bool accountEmailBestEffort = false)
    {
        ArgumentNullException.ThrowIfNull(defaultScopes);
        if (defaultScopes.Count == 0)
        {
            throw new ArgumentException("At least one default scope is required.", nameof(defaultScopes));
        }

        this.scopes = scopes is { Count: > 0 } ? [.. scopes] : [.. defaultScopes];
        this.resolveAccountEmail = resolveAccountEmail;
        this.requireOAuthAccessToken = requireOAuthAccessToken;
        this.accountEmailBestEffort = accountEmailBestEffort;
        this.time = time ?? throw new ArgumentNullException(nameof(time));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        this.credentialFactory = credentialFactory ?? throw new ArgumentNullException(nameof(credentialFactory));
        this.metadataEmailUrl = metadataEmailUrl ?? throw new ArgumentNullException(nameof(metadataEmailUrl));
        metadata = new HttpClient { Timeout = TimeSpan.FromSeconds(10) };
    }

    public async ValueTask<GoogleAccessToken> GetAsync(CancellationToken cancellationToken)
    {
        credential ??= Scoped(await credentialFactory(cancellationToken).ConfigureAwait(false));
        var underlying = credential.UnderlyingCredential;
        var credentialType = underlying.GetType().Name;

        var accessToken = await ((ITokenAccess)credential).GetAccessTokenForRequestAsync(null, cancellationToken).ConfigureAwait(false);
        var expiresAt = ExpiryOf(underlying, accessToken) ?? JwtExpiryOf(accessToken) ?? FallbackExpiry(credentialType);
        var email = resolveAccountEmail && !accountEmailUnavailable ? await AccountEmailOrNullAsync(underlying, cancellationToken).ConfigureAwait(false) : null;
        return new GoogleAccessToken(accessToken, expiresAt, email, credentialType);
    }

    // Best effort: the token was fetched, so a failed or timed-out email lookup yields no email and is not retried.
    // Its own short bound settles the lookup before the caller deadline (OTLP HttpClient.Timeout), so the token is kept.
    private async ValueTask<string?> AccountEmailOrNullAsync(ICredential underlying, CancellationToken cancellationToken)
    {
        if (!accountEmailBestEffort)
        {
            return await AccountEmailAsync(underlying, cancellationToken).ConfigureAwait(false);
        }

        using var bounded = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        bounded.CancelAfter(BestEffortEmailTimeout);
        try
        {
            return await AccountEmailAsync(underlying, bounded.Token).ConfigureAwait(false);
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            accountEmailUnavailable = true;
            return null;
        }
    }

    public void Dispose() => metadata.Dispose();

    // With requireOAuthAccessToken a key-file service account exchanges its key at the token endpoint instead of
    // signing its own JWT, so the caller always gets an OAuth access token. Other credential types already do.
    private GoogleCredential Scoped(GoogleCredential found)
    {
        var scoped = found.CreateScoped(scopes);
        return requireOAuthAccessToken && scoped.UnderlyingCredential is ServiceAccountCredential { UseJwtAccessWithScopes: true } account
            ? GoogleCredential.FromServiceAccountCredential(account.WithUseJwtAccessWithScopes(false))
            : scoped;
    }

    // ServiceCredential covers compute, OAuth service account, impersonated and external account credentials.
    // The expiry counts only when Token holds the access token just returned. A self-signed JWT never sets Token.
    private static DateTimeOffset? ExpiryOf(ICredential underlying, string accessToken)
    {
        var token = underlying switch
        {
            ServiceCredential service => service.Token,
            UserCredential user => user.Token,
            _ => null,
        };
        return token?.AccessToken == accessToken ? ExpiryOf(token) : null;
    }

    // A self-signed service account JWT carries its own exp claim. Opaque OAuth tokens do not parse and yield null.
    internal static DateTimeOffset? JwtExpiryOf(string accessToken)
    {
        var parts = accessToken.Split('.');
        if (parts.Length != 3 || !Base64Url.IsValid(parts[1]))
        {
            return null;
        }

        try
        {
            using var payload = JsonDocument.Parse(Base64Url.DecodeFromChars(parts[1]));
            return payload.RootElement.ValueKind == JsonValueKind.Object
                && payload.RootElement.TryGetProperty("exp", out var exp)
                && exp.ValueKind == JsonValueKind.Number
                && exp.TryGetInt64(out var seconds)
                ? DateTimeOffset.FromUnixTimeSeconds(seconds)
                : null;
        }
        catch (Exception ex) when (ex is JsonException or ArgumentOutOfRangeException)
        {
            return null;
        }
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
