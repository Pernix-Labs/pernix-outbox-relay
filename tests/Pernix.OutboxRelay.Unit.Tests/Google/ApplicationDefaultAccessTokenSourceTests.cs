using System.Net;
using System.Security.Cryptography;
using Google.Apis.Auth.OAuth2;
using Pernix.OutboxRelay.Credentials.Google;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Google;

public sealed class ApplicationDefaultAccessTokenSourceTests : IAsyncLifetime
{
    private const string EmailPath = "/computeMetadata/v1/instance/service-accounts/default/email";
    private const string ComputeTokenPath = "/computeMetadata/v1/instance/service-accounts/default/token";
    private const string OAuthTokenPath = "/token";
    private const string ImpersonationPath = "/v1/projects/-/serviceAccounts/target@example-project.iam.gserviceaccount.com:generateAccessToken";
    private const int ImpersonatedLifetimeSeconds = 200;
    private const string FakeAccessToken = "fake-access-token-from-metadata";
    private const string HangingEmailPath = "/hanging-email";
    private const string FakeEmail = "relay@example-project.iam.gserviceaccount.com";

    private readonly List<(string Path, string Query, string? Flavor)> requests = [];
    private WebApplication? server;
    private string baseUrl = string.Empty;

    public async ValueTask InitializeAsync()
    {
        var builder = WebApplication.CreateSlimBuilder();
        // The test output carries the host's appsettings.json (Kestrel endpoints). Listen on loopback only.
        builder.Configuration.Sources.Clear();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel => kestrel.Listen(IPAddress.Loopback, 0));
        server = builder.Build();
        server.Use(async (HttpContext context, Func<Task> _) =>
        {
            lock (requests)
            {
                requests.Add((context.Request.Path, Uri.UnescapeDataString(context.Request.QueryString.Value ?? string.Empty), context.Request.Headers["Metadata-Flavor"].FirstOrDefault()));
            }

            context.Response.Headers["Metadata-Flavor"] = "Google";
            switch (context.Request.Path.Value)
            {
                case EmailPath:
                    await context.Response.WriteAsync(FakeEmail);
                    break;
                case HangingEmailPath:
                    await Task.Delay(Timeout.Infinite, context.RequestAborted).ContinueWith(_ => { }, TaskScheduler.Default);
                    break;
                case ComputeTokenPath:
                case OAuthTokenPath:
                    context.Response.ContentType = "application/json";
                    await context.Response.WriteAsync($$"""{"access_token":"{{FakeAccessToken}}","expires_in":3599,"token_type":"Bearer"}""");
                    break;
                case ImpersonationPath:
                    context.Response.ContentType = "application/json";
                    var expireTime = DateTime.UtcNow.AddSeconds(ImpersonatedLifetimeSeconds).ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture);
                    await context.Response.WriteAsync($$"""{"accessToken":"{{FakeAccessToken}}-impersonated","expireTime":"{{expireTime}}"}""");
                    break;
                default:
                    context.Response.StatusCode = StatusCodes.Status404NotFound;
                    break;
            }
        });
        await server.StartAsync();
        baseUrl = server.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.Single();
    }

    public async ValueTask DisposeAsync()
    {
        if (server is not null)
        {
            await server.DisposeAsync();
        }
    }

    private ApplicationDefaultAccessTokenSource Source(
        GoogleCredential credential,
        bool resolveAccountEmail = true,
        string[]? scopes = null,
        TimeProvider? time = null,
        ILogger? logger = null,
        string defaultScope = GoogleManagedKafkaOptions.DefaultScope,
        bool requireOAuthAccessToken = false,
        IReadOnlyList<string>? defaultScopes = null) =>
        new(scopes, defaultScopes ?? [defaultScope], resolveAccountEmail, requireOAuthAccessToken, time ?? TimeProvider.System, logger ?? NullLogger.Instance,
            _ => Task.FromResult(credential), new Uri(baseUrl + EmailPath));

    private GoogleCredential Compute() =>
        GoogleCredential.FromComputeCredential(new ComputeCredential(new ComputeCredential.Initializer(baseUrl + ComputeTokenPath)));

    [Fact]
    public async Task Metadata_server_supplies_token_expiry_and_email()
    {
        using var source = Source(Compute());
        var before = DateTimeOffset.UtcNow;

        var token = await source.GetAsync(CancellationToken.None);

        Assert.Equal(FakeAccessToken, token.AccessToken);
        Assert.Equal(FakeEmail, token.AccountEmail);
        Assert.Equal("ComputeCredential", token.CredentialType);
        Assert.InRange(token.ExpiresAt, before.AddSeconds(3599 - 5), DateTimeOffset.UtcNow.AddSeconds(3599 + 5));

        var email = Assert.Single(requests, r => r.Path == EmailPath);
        Assert.Equal("Google", email.Flavor);
        var tokenRequest = Assert.Single(requests, r => r.Path == ComputeTokenPath);
        Assert.Contains(GoogleManagedKafkaOptions.DefaultScope, tokenRequest.Query, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Configured_scopes_replace_the_default()
    {
        using var source = Source(Compute(), scopes: ["https://www.googleapis.com/auth/userinfo.email"]);

        await source.GetAsync(CancellationToken.None);

        var tokenRequest = Assert.Single(requests, r => r.Path == ComputeTokenPath);
        Assert.Contains("https://www.googleapis.com/auth/userinfo.email", tokenRequest.Query, StringComparison.Ordinal);
        Assert.DoesNotContain(GoogleManagedKafkaOptions.DefaultScope, tokenRequest.Query, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Email_is_fetched_once()
    {
        using var source = Source(Compute());

        await source.GetAsync(CancellationToken.None);
        await source.GetAsync(CancellationToken.None);

        Assert.Single(requests, r => r.Path == EmailPath);
    }

    [Fact]
    public async Task Email_is_not_fetched_when_principal_is_configured()
    {
        using var source = Source(Compute(), resolveAccountEmail: false);

        var token = await source.GetAsync(CancellationToken.None);

        Assert.Null(token.AccountEmail);
        Assert.DoesNotContain(requests, r => r.Path == EmailPath);
    }

    [Fact]
    public async Task Email_failure_reports_status_only()
    {
        using var source = new ApplicationDefaultAccessTokenSource(
            null, [GoogleManagedKafkaOptions.DefaultScope], true, false, TimeProvider.System, NullLogger.Instance, _ => Task.FromResult(Compute()), new Uri(baseUrl + "/missing"));

        var ex = await Assert.ThrowsAsync<HttpRequestException>(() => source.GetAsync(CancellationToken.None).AsTask());

        Assert.Equal(HttpStatusCode.NotFound, ex.StatusCode);
    }

    [Fact]
    public async Task Best_effort_email_failure_returns_token_without_email_and_is_not_retried()
    {
        using var source = new ApplicationDefaultAccessTokenSource(
            null, GoogleCloudTelemetryOptions.DefaultScopes, true, true, TimeProvider.System, NullLogger.Instance, _ => Task.FromResult(Compute()),
            new Uri(baseUrl + "/missing"), accountEmailBestEffort: true);

        var first = await source.GetAsync(CancellationToken.None);
        var second = await source.GetAsync(CancellationToken.None);

        Assert.Equal(FakeAccessToken, first.AccessToken);
        Assert.Null(first.AccountEmail);
        Assert.Null(second.AccountEmail);
        Assert.Equal("ComputeCredential", first.CredentialType);
        Assert.Single(requests, r => r.Path == "/missing");
    }

    [Fact]
    public async Task Best_effort_hanging_email_settles_before_caller_deadline_and_is_not_retried()
    {
        using var source = new ApplicationDefaultAccessTokenSource(
            null, GoogleCloudTelemetryOptions.DefaultScopes, true, true, TimeProvider.System, NullLogger.Instance, _ => Task.FromResult(Compute()),
            new Uri(baseUrl + HangingEmailPath), accountEmailBestEffort: true);
        using var caller = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var watch = System.Diagnostics.Stopwatch.StartNew();

        var first = await source.GetAsync(caller.Token);
        var elapsed = watch.Elapsed;
        var second = await source.GetAsync(caller.Token);

        Assert.False(caller.IsCancellationRequested);
        Assert.InRange(elapsed, ApplicationDefaultAccessTokenSource.BestEffortEmailTimeout - TimeSpan.FromMilliseconds(100), TimeSpan.FromSeconds(4));
        Assert.Equal(FakeAccessToken, first.AccessToken);
        Assert.Null(first.AccountEmail);
        Assert.Null(second.AccountEmail);
        lock (requests)
        {
            Assert.Single(requests, r => r.Path == HangingEmailPath);
        }
    }

    [Fact]
    public async Task Strict_hanging_email_is_bounded_only_by_the_caller()
    {
        using var source = new ApplicationDefaultAccessTokenSource(
            null, [GoogleManagedKafkaOptions.DefaultScope], true, false, TimeProvider.System, NullLogger.Instance, _ => Task.FromResult(Compute()),
            new Uri(baseUrl + HangingEmailPath));
        using var caller = new CancellationTokenSource(ApplicationDefaultAccessTokenSource.BestEffortEmailTimeout + TimeSpan.FromSeconds(1));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => source.GetAsync(caller.Token).AsTask());

        Assert.True(caller.IsCancellationRequested);
    }

    [Fact]
    public async Task Best_effort_email_still_resolves_when_available()
    {
        using var source = new ApplicationDefaultAccessTokenSource(
            null, GoogleCloudTelemetryOptions.DefaultScopes, true, true, TimeProvider.System, NullLogger.Instance, _ => Task.FromResult(Compute()),
            new Uri(baseUrl + EmailPath), accountEmailBestEffort: true);

        var token = await source.GetAsync(CancellationToken.None);

        Assert.Equal(FakeEmail, token.AccountEmail);
    }

    [Fact]
    public async Task Service_account_email_comes_from_the_credential()
    {
        using var rsa = RSA.Create(2048);
        var account = new ServiceAccountCredential(
            new ServiceAccountCredential.Initializer(FakeEmail, baseUrl + OAuthTokenPath).FromPrivateKey(rsa.ExportPkcs8PrivateKeyPem()));
        using var source = Source(GoogleCredential.FromServiceAccountCredential(account));

        var token = await source.GetAsync(CancellationToken.None);

        Assert.Equal(FakeAccessToken, token.AccessToken);
        Assert.Equal(FakeEmail, token.AccountEmail);
        Assert.Equal("ServiceAccountCredential", token.CredentialType);
        Assert.DoesNotContain(requests, r => r.Path == EmailPath);
    }

    [Fact]
    public async Task Unknown_expiry_falls_back_below_the_library_refresh_floor_without_email()
    {
        var time = new FakeTimeProvider(DateTimeOffset.FromUnixTimeSeconds(1764496800));
        using var source = Source(GoogleCredential.FromAccessToken("fake-access-token-static"), time: time);

        var token = await source.GetAsync(CancellationToken.None);

        Assert.Equal("fake-access-token-static", token.AccessToken);
        Assert.Equal(time.GetUtcNow().AddSeconds(30), token.ExpiresAt);
        Assert.Null(token.AccountEmail);
        Assert.Empty(requests);
    }

    [Fact]
    public async Task Impersonated_credential_reports_the_real_expiry()
    {
        using var rsa = RSA.Create(2048);
        var json = System.Text.Json.JsonSerializer.Serialize(new Dictionary<string, object>
        {
            ["type"] = "impersonated_service_account",
            ["service_account_impersonation_url"] = baseUrl + ImpersonationPath,
            ["source_credentials"] = new Dictionary<string, string>
            {
                ["type"] = "service_account",
                ["client_email"] = FakeEmail,
                ["private_key"] = rsa.ExportPkcs8PrivateKeyPem(),
                ["token_uri"] = baseUrl + OAuthTokenPath,
            },
        });
        var impersonated = CredentialFactory.FromJson<ImpersonatedCredential>(json).ToGoogleCredential();
        using var source = Source(impersonated);
        var before = DateTimeOffset.UtcNow;

        var token = await source.GetAsync(CancellationToken.None);

        Assert.Equal(FakeAccessToken + "-impersonated", token.AccessToken);
        Assert.Equal("ImpersonatedCredential", token.CredentialType);
        Assert.InRange(token.ExpiresAt, before.AddSeconds(ImpersonatedLifetimeSeconds - 5), DateTimeOffset.UtcNow.AddSeconds(ImpersonatedLifetimeSeconds + 5));
    }

    [Fact]
    public async Task Self_signed_jwt_reports_its_exp_claim()
    {
        using var rsa = RSA.Create(2048);
        var account = new ServiceAccountCredential(
            new ServiceAccountCredential.Initializer(FakeEmail) { UseJwtAccessWithScopes = true }.FromPrivateKey(rsa.ExportPkcs8PrivateKeyPem()));
        using var source = Source(GoogleCredential.FromServiceAccountCredential(account), time: new FakeTimeProvider(DateTimeOffset.UnixEpoch));
        var before = DateTimeOffset.UtcNow;

        var token = await source.GetAsync(CancellationToken.None);

        Assert.Equal(ApplicationDefaultAccessTokenSource.JwtExpiryOf(token.AccessToken), token.ExpiresAt);
        Assert.InRange(token.ExpiresAt, before.AddMinutes(55), DateTimeOffset.UtcNow.AddMinutes(65));
        Assert.Empty(requests);
    }

    [Fact]
    public async Task Cloud_sql_default_scope_reaches_the_token_request()
    {
        using var source = Source(Compute(), defaultScope: GoogleCloudSqlOptions.DefaultScope, requireOAuthAccessToken: true);

        await source.GetAsync(CancellationToken.None);

        var tokenRequest = Assert.Single(requests, r => r.Path == ComputeTokenPath);
        Assert.Contains(GoogleCloudSqlOptions.DefaultScope, tokenRequest.Query, StringComparison.Ordinal);
        Assert.DoesNotContain(GoogleManagedKafkaOptions.DefaultScope, tokenRequest.Query, StringComparison.Ordinal);
    }

    [Fact]
    public async Task OAuth_guard_exchanges_self_signed_jwt_key_at_the_token_endpoint()
    {
        using var rsa = RSA.Create(2048);
        var account = new ServiceAccountCredential(
            new ServiceAccountCredential.Initializer(FakeEmail, baseUrl + OAuthTokenPath) { UseJwtAccessWithScopes = true }
                .FromPrivateKey(rsa.ExportPkcs8PrivateKeyPem()));
        using var source = Source(
            GoogleCredential.FromServiceAccountCredential(account), defaultScope: GoogleCloudSqlOptions.DefaultScope, requireOAuthAccessToken: true);
        var before = DateTimeOffset.UtcNow;

        var token = await source.GetAsync(CancellationToken.None);

        Assert.Equal(FakeAccessToken, token.AccessToken);
        Assert.Equal(FakeEmail, token.AccountEmail);
        Assert.InRange(token.ExpiresAt, before.AddSeconds(3599 - 5), DateTimeOffset.UtcNow.AddSeconds(3599 + 5));
        Assert.Single(requests, r => r.Path == OAuthTokenPath);
    }

    [Fact]
    public async Task Telemetry_key_file_credential_gets_an_oauth_token_not_a_self_signed_jwt()
    {
        using var rsa = RSA.Create(2048);
        var account = new ServiceAccountCredential(
            new ServiceAccountCredential.Initializer(FakeEmail, baseUrl + OAuthTokenPath) { UseJwtAccessWithScopes = true }
                .FromPrivateKey(rsa.ExportPkcs8PrivateKeyPem()));
        using var source = Source(
            GoogleCredential.FromServiceAccountCredential(account), defaultScopes: GoogleCloudTelemetryOptions.DefaultScopes, requireOAuthAccessToken: true);

        var token = await source.GetAsync(CancellationToken.None);

        Assert.Equal(FakeAccessToken, token.AccessToken);
        Assert.Null(ApplicationDefaultAccessTokenSource.JwtExpiryOf(token.AccessToken));
        Assert.Equal(FakeEmail, token.AccountEmail);
        Assert.Single(requests, r => r.Path == OAuthTokenPath);
    }

    [Fact]
    public async Task Without_the_guard_self_signed_jwt_key_stays_local()
    {
        using var rsa = RSA.Create(2048);
        var account = new ServiceAccountCredential(
            new ServiceAccountCredential.Initializer(FakeEmail, baseUrl + OAuthTokenPath) { UseJwtAccessWithScopes = true }
                .FromPrivateKey(rsa.ExportPkcs8PrivateKeyPem()));
        using var source = Source(GoogleCredential.FromServiceAccountCredential(account), resolveAccountEmail: false);

        var token = await source.GetAsync(CancellationToken.None);

        Assert.NotEqual(FakeAccessToken, token.AccessToken);
        Assert.NotNull(ApplicationDefaultAccessTokenSource.JwtExpiryOf(token.AccessToken));
        Assert.Empty(requests);
    }

    [Fact]
    public async Task Telemetry_default_scopes_reach_the_token_request_in_order()
    {
        using var source = Source(Compute(), defaultScopes: GoogleCloudTelemetryOptions.DefaultScopes, requireOAuthAccessToken: true);

        await source.GetAsync(CancellationToken.None);

        var tokenRequest = Assert.Single(requests, r => r.Path == ComputeTokenPath);
        Assert.Contains(string.Join(",", GoogleCloudTelemetryOptions.DefaultScopes), tokenRequest.Query, StringComparison.Ordinal);
        Assert.DoesNotContain(GoogleManagedKafkaOptions.DefaultScope, tokenRequest.Query, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Empty_scopes_fall_back_to_the_defaults()
    {
        using var source = Source(Compute(), scopes: [], defaultScopes: GoogleCloudTelemetryOptions.DefaultScopes);

        await source.GetAsync(CancellationToken.None);

        var tokenRequest = Assert.Single(requests, r => r.Path == ComputeTokenPath);
        Assert.Contains(string.Join(",", GoogleCloudTelemetryOptions.DefaultScopes), tokenRequest.Query, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Configured_scopes_replace_the_telemetry_defaults()
    {
        using var source = Source(Compute(), scopes: ["https://www.googleapis.com/auth/cloud-platform"], defaultScopes: GoogleCloudTelemetryOptions.DefaultScopes);

        await source.GetAsync(CancellationToken.None);

        var tokenRequest = Assert.Single(requests, r => r.Path == ComputeTokenPath);
        Assert.Contains("https://www.googleapis.com/auth/cloud-platform", tokenRequest.Query, StringComparison.Ordinal);
        Assert.DoesNotContain("trace.append", tokenRequest.Query, StringComparison.Ordinal);
        Assert.DoesNotContain("monitoring.write", tokenRequest.Query, StringComparison.Ordinal);
    }

    [Fact]
    public void Empty_default_scopes_are_refused()
    {
        Assert.Throws<ArgumentException>(() => Source(Compute(), defaultScopes: []));
    }

    [Theory]
    [InlineData("ya29.opaque-oauth-token")]
    [InlineData("a.b.c")]
    [InlineData("e30.e30.sig")]
    [InlineData("e30.eyJleHAiOiJzb29uIn0.sig")]
    public void Non_jwt_or_jwt_without_numeric_exp_has_no_expiry(string accessToken)
    {
        Assert.Null(ApplicationDefaultAccessTokenSource.JwtExpiryOf(accessToken));
    }

    [Fact]
    public async Task Credential_lookup_is_lazy_and_failure_is_not_cached()
    {
        var calls = 0;
        using var source = new ApplicationDefaultAccessTokenSource(
            null, [GoogleManagedKafkaOptions.DefaultScope], true, false, TimeProvider.System, NullLogger.Instance,
            _ => ++calls == 1 ? throw new InvalidOperationException("no ADC") : Task.FromResult(Compute()),
            new Uri(baseUrl + EmailPath));

        Assert.Equal(0, calls);
        await Assert.ThrowsAsync<InvalidOperationException>(() => source.GetAsync(CancellationToken.None).AsTask());
        Assert.Equal(FakeAccessToken, (await source.GetAsync(CancellationToken.None)).AccessToken);
        await source.GetAsync(CancellationToken.None);
        Assert.Equal(2, calls);
    }

    [Theory]
    [InlineData(null, "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/email")]
    [InlineData("127.0.0.1:8085", "http://127.0.0.1:8085/computeMetadata/v1/instance/service-accounts/default/email")]
    public void Metadata_host_honors_gce_metadata_host(string? host, string expected)
    {
        Assert.Equal(new Uri(expected), ApplicationDefaultAccessTokenSource.MetadataEmailUrl(host));
    }
}
