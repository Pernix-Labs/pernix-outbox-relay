namespace Pernix.OutboxRelay.Host.Telemetry;

internal sealed class OtlpAuthorizationHandler(OtlpBearerHeader header, HttpMessageHandler inner) : DelegatingHandler(inner)
{
    private const string Authorization = "Authorization";
    private const string InsecureEndpoint = "endpoint is not https or loopback";

    private readonly OtlpBearerHeader header = header ?? throw new ArgumentNullException(nameof(header));
    private Uri? approved;

    protected override HttpResponseMessage Send(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        EnsureSecure(request);
        var pending = header.GetAsync(cancellationToken);
        var value = pending.IsCompletedSuccessfully ? pending.Result : Wait(pending, cancellationToken);
        request.Headers.TryAddWithoutValidation(Authorization, value);
        return base.Send(request, cancellationToken);
    }

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        EnsureSecure(request);
        var value = await header.GetAsync(cancellationToken).ConfigureAwait(false);
        request.Headers.TryAddWithoutValidation(Authorization, value);
        return await base.SendAsync(request, cancellationToken).ConfigureAwait(false);
    }

    // Defence in depth for ADR 0020 D4. The last approved Uri instance skips the check, which allocates for an IP literal.
    internal void EnsureSecure(HttpRequestMessage request)
    {
        var uri = request.RequestUri;
        if (uri is not null && ReferenceEquals(uri, Volatile.Read(ref approved)))
        {
            return;
        }

        if (!IsSecure(uri))
        {
            throw new OtlpAuthorizationException(header.Name, InsecureEndpoint);
        }

        Volatile.Write(ref approved, uri);
    }

    internal static bool IsSecure(Uri? uri) =>
        uri is { IsAbsoluteUri: true }
        && (uri.Scheme == Uri.UriSchemeHttps || (uri.Scheme == Uri.UriSchemeHttp && OtlpEndpointRule.IsLoopback(uri)));

    // Sync-over-async on a stale token: bounded by the request token (HttpClient.Timeout), never longer.
    private static string Wait(ValueTask<string> pending, CancellationToken cancellationToken)
    {
        var task = pending.AsTask();
        try
        {
            return task.WaitAsync(cancellationToken).GetAwaiter().GetResult();
        }
        catch (OperationCanceledException)
        {
            // The header task faults on the same token, before or after this point. Nobody awaits it, so observe it here.
            _ = task.ContinueWith(
                static t => _ = t.Exception,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
            throw;
        }
    }
}
