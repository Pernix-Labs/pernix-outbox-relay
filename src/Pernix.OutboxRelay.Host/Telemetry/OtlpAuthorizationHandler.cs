namespace Pernix.OutboxRelay.Host.Telemetry;

internal sealed class OtlpAuthorizationHandler(OtlpBearerHeader header, HttpMessageHandler inner) : DelegatingHandler(inner)
{
    private const string Authorization = "Authorization";

    private readonly OtlpBearerHeader header = header ?? throw new ArgumentNullException(nameof(header));

    protected override HttpResponseMessage Send(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        var pending = header.GetAsync(cancellationToken);
        var value = pending.IsCompletedSuccessfully ? pending.Result : Wait(pending, cancellationToken);
        request.Headers.TryAddWithoutValidation(Authorization, value);
        return base.Send(request, cancellationToken);
    }

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        var value = await header.GetAsync(cancellationToken).ConfigureAwait(false);
        request.Headers.TryAddWithoutValidation(Authorization, value);
        return await base.SendAsync(request, cancellationToken).ConfigureAwait(false);
    }

    // Sync-over-async on a stale token: bounded by the request token (HttpClient.Timeout), never longer.
    private static string Wait(ValueTask<string> pending, CancellationToken cancellationToken)
    {
        var task = pending.AsTask();
        try
        {
            return task.WaitAsync(cancellationToken).GetAwaiter().GetResult();
        }
        catch (OperationCanceledException) when (!task.IsCompleted)
        {
            // The header task faults shortly after on the same token. Nobody awaits it, so observe it here.
            _ = task.ContinueWith(
                static t => _ = t.Exception,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
            throw;
        }
    }
}
