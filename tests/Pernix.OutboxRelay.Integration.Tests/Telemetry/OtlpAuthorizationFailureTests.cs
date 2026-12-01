using System.Diagnostics;
using System.Net;
using Pernix.OutboxRelay.Integration.Tests.Kafka;
using Pernix.OutboxRelay.Integration.Tests.PostgreSql;
using Xunit;

namespace Pernix.OutboxRelay.Integration.Tests.Telemetry;

public sealed class OtlpAuthorizationFailureTests(PostgreSqlFixture postgres, KafkaFixture kafka)
{
    private static readonly TimeSpan ExportTimeout = TimeSpan.FromSeconds(1);

    private static readonly TimeSpan TimeoutSlack = TimeSpan.FromSeconds(1.5);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(OtlpTestRelay.Grpc)]
    [InlineData(OtlpTestRelay.HttpProtobuf)]
    public async Task Failing_provider_stops_export_without_touching_delivery_and_recovery_resumes_it(string protocol)
    {
        await using var relay = await OtlpTestRelay.StartAsync(postgres, kafka, protocol, tokens => tokens.Lifetime = TimeSpan.FromSeconds(2));
        Assert.True(await relay.BothSignalsAsync(r => r.Authorization.Count > 0), "no authorized export before the failure");
        Assert.True(await relay.EventuallyAsync(() => ReadyAsync(relay)), "/readyz not 200 before the failure");

        relay.Tokens.Failing = true;
        Assert.True(await relay.EventuallyAsync(() => relay.Logs.Events(OtlpTestRelay.AuthorizationFailed).Count > 0), "event 10 not logged");

        // Requests that took a header before the failure may still be in flight.
        await relay.GenerateTrafficAsync(TimeSpan.FromMilliseconds(500));
        var mark = relay.Receiver.Count;
        var callsAtMark = relay.Tokens.Calls;

        await relay.Setup.InsertTagsAsync(1, 1);
        Assert.True(await relay.EventuallyAsync(async () => await relay.Setup.CountAsync() == 0), "row not delivered while export failed");
        Assert.True(await ReadyAsync(relay), "/readyz not 200 while export failed");
        await relay.GenerateTrafficAsync(TimeSpan.FromSeconds(2));

        Assert.Equal(mark, relay.Receiver.Count);
        Assert.True(relay.Tokens.Calls > callsAtMark, "exports did not keep asking the provider while it failed");
        var failed = Assert.Single(relay.Logs.Events(OtlpTestRelay.AuthorizationFailed));
        Assert.Equal(OtlpTestRelay.TokenProviderName, failed.State["TokenProvider"]);
        Assert.Equal("HttpRequestException", failed.State["Reason"]);
        Assert.Empty(relay.Logs.Events(OtlpTestRelay.AuthorizationRecovered));

        relay.Tokens.Failing = false;

        Assert.True(await relay.BothSignalsAsync(r => r.Authorization.Count > 0, after: mark), "export did not resume after recovery");
        Assert.True(await relay.EventuallyAsync(() => relay.Logs.Events(OtlpTestRelay.AuthorizationRecovered).Count > 0), "event 11 not logged");
        Assert.Single(relay.Logs.Events(OtlpTestRelay.AuthorizationFailed));
        Assert.Single(relay.Logs.Events(OtlpTestRelay.AuthorizationRecovered));
        Assert.All(relay.Receiver.Requests, r => Assert.Single(r.Authorization));
    }

    [Theory]
    [InlineData(OtlpTestRelay.Grpc)]
    [InlineData(OtlpTestRelay.HttpProtobuf)]
    public async Task Slow_provider_fails_export_at_the_exporter_timeout_and_next_export_uses_the_completed_fetch(string protocol)
    {
        await using var relay = await OtlpTestRelay.StartAsync(
            postgres,
            kafka,
            protocol,
            tokens => tokens.Hold(),
            rootSettings: new Dictionary<string, string?> { ["OTEL_EXPORTER_OTLP_TIMEOUT"] = ((int)ExportTimeout.TotalMilliseconds).ToString(System.Globalization.CultureInfo.InvariantCulture) });

        Assert.True(await relay.EventuallyAsync(() => relay.Logs.Events(OtlpTestRelay.AuthorizationFailed).Count > 0), "event 10 not logged");
        var failed = relay.Logs.Events(OtlpTestRelay.AuthorizationFailed)[0];
        Assert.Equal("timeout", failed.State["Reason"]);
        var fetchStart = relay.Tokens.CallStarts.First();
        var failedAfter = Stopwatch.GetElapsedTime(fetchStart, failed.Timestamp);
        Assert.True(failedAfter < ExportTimeout + TimeoutSlack, $"export failed {failedAfter} after the fetch started, timeout {ExportTimeout}");
        Assert.Equal(0, relay.Receiver.Count);

        relay.Tokens.Release();

        Assert.True(await relay.BothSignalsAsync(r => r.Authorization is [var a] && a == $"Bearer {relay.Tokens.Value}"), "export did not use the completed fetch");
        Assert.Equal(1, relay.Tokens.Calls);
        Assert.All(relay.Receiver.Requests, r => Assert.Single(r.Authorization));
        Assert.True(await relay.EventuallyAsync(() => relay.Logs.Events(OtlpTestRelay.AuthorizationRecovered).Count > 0), "event 11 not logged");
    }

    private static async Task<bool> ReadyAsync(OtlpTestRelay relay)
    {
        using var response = await relay.Client.GetAsync("/readyz", Ct);
        return response.StatusCode == HttpStatusCode.OK;
    }
}
