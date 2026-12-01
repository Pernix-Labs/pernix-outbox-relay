using System.Collections.Concurrent;
using System.Diagnostics.Tracing;
using Pernix.OutboxRelay.Integration.Tests.Kafka;
using Pernix.OutboxRelay.Integration.Tests.PostgreSql;
using Xunit;

namespace Pernix.OutboxRelay.Integration.Tests.Telemetry;

public sealed class OtlpTelemetrySecrecyTests(PostgreSqlFixture postgres, KafkaFixture kafka)
{
    [Theory]
    [InlineData(OtlpTestRelay.Grpc)]
    [InlineData(OtlpTestRelay.HttpProtobuf)]
    public async Task Tokens_and_provider_failure_text_never_reach_logs_or_exporter_diagnostics(string protocol)
    {
        using var diagnostics = new OtlpExporterEventListener();
        await using var relay = await OtlpTestRelay.StartAsync(
            postgres,
            kafka,
            protocol,
            tokens => tokens.Lifetime = TimeSpan.FromSeconds(2),
            rootSettings: new Dictionary<string, string?> { ["Logging:LogLevel:Default"] = "Trace" });

        var first = relay.Tokens.Value;
        Assert.True(await relay.BothSignalsAsync(r => r.Authorization is [var a] && a == $"Bearer {first}"), "first token not exported");
        var second = TestOtlpTokenProvider.NewValue();
        relay.Tokens.Value = second;
        Assert.True(await relay.BothSignalsAsync(r => r.Authorization is [var a] && a == $"Bearer {second}"), "rotated token not exported");

        relay.Tokens.Failing = true;
        Assert.True(await relay.EventuallyAsync(() => relay.Logs.Events(OtlpTestRelay.AuthorizationFailed).Count > 0), "event 10 not logged");
        Assert.True(
            await relay.EventuallyAsync(() => diagnostics.Events.Any(e => e.Contains($"token provider '{OtlpTestRelay.TokenProviderName}' failed", StringComparison.Ordinal))),
            "exporter diagnostics did not record the authorization failure");
        var mark = relay.Receiver.Count;
        relay.Tokens.Failing = false;
        Assert.True(await relay.EventuallyAsync(() => relay.Logs.Events(OtlpTestRelay.AuthorizationRecovered).Count > 0), "event 11 not logged");
        Assert.True(await relay.BothSignalsAsync(r => r.Authorization.Count > 0, after: mark), "export did not resume");

        string[] secrets = [.. relay.Tokens.Issued.Distinct(), relay.Tokens.FailureSentinel];
        Assert.Contains(first, secrets);
        Assert.Contains(second, secrets);
        var logs = relay.Logs.Entries;
        Assert.NotEmpty(logs);
        Assert.All(logs, e => Assert.All(secrets, secret =>
        {
            Assert.DoesNotContain(secret, e.Message, StringComparison.Ordinal);
            Assert.All(e.State.Values, v => Assert.DoesNotContain(secret, v, StringComparison.Ordinal));
        }));
        Assert.All(diagnostics.Events, e => Assert.All(secrets, secret => Assert.DoesNotContain(secret, e, StringComparison.Ordinal)));
    }

    private sealed class OtlpExporterEventListener : EventListener
    {
        private const string SourceName = "OpenTelemetry-Exporter-OpenTelemetryProtocol";

        // Field initializers run before the base constructor, which already calls OnEventSourceCreated.
        private readonly ConcurrentQueue<string> events = new();

        public IReadOnlyList<string> Events => [.. events];

        protected override void OnEventSourceCreated(EventSource eventSource)
        {
            if (eventSource.Name == SourceName)
            {
                EnableEvents(eventSource, EventLevel.Verbose, EventKeywords.All);
            }
        }

        protected override void OnEventWritten(EventWrittenEventArgs eventData)
        {
            if (eventData.EventSource.Name != SourceName)
            {
                return;
            }

            var payload = eventData.Payload is { } items ? string.Join(" | ", items.Select(p => p?.ToString())) : string.Empty;
            events.Enqueue($"{eventData.EventName}: {eventData.Message} | {payload}");
        }
    }
}
