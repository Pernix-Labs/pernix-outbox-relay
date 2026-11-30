using System.Collections.Concurrent;
using Pernix.OutboxRelay.Core.Configuration;
using Pernix.OutboxRelay.Integration.Tests.Leadership;
using Pernix.OutboxRelay.Integration.Tests.PostgreSql;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Pernix.OutboxRelay.Integration.Tests.Kafka.Security;

[Collection(SecureKafkaCollection.Name)]
public sealed class KafkaTlsTests(PostgreSqlFixture postgres, SecureKafkaFixture kafka)
{
    private static readonly TimeSpan DeliveryTimeout = TimeSpan.FromSeconds(60);

    [Fact]
    public async Task Ssl_only_delivers()
    {
        var setup = await SecureRelaySetup.CreateAsync(postgres, kafka, SecureListener.Tls);
        await using var relay = setup.Relay();
        _ = relay.Services;

        await setup.InsertTagAsync(1);
        await setup.InsertTagAsync(2);

        Assert.True(await LeadershipTests.EventuallyAsync(async () => await setup.CountAsync() == 0, DeliveryTimeout), "rows not delivered");
        Assert.Equal(new HashSet<int> { 1, 2 }, await setup.ConsumeDistinctTagsAsync(kafka, 2, DeliveryTimeout));
    }

    [Fact]
    public async Task Broker_certificate_not_signed_by_ca_file_fails_startup_probe()
    {
        var setup = await SecureRelaySetup.CreateAsync(postgres, kafka, SecureListener.Tls, caFile: kafka.Certificates.UnrelatedCaFile);
        var exceptions = new ExceptionCapture();
        var relay = setup.Relay().WithServices(s => s.AddSingleton<ILoggerProvider>(exceptions));

        Assert.NotNull(Record.Exception(() => relay.CreateClient()));
        await relay.DisposeAsync();

        var failure = Assert.Single(Assert.Single(exceptions.Exceptions.OfType<RelayStartupValidationException>()).Failures);
        Assert.StartsWith($"OutboxRelay.Destinations[{SecureRelaySetup.Destination}]: topic '{setup.Topic}' ", failure, StringComparison.Ordinal);
        Assert.DoesNotContain("does not exist", failure, StringComparison.Ordinal);
    }

    private sealed class ExceptionCapture : ILoggerProvider, ILogger
    {
        public ConcurrentQueue<Exception> Exceptions { get; } = new();

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (exception is not null)
            {
                Exceptions.Enqueue(exception);
            }
        }

        public void Dispose()
        {
        }
    }
}
