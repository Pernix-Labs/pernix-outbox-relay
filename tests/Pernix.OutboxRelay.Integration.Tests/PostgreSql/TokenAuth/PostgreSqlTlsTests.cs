using System.Collections.Concurrent;
using Pernix.OutboxRelay.Core.Configuration;
using Pernix.OutboxRelay.Integration.Tests.Leadership;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Pernix.OutboxRelay.Integration.Tests.PostgreSql.TokenAuth;

// Loopback host is exempt from the relay's TLS floor: this proves Npgsql verification.
[Collection(TokenAuthCollection.Name)]
public sealed class PostgreSqlTlsTests(TokenAuthTlsPostgreSqlFixture postgres) : IClassFixture<TokenAuthTlsPostgreSqlFixture>
{
    [Fact]
    public async Task Verify_full_against_the_issuing_ca_connects_over_tls()
    {
        await using var setup = await TokenAuthRelay.CreateAsync(postgres);
        setup.ConnectionString = postgres.TokenConnectionString($"SSL Mode=VerifyFull;Root Certificate={postgres.Certificates.CaFile}");
        await using var relay = setup.Relay();
        var status = TokenAuthRelay.StatusOf(relay);
        Assert.True(await LeadershipTests.EventuallyAsync(() => status.IsLeader, TokenAuthRelay.Timeout), "no leader");
        await setup.InsertAsync(2);
        Assert.True(await setup.AllDeliveredAsync(), "rows not delivered over TLS");

        var backend = await postgres.BackendAsync(await setup.LeaderPidAsync());
        Assert.True(backend.Ssl, "leader session not on TLS");
        Assert.Equal(TokenAuthPostgreSqlFixture.Role, backend.User);
    }

    [Fact]
    public async Task Server_certificate_from_another_ca_fails_startup()
    {
        await using var setup = await TokenAuthRelay.CreateAsync(postgres);
        setup.ConnectionString = postgres.TokenConnectionString($"SSL Mode=VerifyFull;Root Certificate={postgres.Certificates.UnrelatedCaFile}");
        var errors = new ErrorCapture();
        var relay = setup.Relay().WithServices(s => s.AddSingleton<ILoggerProvider>(errors));

        Assert.NotNull(Record.Exception(() => relay.CreateClient()));
        await relay.DisposeAsync();

        var failures = Assert.Single(errors.Exceptions.OfType<RelayStartupValidationException>()).Failures;
        Assert.Contains(failures, f => f.StartsWith($"OutboxRelay.Outboxes[{setup.Outbox}]: database unreachable", StringComparison.Ordinal));
    }

    private sealed class ErrorCapture : ILoggerProvider, ILogger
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
