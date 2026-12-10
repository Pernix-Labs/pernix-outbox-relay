using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using Pernix.OutboxRelay.Client.EntityFrameworkCore;
using Xunit;

namespace Pernix.OutboxRelay.Client.Unit.Tests.EntityFrameworkCore;

public sealed class DbTransactionStateTests
{
    [Fact]
    public void Null_connection_is_completed()
    {
        Assert.True(DbTransactionState.IsCompleted(new FakeTransaction(connection: null, isolationLevelError: null)));
    }

    [Fact]
    public void IsolationLevel_throwing_InvalidOperationException_is_completed()
    {
        Assert.True(DbTransactionState.IsCompleted(new FakeTransaction(new FakeConnection(), new InvalidOperationException())));
    }

    [Fact]
    public void IsolationLevel_throwing_ObjectDisposedException_is_completed()
    {
        Assert.True(DbTransactionState.IsCompleted(new FakeTransaction(new FakeConnection(), new ObjectDisposedException("tx"))));
    }

    [Fact]
    public void IsolationLevel_throwing_other_exception_propagates()
    {
        var transaction = new FakeTransaction(new FakeConnection(), new NotSupportedException());

        Assert.Throws<NotSupportedException>(() => DbTransactionState.IsCompleted(transaction));
    }

    [Fact]
    public void Live_transaction_is_not_completed()
    {
        Assert.False(DbTransactionState.IsCompleted(new FakeTransaction(new FakeConnection(), isolationLevelError: null)));
    }

    [SuppressMessage("Usage", "CA2215:Dispose methods should call base class dispose", Justification = "Nothing to dispose.")]
    private sealed class FakeTransaction(DbConnection? connection, Exception? isolationLevelError) : DbTransaction
    {
        public override IsolationLevel IsolationLevel =>
            isolationLevelError is null ? IsolationLevel.ReadCommitted : throw isolationLevelError;

        protected override DbConnection? DbConnection => connection;

        public override void Commit()
        {
        }

        public override void Rollback()
        {
        }
    }

    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "No SQL executed.")]
    private sealed class FakeConnection : DbConnection
    {
        [AllowNull]
        public override string ConnectionString { get; set; } = string.Empty;

        public override string Database => string.Empty;

        public override string DataSource => string.Empty;

        public override string ServerVersion => string.Empty;

        public override ConnectionState State => ConnectionState.Open;

        public override void ChangeDatabase(string databaseName) => throw new NotSupportedException();

        public override void Close()
        {
        }

        public override void Open()
        {
        }

        protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => throw new NotSupportedException();

        protected override DbCommand CreateDbCommand() => throw new NotSupportedException();
    }
}
