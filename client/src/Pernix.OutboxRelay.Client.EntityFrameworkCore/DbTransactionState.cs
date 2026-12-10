using System.Data.Common;

namespace Pernix.OutboxRelay.Client.EntityFrameworkCore;

internal static class DbTransactionState
{
    public static bool IsCompleted(DbTransaction transaction)
    {
        try
        {
            if (transaction.Connection is null)
            {
                return true;
            }

            _ = transaction.IsolationLevel;
            return false;
        }
        catch (Exception e) when (e is InvalidOperationException or ObjectDisposedException)
        {
            return true;
        }
    }
}
