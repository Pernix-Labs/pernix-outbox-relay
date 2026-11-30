using Pernix.OutboxRelay.Core.Abstractions;
using Microsoft.Extensions.Configuration;

namespace Pernix.OutboxRelay.Core.Configuration;

public sealed class TokenProviderSection : IRelaySectionValidator, IAsyncDisposable, IDisposable
{
    public const string Key = "TokenProviders";
    private const string KindKey = "Kind";

    private readonly Dictionary<string, Entry> entries = new(StringComparer.OrdinalIgnoreCase);
    private readonly Dictionary<string, CachedTokenProvider> created = new(StringComparer.OrdinalIgnoreCase);
    private readonly Lock sync = new();
    private readonly TimeProvider time;
    private readonly IReadOnlyList<string> failures;
    private bool disposed;

    public TokenProviderSection(RelayConfiguration configuration, IEnumerable<ITokenProviderFactory> factories, TimeProvider time)
    {
        ArgumentNullException.ThrowIfNull(configuration);
        ArgumentNullException.ThrowIfNull(factories);
        this.time = time ?? throw new ArgumentNullException(nameof(time));

        var byKind = new Dictionary<string, ITokenProviderFactory>(StringComparer.OrdinalIgnoreCase);
        foreach (var factory in factories)
        {
            if (!byKind.TryAdd(factory.Kind, factory))
            {
                throw new InvalidOperationException($"Token provider kind '{factory.Kind}' is registered more than once.");
            }
        }

        var all = new List<string>();
        foreach (var entry in configuration.Section.GetSection(Key).GetChildren())
        {
            var entryFailures = new List<string>();
            var path = $"{Key}[{entry.Key}]";
            var kind = entry[KindKey];
            foreach (var child in entry.GetChildren())
            {
                if (!string.Equals(child.Key, KindKey, StringComparison.OrdinalIgnoreCase)
                    && !string.Equals(child.Key, kind, StringComparison.OrdinalIgnoreCase))
                {
                    entryFailures.Add($"{path}: unknown setting '{child.Key}'");
                }
            }

            ITokenProviderFactory? resolved = null;
            if (string.IsNullOrWhiteSpace(kind))
            {
                entryFailures.Insert(0, $"{path}.{KindKey}: required");
            }
            else if (!byKind.TryGetValue(kind, out resolved))
            {
                entryFailures.Insert(0, $"{path}.{KindKey}: token provider kind '{kind}' is not registered");
            }
            else
            {
                entryFailures.AddRange(resolved.Validate(entry.GetSection(kind), $"{path}.{resolved.Kind}"));
            }

            entries[entry.Key] = new Entry(entry.GetSection(kind ?? string.Empty), entryFailures.Count == 0 ? resolved : null);
            all.AddRange(entryFailures);
        }

        failures = all.Distinct(StringComparer.Ordinal).ToList();
    }

    public IReadOnlyList<string> Validate(IConfiguration section) => failures;

    public bool Contains(string name)
    {
        ArgumentNullException.ThrowIfNull(name);
        return entries.ContainsKey(name);
    }

    public ITokenProvider Get(string name)
    {
        ArgumentNullException.ThrowIfNull(name);
        if (!entries.TryGetValue(name, out var entry))
        {
            throw new InvalidOperationException($"Token provider '{name}' is not configured.");
        }

        if (entry.Factory is null)
        {
            throw new InvalidOperationException($"Token provider '{name}' is not valid.");
        }

        lock (sync)
        {
            ObjectDisposedException.ThrowIf(disposed, this);
            if (!created.TryGetValue(name, out var provider))
            {
                provider = new CachedTokenProvider(entry.Factory.Create(name, entry.Settings), time);
                created[name] = provider;
            }

            return provider;
        }
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var provider in TakeCreated())
        {
            await provider.DisposeAsync().ConfigureAwait(false);
        }
    }

    // The container disposes synchronously when its owner calls Dispose, so both paths are supported.
    public void Dispose()
    {
        foreach (var provider in TakeCreated())
        {
            provider.Dispose();
        }
    }

    private CachedTokenProvider[] TakeCreated()
    {
        lock (sync)
        {
            if (disposed)
            {
                return [];
            }

            disposed = true;
            CachedTokenProvider[] providers = [.. created.Values];
            created.Clear();
            return providers;
        }
    }

    private sealed record Entry(IConfigurationSection Settings, ITokenProviderFactory? Factory);
}
