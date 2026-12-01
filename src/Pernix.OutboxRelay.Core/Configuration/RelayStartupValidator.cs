using System.Globalization;
using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Leadership;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Pernix.OutboxRelay.Core.Configuration;

// Runs in StartingAsync, so a failure aborts host start before Kestrel listens and before any worker runs.
public sealed class RelayStartupValidator(
    RelayConfiguration configuration,
    IEnumerable<IOutboxStoreProvider> providers,
    IEnumerable<IDestinationFactory> factories,
    IEnumerable<IRelaySectionValidator> sectionValidators,
    ValidatedOutboxes validatedOutboxes,
    IOptions<HostOptions> hostOptions) : IHostedLifecycleService
{
    public async Task StartingAsync(CancellationToken cancellationToken)
    {
        var providersByName = new Dictionary<string, IOutboxStoreProvider>(StringComparer.OrdinalIgnoreCase);
        foreach (var provider in providers)
        {
            if (!providersByName.TryAdd(provider.Name, provider))
            {
                throw new InvalidOperationException($"Outbox store provider '{provider.Name}' is registered more than once.");
            }
        }

        var resolver = new DestinationFactoryResolver(factories);

        var options = RelayOptionsBinder.Bind(configuration.Section);
        var sectionFailures = sectionValidators.SelectMany(v => v.Validate(configuration.Section)).ToList();
        var failures = sectionFailures
            .Concat(RelayConfigurationValidator.Validate(options, configuration.Section.GetConnectionString, providersByName, resolver))
            .Select(Prefixed)
            .ToList();

        // An invalid budget is reported once, by configuration validation.
        var budget = new RelayStopBudget(options.StopBudget ?? RelayStopBudget.DefaultBudget);
        var budgetValid = !options.BindingFailures.Any(f => f.StartsWith(nameof(RelayOptions.StopBudget) + ":", StringComparison.Ordinal))
            && budget.Budget >= RelayStopBudget.MinimumBudget
            && budget.Budget <= RelayStopBudget.MaximumBudget;
        if (budgetValid && hostOptions.Value.ShutdownTimeout < budget.MinShutdownTimeout)
        {
            failures.Add(
                $"HostOptions.ShutdownTimeout: must be at least {budget.MinShutdownTimeout:c} to cover the {budget.Budget.TotalSeconds.ToString("0.###", CultureInfo.InvariantCulture)} s stop budget");
        }

        if (failures.Count > 0)
        {
            throw new RelayStartupValidationException(failures);
        }

        var storeFailures = new List<string>();
        var stores = new List<(OutboxOptions Options, IValidatedOutboxStore Store)>();
        foreach (var outbox in options.Outboxes)
        {
            try
            {
                var store = providersByName[outbox.Database!.Provider!].CreateStore(outbox);
                var validated = await store.ValidateAsync(cancellationToken).ConfigureAwait(false);
                stores.Add((outbox, validated));
            }
            catch (Exception ex) when (ex is OutboxValidationException or OutboxDatabaseUnreachableException)
            {
                storeFailures.Add(Prefixed(ex.Message));
            }
        }

        if (storeFailures.Count > 0)
        {
            throw new RelayStartupValidationException(storeFailures);
        }

        var destinationFailures = await Task.WhenAll(options.Destinations.Select(d => ProbeAsync(d, resolver.Get(d), cancellationToken)))
            .ConfigureAwait(false);
        if (destinationFailures.OfType<string>().Select(Prefixed).ToList() is { Count: > 0 } probeFailures)
        {
            throw new RelayStartupValidationException(probeFailures);
        }

        var destinationsByName = options.Destinations.ToDictionary(d => d.Name!, StringComparer.OrdinalIgnoreCase);
        foreach (var (outbox, store) in stores)
        {
            var destination = destinationsByName[outbox.Destination!];
            DestinationBinding? deadLetterDestination = null;
            if (outbox.DeadLetterDestinationName is { } deadLetterDestinationName)
            {
                var deadLetterOptions = destinationsByName[deadLetterDestinationName];
                deadLetterDestination = new DestinationBinding(deadLetterOptions, resolver.Get(deadLetterOptions));
            }

            validatedOutboxes.Add(
                new ValidatedOutbox(outbox, store, destination, resolver.Get(destination)) { DeadLetterDestination = deadLetterDestination });
        }

        // Bounds and routes the delivery term will use: built exactly as OutboxWorker.NewTerm builds them.
        var boundFailures = new List<string>();
        foreach (var outbox in validatedOutboxes.Entries)
        {
            var context = new DestinationContext(outbox.Options.Ordering?.Mode ?? default);
            await CheckTermDestinationsAsync(outbox, context, boundFailures).ConfigureAwait(false);
        }

        if (boundFailures.Count > 0)
        {
            throw new RelayStartupValidationException(boundFailures.Select(Prefixed).ToList());
        }

        validatedOutboxes.StopBudget = budget;
    }

    // Failure paths are section-relative; the prefix names the section they came from. HostOptions lines are not relay keys.
    private static string Prefixed(string failure) => RelayConfiguration.SectionName + "." + failure;

    private static async Task CheckTermDestinationsAsync(ValidatedOutbox outbox, DestinationContext context, List<string> failures)
    {
        var name = outbox.Options.Name!;
        var main = outbox.Destination;
        var deadLetter = outbox.DeadLetterDestination;
        var mainInstance = outbox.DestinationFactory.Create(main, context);
        IDestination? deadLetterInstance = null;
        try
        {
            deadLetterInstance = deadLetter?.Factory.Create(deadLetter.Options, context);

            CheckSendBound(name, main.Name, mainInstance, failures);
            CheckRoutes(name, main.Name, mainInstance.Routes, failures);
            if (deadLetter is not null && deadLetterInstance is not null)
            {
                CheckSendBound(name, deadLetter.Options.Name, deadLetterInstance, failures);
                CheckRoutes(name, deadLetter.Options.Name, deadLetterInstance.Routes, failures);
                CheckDeadLetterCoverage(name, main.Name, mainInstance.Routes, deadLetter.Options.Name, deadLetterInstance.Routes, failures);
            }
        }
        finally
        {
            try
            {
                if (deadLetterInstance is not null)
                {
                    await deadLetterInstance.DisposeAsync().ConfigureAwait(false);
                }
            }
            finally
            {
                await mainInstance.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private static void CheckSendBound(string outbox, string? destination, IDestination instance, List<string> failures)
    {
        if (instance.SendBound is { } bound && bound <= TimeSpan.Zero)
        {
            failures.Add($"Outboxes[{outbox}]: destination '{destination}' declares SendBound {bound:c}; must be greater than zero");
        }
    }

    // Keys come from config, never row data.
    private static void CheckRoutes(string outbox, string? destination, IReadOnlySet<string>? routes, List<string> failures)
    {
        if (routes is null)
        {
            return;
        }

        if (routes.Count == 0)
        {
            failures.Add(
                $"Outboxes[{outbox}]: destination '{destination}' declares an empty Routes set; Routes is null (one address) or names at least one route");
            return;
        }

        foreach (var key in routes)
        {
            if (!RouteKeyRule.IsValid(key))
            {
                var shown = key is null ? "route key (null)" : $"route key '{key}'";
                failures.Add($"Outboxes[{outbox}]: destination '{destination}' declares {shown}; must match {RouteKeyRule.Pattern}");
            }
        }
    }

    // Keys come from config, never row data. Superset allowed. No fallback to a single address.
    private static void CheckDeadLetterCoverage(
        string outbox, string? main, IReadOnlySet<string>? mainRoutes, string? deadLetter, IReadOnlySet<string>? deadLetterRoutes, List<string> failures)
    {
        if (deadLetterRoutes is not { Count: > 0 })
        {
            return; // Null: any main is accepted. Empty: already refused by CheckRoutes.
        }

        if (mainRoutes is null)
        {
            failures.Add(
                $"Outboxes[{outbox}].DeadLetter.Destination: destination '{deadLetter}' declares Routes but destination '{main}' has one address; name a separate single-address dead-letter destination");
            return;
        }

        var missing = mainRoutes.Where(k => k is not null && !deadLetterRoutes.Contains(k)).Order(StringComparer.Ordinal).ToList();
        if (missing.Count > 0)
        {
            failures.Add(
                $"Outboxes[{outbox}].DeadLetter.Destination: destination '{deadLetter}' has no dead-letter route for '{string.Join("', '", missing)}' of destination '{main}'");
        }
    }

    private static async Task<string?> ProbeAsync(DestinationOptions destination, IDestinationFactory factory, CancellationToken cancellationToken)
    {
        // Yield first so a factory that blocks in Create does not serialize the other probes.
        await Task.Yield();
        var probe = factory.Create(destination, DestinationContext.Probe);
        try
        {
            await probe.ValidateAsync(cancellationToken).ConfigureAwait(false);
            return null;
        }
        catch (DestinationValidationException ex)
        {
            return ex.Message;
        }
        finally
        {
            await probe.DisposeAsync().ConfigureAwait(false);
        }
    }

    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
