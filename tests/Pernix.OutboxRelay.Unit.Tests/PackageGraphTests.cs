using System.Text.Json;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests;

public sealed class PackageGraphTests
{
    private static readonly string[] AllowedPernixPackages =
    [
    ];

    [Fact]
    public void Only_allowed_pernix_packages_are_referenced()
    {
        var depsPath = Path.Combine(AppContext.BaseDirectory, $"{typeof(PackageGraphTests).Assembly.GetName().Name}.deps.json");
        using var deps = JsonDocument.Parse(File.ReadAllText(depsPath));

        // Library keys are "Name/Version". Project entries (this repo's own assemblies) are not packages.
        var pernixPackages = deps.RootElement.GetProperty("libraries").EnumerateObject()
            .Where(lib => lib.Value.GetProperty("type").GetString() == "package")
            .Select(lib => lib.Name.Split('/')[0])
            .Where(name => name.StartsWith("Pernix.", StringComparison.Ordinal))
            .Order(StringComparer.Ordinal)
            .ToArray();

        Assert.Equal(AllowedPernixPackages.Order(StringComparer.Ordinal), pernixPackages);
    }

    [Fact]
    public void Http_destination_depends_on_core_only_at_lockstep_version()
    {
        var depsPath = Path.Combine(AppContext.BaseDirectory, $"{typeof(PackageGraphTests).Assembly.GetName().Name}.deps.json");
        using var deps = JsonDocument.Parse(File.ReadAllText(depsPath));

        var target = deps.RootElement.GetProperty("targets").EnumerateObject().Single().Value;
        var core = target.EnumerateObject().Single(lib => lib.Name.StartsWith("Pernix.OutboxRelay.Core/", StringComparison.Ordinal));
        var http = target.EnumerateObject().Single(lib => lib.Name.StartsWith("Pernix.OutboxRelay.Destination.Http/", StringComparison.Ordinal));
        var coreVersion = core.Name.Split('/')[1];

        Assert.Equal(coreVersion, http.Name.Split('/')[1]);

        // No Hosting, no Destination.Kafka, no third-party package: Core is the only dependency.
        var dependencies = http.Value.GetProperty("dependencies").EnumerateObject()
            .Select(dep => (dep.Name, Version: dep.Value.GetString()))
            .ToArray();

        Assert.Equal([("Pernix.OutboxRelay.Core", coreVersion)], dependencies);
    }

    [Fact]
    public void Credentials_google_depends_on_core_and_google_apis_auth_only()
    {
        var target = Target(out var deps);
        using (deps)
        {
            var core = Library(target, "Pernix.OutboxRelay.Core");
            var google = Library(target, "Pernix.OutboxRelay.Credentials.Google");
            var coreVersion = core.Name.Split('/')[1];

            Assert.Equal(coreVersion, google.Name.Split('/')[1]);

            var dependencies = google.Value.GetProperty("dependencies").EnumerateObject()
                .Select(dep => dep.Name)
                .Order(StringComparer.Ordinal)
                .ToArray();

            Assert.Equal(["Google.Apis.Auth", "Pernix.OutboxRelay.Core"], dependencies);
            Assert.Equal(coreVersion, google.Value.GetProperty("dependencies").GetProperty("Pernix.OutboxRelay.Core").GetString());
        }
    }

    [Theory]
    [InlineData("Pernix.OutboxRelay.Core")]
    [InlineData("Pernix.OutboxRelay.Destination.Kafka")]
    [InlineData("Pernix.OutboxRelay.Destination.Http")]
    [InlineData("Pernix.OutboxRelay.Outbox.PostgreSql")]
    [InlineData("Pernix.OutboxRelay.Hosting")]
    public void Google_dependencies_stay_in_credentials_google(string package)
    {
        var target = Target(out var deps);
        using (deps)
        {
            var libraries = target.EnumerateObject().ToDictionary(lib => lib.Name.Split('/')[0], lib => lib.Value, StringComparer.Ordinal);
            var closure = Closure(libraries, package);

            Assert.Contains(package, libraries.Keys);
            Assert.DoesNotContain(closure, name => name.StartsWith("Google.Apis", StringComparison.Ordinal) || name == "Newtonsoft.Json");
        }
    }

    [Fact]
    public void Outbox_postgresql_does_not_depend_on_credentials_google()
    {
        var target = Target(out var deps);
        using (deps)
        {
            var libraries = target.EnumerateObject().ToDictionary(lib => lib.Name.Split('/')[0], lib => lib.Value, StringComparer.Ordinal);
            var closure = Closure(libraries, "Pernix.OutboxRelay.Outbox.PostgreSql");

            Assert.Contains("Pernix.OutboxRelay.Outbox.PostgreSql", libraries.Keys);
            Assert.DoesNotContain("Pernix.OutboxRelay.Credentials.Google", closure);
        }
    }

    private static HashSet<string> Closure(Dictionary<string, JsonElement> libraries, string package)
    {
        var closure = new HashSet<string>(StringComparer.Ordinal);
        var pending = new Stack<string>([package]);
        while (pending.TryPop(out var name))
        {
            if (closure.Add(name) && libraries.TryGetValue(name, out var library) && library.TryGetProperty("dependencies", out var dependencies))
            {
                foreach (var dependency in dependencies.EnumerateObject())
                {
                    pending.Push(dependency.Name);
                }
            }
        }

        return closure;
    }

    private static JsonElement Target(out JsonDocument deps)
    {
        var depsPath = Path.Combine(AppContext.BaseDirectory, $"{typeof(PackageGraphTests).Assembly.GetName().Name}.deps.json");
        deps = JsonDocument.Parse(File.ReadAllText(depsPath));
        return deps.RootElement.GetProperty("targets").EnumerateObject().Single().Value;
    }

    private static JsonProperty Library(JsonElement target, string name) =>
        target.EnumerateObject().Single(lib => lib.Name.StartsWith(name + "/", StringComparison.Ordinal));
}
