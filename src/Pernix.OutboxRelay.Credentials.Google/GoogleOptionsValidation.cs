namespace Pernix.OutboxRelay.Credentials.Google;

// Rules shared by every Google token provider kind. Texts are part of the configuration contract.
internal static class GoogleOptionsValidation
{
    public static void Validate(string? principal, string[]? scopes, string path, List<string> failures)
    {
        if (principal is not null && string.IsNullOrWhiteSpace(principal))
        {
            failures.Add($"{path}.Principal: must not be empty");
        }

        if (scopes is not null)
        {
            for (var i = 0; i < scopes.Length; i++)
            {
                if (!Uri.TryCreate(scopes[i], UriKind.Absolute, out var scope) || scope.Scheme != Uri.UriSchemeHttps)
                {
                    failures.Add($"{path}.Scopes[{i}]: must be an absolute https URI");
                }
            }
        }
    }
}
