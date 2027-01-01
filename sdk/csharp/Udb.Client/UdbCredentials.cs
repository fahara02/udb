namespace Udb.Client;

/// <summary>
/// Mutable, thread-safe holder for the per-call auth credentials (bearer token
/// and API key). A single instance is shared across a <see cref="UdbProject"/>'s
/// clients (data, auth, control-plane, storage, asset, WebRTC), so a refreshed
/// token reaches every outbound call without rebuilding channels or clients —
/// the C# analogue of the TypeScript <c>core.setCredentials</c> hot-swap.
/// </summary>
public sealed class UdbCredentials
{
    private volatile string _bearerToken;
    private volatile string _apiKey;
    private volatile UdbApiKeySession? _session;

    public UdbCredentials(string bearerToken = "", string apiKey = "")
    {
        _bearerToken = bearerToken ?? "";
        _apiKey = apiKey ?? "";
    }

    /// <summary>
    /// Current bearer token (empty when unset). With an API key session attached
    /// this is the session's bearer, and reading it may exchange the key first
    /// and throw <see cref="Grpc.Core.RpcException"/>.
    /// </summary>
    public string BearerToken => _session?.AccessToken() ?? _bearerToken;

    /// <summary>
    /// Exchange the attached session's key now when it is due, without holding a
    /// thread. <see cref="BearerToken"/> then answers at once.
    /// </summary>
    public Task RenewAsync(CancellationToken ct = default)
        => _session?.AccessTokenAsync(ct) ?? Task.CompletedTask;

    /// <summary>Current API key (empty when unset, or when a session holds it).</summary>
    public string ApiKey => _session is null ? _apiKey : "";

    /// <summary>The attached API key session, or null.</summary>
    public UdbApiKeySession? ApiKeySession => _session;

    /// <summary>
    /// Send the bearer <paramref name="session"/> keeps fresh instead of a static
    /// credential. Setting a credential afterwards detaches it.
    /// </summary>
    public void UseApiKeySession(UdbApiKeySession session)
    {
        _bearerToken = "";
        _apiKey = "";
        _session = session;
    }

    /// <summary>Replace both bearer token and API key.</summary>
    public void Set(string? bearerToken, string? apiKey)
    {
        _bearerToken = bearerToken ?? "";
        _apiKey = apiKey ?? "";
        _session = null;
    }

    /// <summary>Replace just the bearer token (keeps the API key).</summary>
    public void SetBearerToken(string? bearerToken)
    {
        _bearerToken = bearerToken ?? "";
        _session = null;
    }

    /// <summary>Replace just the API key (keeps the bearer token).</summary>
    public void SetApiKey(string? apiKey)
    {
        _apiKey = apiKey ?? "";
        _session = null;
    }
}
