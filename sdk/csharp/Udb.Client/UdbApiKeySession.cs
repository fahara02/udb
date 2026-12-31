using Grpc.Core;
using AuthnV1 = Udb.Core.Authn.Services.V1;

namespace Udb.Client;

/// <summary>
/// A service-account API key, exchanged for a short-lived bearer and kept fresh.
/// </summary>
/// <remarks>
/// The broker's native control plane refuses a raw <c>x-api-key</c>, and the
/// bearer <c>AuthnService.Authenticate</c> returns for a key has no refresh
/// token. So the key travels only inside that typed request, and this session
/// exchanges it again before the bearer expires: a call made in the last fifth
/// of the bearer's life (or within the skew of its expiry) renews it first, and
/// concurrent calls share one exchange. A refused key (revoked, expired,
/// unknown) is thrown to the caller at once and the old bearer is dropped; the
/// key is not tried again before a backoff (1s doubling to 60s) has passed. A
/// temporary outage keeps the bearer that is still valid.
/// </remarks>
public sealed class UdbApiKeySession
{
    /// <summary>How long before expiry the bearer is renewed at the latest.</summary>
    public static readonly TimeSpan DefaultSkew = TimeSpan.FromSeconds(30);

    private static readonly TimeSpan ExchangeTimeout = TimeSpan.FromSeconds(30);

    private readonly AuthnV1.AuthnService.AuthnServiceClient _authn;
    private readonly UdbMetadata _configured;
    private readonly string _apiKey;
    private readonly TimeSpan _skew;
    private readonly Action<AuthnV1.Principal>? _onExchange;
    private readonly object _gate = new();

    // All guarded by _gate.
    private string _bearer = "";
    private DateTimeOffset _expiresAt;
    private DateTimeOffset _renewAt;
    private AuthnV1.Principal? _principal;
    private int _failures;
    private DateTimeOffset _retryAt;
    private RpcException? _lastError;

    /// <param name="channel">Reaches the listener that serves AuthnService (the native listener).</param>
    /// <param name="metadata">Supplies the tenant and project hints, the requested scopes and the audit fields.</param>
    /// <param name="apiKey">The service-account key.</param>
    /// <param name="skew">Renew this long before expiry, or in the last fifth of the bearer's life when that is earlier.</param>
    /// <param name="onExchange">Told the verified principal after every successful exchange.</param>
    public UdbApiKeySession(
        ChannelBase channel,
        UdbMetadata metadata,
        string apiKey,
        TimeSpan? skew = null,
        Action<AuthnV1.Principal>? onExchange = null)
    {
        _authn = new AuthnV1.AuthnService.AuthnServiceClient(channel);
        _configured = metadata;
        _apiKey = apiKey;
        _skew = skew ?? DefaultSkew;
        _onExchange = onExchange;
    }

    /// <summary>The principal the broker verified for the key; null before the first exchange.</summary>
    public AuthnV1.Principal? Principal
    {
        get { lock (_gate) { return _principal; } }
    }

    /// <summary>Why the last exchange failed; null after a successful one.</summary>
    public RpcException? LastError
    {
        get { lock (_gate) { return _lastError; } }
    }

    /// <summary>The bearer to send, exchanging the key first when it is due.</summary>
    /// <exception cref="RpcException">There is no valid bearer and the exchange failed.</exception>
    public string AccessToken()
    {
        // Holding the gate across the exchange is what makes it single-flighted.
        lock (_gate)
        {
            var now = DateTimeOffset.UtcNow;
            if (Usable(now) && now < _renewAt)
            {
                return _bearer;
            }
            if (_lastError is not null && now < _retryAt)
            {
                return Usable(now) ? _bearer : throw new RpcException(_lastError.Status);
            }
            var attempts = Usable(now) ? 1 : UdbProject.LoginAttempts;
            try
            {
                ExchangeWithRetry(attempts);
                return _bearer;
            }
            catch (RpcException err)
            {
                if (Refused(err.StatusCode))
                {
                    _bearer = "";
                }
                var failedAt = DateTimeOffset.UtcNow;
                _failures++;
                _retryAt = failedAt + UdbProject.LoginBackoff(_failures);
                _lastError = err;
                if (Usable(failedAt))
                {
                    return _bearer;
                }
                throw;
            }
        }
    }

    private bool Usable(DateTimeOffset now) => _bearer.Length > 0 && now < _expiresAt;

    private void ExchangeWithRetry(int attempts)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                Exchange();
                return;
            }
            catch (RpcException err) when (attempt < attempts && UdbProject.TransientSignInFailure(err.StatusCode))
            {
                Thread.Sleep(UdbProject.LoginBackoff(attempt));
            }
        }
    }

    private void Exchange()
    {
        // The key is in the request body; no credential header goes with it.
        var headers = global::Udb.Client.Generated.UdbRequestContext.Ensure(new Metadata
        {
            { "x-tenant-id", _configured.TenantId },
            { "x-purpose", _configured.Purpose },
            { "x-correlation-id", _configured.CorrelationId },
            { "x-udb-project-id", _configured.ProjectId },
            { "x-udb-client-catalog-version", _configured.ClientCatalogVersion },
        });
        var request = new AuthnV1.AuthnRequest
        {
            ApiKey = _apiKey,
            TenantHint = _configured.TenantId,
            ProjectHint = _configured.ProjectId,
        };
        request.RequestedScopes.AddRange(_configured.Scopes);
        var reply = _authn.Authenticate(request, headers, DateTime.UtcNow + ExchangeTimeout);

        if (string.IsNullOrWhiteSpace(reply.AccessToken) || reply.Principal is null)
        {
            throw new RpcException(new Status(StatusCode.Unauthenticated,
                "udb: exchange API key: the broker returned no bearer or no verified principal "
                + "(is the key active and bound to a service account grant?)"));
        }
        var now = DateTimeOffset.UtcNow;
        var expires = DateTimeOffset.FromUnixTimeSeconds(reply.ExpiresAtUnix);
        var lifetime = expires - now;
        if (lifetime <= TimeSpan.Zero)
        {
            throw new RpcException(new Status(StatusCode.Internal,
                "udb: exchange API key: returned bearer is expired"));
        }
        var verified = reply.Principal;
        if (_principal is not null
            && (_principal.PrincipalId != verified.PrincipalId
                || _principal.Subject != verified.Subject
                || _principal.AccountKind != verified.AccountKind))
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition,
                "udb: exchange API key: the renewal verified as a different principal"));
        }
        var lead = TimeSpan.FromTicks(Math.Min(Math.Max(lifetime.Ticks / 5, _skew.Ticks), lifetime.Ticks));
        _bearer = reply.AccessToken;
        _expiresAt = expires;
        _renewAt = expires - lead;
        _principal = verified;
        _failures = 0;
        _retryAt = default;
        _lastError = null;
        _onExchange?.Invoke(verified);
    }

    /// <summary>Whether the broker refused the key itself, as opposed to failing to answer.</summary>
    private static bool Refused(StatusCode code) =>
        code is StatusCode.Unauthenticated or StatusCode.PermissionDenied or StatusCode.FailedPrecondition
            or StatusCode.InvalidArgument or StatusCode.NotFound;
}
