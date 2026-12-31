<?php

declare(strict_types=1);

namespace Fahara02\UdbLaravel;

use Fahara02\UdbLaravel\Exceptions\UdbAuthzDeniedException;
use Fahara02\UdbLaravel\Exceptions\UdbConfigurationException;
use Fahara02\UdbLaravel\Exceptions\UdbPolicyBundleSignatureException;
use Fahara02\UdbLaravel\Exceptions\UdbRpcException;
use Fahara02\UdbLaravel\Support\AuthzCache;
use Fahara02\UdbLaravel\Support\ReconnectBackoff;
use Fahara02\UdbLaravel\Support\TlsCredentials;
use Udb\Core\Authn\Services\V1\AuthnRequest;
use Udb\Core\Authn\Services\V1\AuthnResponse;
use Udb\Core\Authn\Services\V1\AuthnServiceClient;
use Udb\Core\Authn\Services\V1\ExchangeTokenForJobRequest;
use Udb\Core\Authn\Services\V1\ExchangeTokenForJobResponse;
use Udb\Core\Authn\Services\V1\LoginRequest;
use Udb\Core\Authn\Services\V1\LoginResponse;
use Udb\Core\Authz\Services\V1\AuthzRequest;
use Udb\Core\Authz\Services\V1\AuthzServiceClient;
use Udb\Core\Authz\Services\V1\BatchCheckPermissionsRequest;
use Udb\Core\Authz\Services\V1\BatchCheckPermissionsResponse;
use Udb\Core\Authz\Services\V1\Decision;
use Udb\Core\Authz\Services\V1\NativeAccessGrant;
use Udb\Core\Authz\Services\V1\NativeAccessRequest;
use Udb\Core\Authz\Services\V1\NativeAccessResponse;
use Udb\Core\Authz\Services\V1\PermissionCheck;
use Udb\Core\Authz\Services\V1\PolicyBundleRequest;
use Udb\Core\Authz\Services\V1\PolicyBundleResponse;
use Udb\Core\Authz\Services\V1\Principal;
use Udb\Core\Authz\Services\V1\ResourceRef;
use Udb\Core\Authz\Services\V1\SignedPolicyBundle;

/**
 * Hand-written auth ergonomics over the generated AuthnService / AuthzService
 * stubs, mirroring {@see UdbClient}'s metadata + unary-invoke convention
 * (item 109). Share a single instance per request; bind the request context
 * with {@see bindContext()} (the Laravel middleware does this automatically).
 */
class UdbAuthClient
{
    private ?UdbMetadata $boundContext = null;
    private ?AuthnServiceClient $authn = null;
    private ?AuthzServiceClient $authz = null;
    private readonly AuthzCache $cache;
    private ?\Closure $credentialResolver = null;

    /** @param array{endpoint:string, tls?: array{enabled?:bool, root_certs?:?string}, deadline_ms?: int, authz_cache_ttl_ms?: int, policy_bundle_secret?: ?string} $config */
    public function __construct(private readonly array $config)
    {
        if (! \extension_loaded('grpc')) {
            throw new UdbConfigurationException('The "grpc" PHP extension is required for UDB auth.');
        }
        if (trim((string) ($config['endpoint'] ?? '')) === '') {
            throw new UdbConfigurationException('UDB endpoint is not configured (set UDB_ENDPOINT).');
        }
        $defaultTtl = (int) ceil(((int) ($config['authz_cache_ttl_ms'] ?? 0)) / 1000);
        $this->cache = new AuthzCache($defaultTtl > 0 ? $defaultTtl : 0);
    }

    /** Direct access to the in-process authorization decision cache. */
    public function authzCache(): AuthzCache
    {
        return $this->cache;
    }

    public function bindContext(UdbMetadata $metadata): void
    {
        $this->boundContext = $metadata;
    }

    /**
     * Let the owner of a self-renewing credential ({@see UdbProject} with an API
     * key) replace the bearer in the metadata of each call.
     *
     * @param  (\Closure(UdbMetadata):UdbMetadata)|null  $resolver
     */
    public function resolveCredentialWith(?\Closure $resolver): void
    {
        $this->credentialResolver = $resolver;
    }

    private function current(UdbMetadata $metadata): UdbMetadata
    {
        return $this->credentialResolver === null ? $metadata : ($this->credentialResolver)($metadata);
    }

    private function context(?UdbMetadata $metadata): UdbMetadata
    {
        $meta = $metadata ?? $this->boundContext;
        if ($meta === null) {
            throw new UdbConfigurationException('No UDB request context is bound; pass metadata or call bindContext().');
        }
        return $this->current($meta);
    }

    // ── Authentication ──────────────────────────────────────────────────────
    public function authenticate(AuthnRequest $request, ?UdbMetadata $metadata = null): AuthnResponse
    {
        return $this->invoke('Authenticate', fn (array $md, array $o) => $this->authn()->Authenticate($request, $md, $o), $metadata, AuthnResponse::class);
    }

    public function authenticateBearer(string $token, ?UdbMetadata $metadata = null): AuthnResponse
    {
        $meta = $this->context($metadata);
        return $this->authenticate(
            (new AuthnRequest())->setBearerToken($token)->setTenantHint($meta->tenantId)->setProjectHint($meta->projectId ?? ''),
            $metadata,
        );
    }

    public function authenticateApiKey(string $apiKey, ?UdbMetadata $metadata = null): AuthnResponse
    {
        $meta = $this->context($metadata);
        return $this->authenticate(
            (new AuthnRequest())->setApiKey($apiKey)->setTenantHint($meta->tenantId)->setProjectHint($meta->projectId ?? ''),
            $metadata,
        );
    }

    /**
     * Forward an already-authenticated Laravel/app identity to UDB as an
     * external principal (JSON claims or a verified token). UDB maps the claims
     * to a principal; UDB policy — not the app's roles — decides authorization.
     */
    public function authenticateExternal(string $token, string $providerId = 'laravel', ?UdbMetadata $metadata = null): AuthnResponse
    {
        $meta = $this->context($metadata);
        return $this->authenticate(
            (new AuthnRequest())->setExternalProviderId($providerId)->setExternalToken($token)
                ->setTenantHint($meta->tenantId)->setProjectHint($meta->projectId ?? ''),
            $metadata,
        );
    }

    /**
     * Password login (`AuthnService.Login`). Returns `LoginResponse` with the
     * short-lived `access_token` + `refresh_token`. Tenant/project hints flow
     * from the bound context.
     */
    public function login(
        string $username,
        string $password,
        string $totpCode = '',
        string $mfaOtpId = '',
        ?UdbMetadata $metadata = null,
    ): LoginResponse {
        $meta = $this->context($metadata);
        $request = (new LoginRequest())
            ->setUsername($username)
            ->setPassword($password)
            ->setTotpCode($totpCode)
            ->setMfaOtpId($mfaOtpId)
            ->setTenantHint($meta->tenantId)
            ->setProjectHint($meta->projectId ?? '');

        return $this->invoke('Login', fn (array $md, array $o) => $this->authn()->Login($request, $md, $o), $metadata, LoginResponse::class);
    }

    /**
     * Canonical naming-contract alias of {@see login()} (`auth->loginSession`,
     * parity with TS `auth.loginSession` / Python `auth.login_session` / Go
     * `Auth.LoginSession`). Same single `AuthnService.Login` RPC — no hidden
     * round trips. `login()` stays as the established name.
     */
    public function loginSession(
        string $username,
        string $password,
        string $totpCode = '',
        string $mfaOtpId = '',
        ?UdbMetadata $metadata = null,
    ): LoginResponse {
        return $this->login($username, $password, $totpCode, $mfaOtpId, $metadata);
    }

    // ── Delegated job tokens ──────────────────────────────────────────────────
    /**
     * Exchange a user's current access token for a delegated job token
     * (`AuthnService.ExchangeTokenForJob`), so a durable job (an export, a
     * report, a nightly sync) acts for that user after the user's own
     * short-lived token expired. Call it with the SERVICE's own bearer on the
     * metadata (a service account whose grant holds `udb:token:delegate`, in the
     * user's tenant); the broker refuses any other caller, and any subject token
     * that is not a valid user access token of that tenant, with
     * PERMISSION_DENIED ({@see UdbRpcException}).
     *
     * The token names the user as subject and the service as actor, carries
     * `$purpose` and `$jobId`, and lives at most `$ttlSeconds` (0 = the broker's
     * maximum, UDB_DELEGATED_TOKEN_MAX_TTL, 24 hours by default). It has no
     * refresh token, cannot be exchanged again, and stops working as soon as the
     * user, the token or the service's grant is revoked: see
     * {@see UdbRpcException::isTokenExpired()} and
     * {@see UdbRpcException::isTokenRevoked()}.
     *
     * @throws UdbConfigurationException when a required argument is blank or $ttlSeconds is negative
     * @throws UdbRpcException           when the broker refuses the exchange
     */
    public function exchangeTokenForJob(
        string $subjectToken,
        string $purpose,
        string $jobId,
        int $ttlSeconds = 0,
        ?UdbMetadata $metadata = null,
    ): DelegatedJobToken {
        $request = self::jobTokenRequest($subjectToken, $purpose, $jobId, $ttlSeconds);
        $response = $this->invoke(
            'ExchangeTokenForJob',
            fn (array $md, array $o) => $this->authn()->ExchangeTokenForJob($request, $md, $o),
            $metadata,
            ExchangeTokenForJobResponse::class,
        );

        return self::delegatedJobToken($response, $jobId);
    }

    /** @internal Builds and checks the request; public for the unit tests only. */
    public static function jobTokenRequest(string $subjectToken, string $purpose, string $jobId, int $ttlSeconds): ExchangeTokenForJobRequest
    {
        if (trim($subjectToken) === '') {
            throw new UdbConfigurationException('exchangeTokenForJob: subjectToken is required');
        }
        if (trim($jobId) === '') {
            throw new UdbConfigurationException('exchangeTokenForJob: jobId is required');
        }
        if (trim($purpose) === '') {
            throw new UdbConfigurationException('exchangeTokenForJob: purpose is required');
        }
        if ($ttlSeconds < 0) {
            throw new UdbConfigurationException('exchangeTokenForJob: ttlSeconds must not be negative');
        }

        return (new ExchangeTokenForJobRequest())
            ->setSubjectToken($subjectToken)
            ->setPurpose($purpose)
            ->setJobId($jobId)
            ->setTtlSeconds($ttlSeconds);
    }

    /** @internal Maps the response; public for the unit tests only. */
    public static function delegatedJobToken(ExchangeTokenForJobResponse $response, string $jobId): DelegatedJobToken
    {
        if ($response->getAccessToken() === '') {
            throw new UdbConfigurationException("exchangeTokenForJob: the broker returned no token for job {$jobId}");
        }

        return new DelegatedJobToken(
            accessToken: $response->getAccessToken(),
            jti: $response->getJti(),
            expiresAtUnix: (int) $response->getExpiresAtUnix(),
            subject: $response->getSubject(),
            actor: $response->getActor(),
            purpose: $response->getPurpose(),
            jobId: $response->getJobId(),
            scopes: array_values(array_map('strval', iterator_to_array($response->getScopes()))),
            tenantId: $response->getTenantId(),
            projectId: $response->getProjectId(),
        );
    }

    // ── Authorization ─────────────────────────────────────────────────────────
    public function authorize(AuthzRequest $request, ?UdbMetadata $metadata = null): Decision
    {
        $resp = $this->invoke('Authorize', fn (array $md, array $o) => $this->authz()->Authorize($request, $md, $o), $metadata, \Udb\Core\Authz\Services\V1\AuthzResponse::class);
        return $resp->getDecision() ?? new Decision();
    }

    /**
     * Returns [bool allowed, Decision] for the request principal on a resource.
     *
     * `requested_scopes` is populated on the AuthzRequest from the explicit
     * `$scopes` argument when given, otherwise from the bound metadata scopes —
     * achieving parity with the Go/Python/TypeScript `can()` implementations.
     * Decisions are served from (and stored in) the server-TTL'd AuthzCache.
     *
     * @param  list<string>|null  $scopes
     * @return array{0: bool, 1: Decision}
     */
    public function can(ResourceRef $resource, string $action, string $purpose = '', ?UdbMetadata $metadata = null, ?array $scopes = null): array
    {
        $decision = $this->decide($resource, $action, $purpose, $metadata, $scopes);
        return [$decision->getAllowed(), $decision];
    }

    /**
     * Core decision path shared by {@see can()}, {@see require()}, and
     * {@see explain()}: builds the AuthzRequest with requested_scopes, consults
     * the cache, falls back to the Authorize RPC, then caches the result.
     *
     * @param  list<string>|null  $scopes
     */
    private function decide(ResourceRef $resource, string $action, string $purpose, ?UdbMetadata $metadata, ?array $scopes): Decision
    {
        $meta = $this->context($metadata);
        $requestedScopes = $scopes ?? ($meta->scopes ?? []);
        $effectivePurpose = $purpose !== '' ? $purpose : $meta->purpose;

        $principalId = ($meta->userId ?? '') !== '' ? (string) $meta->userId : (string) ($meta->serviceIdentity ?? '');
        $cacheKey = AuthzCache::key(
            $principalId,
            $meta->tenantId,
            $meta->projectId ?? '',
            self::resourceKey($resource),
            $action,
            $effectivePurpose,
            $requestedScopes,
        );
        $cached = $this->cache->get($cacheKey);
        if ($cached !== null) {
            return $cached;
        }

        $principal = (new Principal())
            ->setUserId($meta->userId ?? '')
            ->setServiceIdentity($meta->serviceIdentity ?? '')
            ->setTenantId($meta->tenantId)
            ->setProjectId($meta->projectId ?? '')
            ->setScopes($meta->scopes ?? []);
        $request = (new AuthzRequest())
            ->setPrincipal($principal)
            ->setTenantId($meta->tenantId)
            ->setProjectId($meta->projectId ?? '')
            ->setResource($resource)
            ->setAction($action)
            ->setPurpose($effectivePurpose)
            ->setRequestedScopes($requestedScopes);
        $decision = $this->authorize($request, $metadata);
        $this->cache->put($cacheKey, $decision);
        return $decision;
    }

    /**
     * Authorize and throw {@see UdbAuthzDeniedException} on deny. On allow,
     * returns the {@see Decision} for callers that want the matched policy
     * ids / required scopes.
     *
     * @param  list<string>|null  $scopes
     */
    public function require(ResourceRef $resource, string $action, string $purpose = '', ?UdbMetadata $metadata = null, ?array $scopes = null): Decision
    {
        $decision = $this->decide($resource, $action, $purpose, $metadata, $scopes);
        if (! $decision->getAllowed()) {
            throw new UdbAuthzDeniedException(
                resource: self::resourceKey($resource),
                action: $action,
                decision: $decision,
                purpose: $purpose,
            );
        }
        return $decision;
    }

    /**
     * Return the {@see Decision} for a check without throwing — the
     * non-raising counterpart to {@see require()}, for UIs that gate features
     * on `->getAllowed()` and surface `->getDenyReason()`.
     *
     * @param  list<string>|null  $scopes
     */
    public function explain(ResourceRef $resource, string $action, string $purpose = '', ?UdbMetadata $metadata = null, ?array $scopes = null): Decision
    {
        return $this->decide($resource, $action, $purpose, $metadata, $scopes);
    }

    /**
     * Batch many object/action checks in a single BatchCheckPermissions RPC.
     * Each input is `['object' => string, 'action' => string]`; the returned
     * map is `"object:action" => bool` exactly as the broker keys its results.
     *
     * @param  list<array{object:string, action:string}>  $checks
     * @return array<string, bool>
     */
    public function batchCan(array $checks, ?UdbMetadata $metadata = null): array
    {
        $meta = $this->context($metadata);
        $userId = ($meta->userId ?? '') !== '' ? (string) $meta->userId : (string) ($meta->serviceIdentity ?? '');

        $permChecks = [];
        foreach ($checks as $check) {
            $permChecks[] = (new PermissionCheck())
                ->setObject((string) $check['object'])
                ->setAction((string) $check['action']);
        }
        $request = (new BatchCheckPermissionsRequest())
            ->setUserId($userId)
            ->setDomain($meta->tenantId)
            ->setChecks($permChecks);

        /** @var BatchCheckPermissionsResponse $resp */
        $resp = $this->invoke('BatchCheckPermissions', fn (array $md, array $o) => $this->authz()->BatchCheckPermissions($request, $md, $o), $metadata, BatchCheckPermissionsResponse::class);

        $out = [];
        foreach ($resp->getResults() as $key => $allowed) {
            $out[(string) $key] = (bool) $allowed;
        }
        return $out;
    }

    /**
     * Grant a role permission on a resource/action. Emits EXACTLY one
     * `AuthzService.CreatePolicyRule` RPC (no hidden List/Get) — naming-contract
     * `authz->allowRole(role, {resource, action})`, parity with TS/Python/Go.
     * `role` becomes the policy `subject`, `resource` the `object`, `action` the
     * `action`; `effect` defaults to `ALLOW`. Tenant/project default to the
     * bound metadata. Returns the typed `CreatePolicyRuleResponse`.
     *
     * @param  array{resource:string, action:string, effect?:string}  $grant
     */
    public function allowRole(
        string $role,
        array $grant,
        ?UdbMetadata $metadata = null,
    ): \Udb\Core\Authz\Services\V1\CreatePolicyRuleResponse {
        $meta = $this->context($metadata);
        $request = (new \Udb\Core\Authz\Services\V1\CreatePolicyRuleRequest())
            ->setSubject($role)
            ->setObject((string) $grant['resource'])
            ->setAction((string) $grant['action'])
            ->setEffect(self::policyEffect((string) ($grant['effect'] ?? 'ALLOW')))
            ->setDomain($meta->tenantId)
            ->setTenantId($meta->tenantId)
            ->setProjectId($meta->projectId ?? '');

        return $this->invoke(
            'CreatePolicyRule',
            fn (array $md, array $o) => $this->authz()->CreatePolicyRule($request, $md, $o),
            $metadata,
            \Udb\Core\Authz\Services\V1\CreatePolicyRuleResponse::class,
        );
    }

    /**
     * Bind a subject (user/principal) to a role. Emits EXACTLY one
     * `AuthzService.AssignRole` RPC (no hidden List/Get) — naming-contract
     * `authz->bindRole(subject, role)`, parity with TS/Python/Go. `subject` is
     * sent as both `user_id` and `principal_id`; `role` as `role_id`.
     * Tenant/domain default to the bound metadata. Returns the typed
     * `AssignRoleResponse`.
     */
    public function bindRole(
        string $subject,
        string $role,
        ?UdbMetadata $metadata = null,
    ): \Udb\Core\Authz\Services\V1\AssignRoleResponse {
        $meta = $this->context($metadata);
        $request = (new \Udb\Core\Authz\Services\V1\AssignRoleRequest())
            ->setUserId($subject)
            ->setPrincipalId($subject)
            ->setRoleId($role)
            ->setDomain($meta->tenantId)
            ->setTenantId($meta->tenantId)
            ->setProjectId($meta->projectId ?? '');

        return $this->invoke(
            'AssignRole',
            fn (array $md, array $o) => $this->authz()->AssignRole($request, $md, $o),
            $metadata,
            \Udb\Core\Authz\Services\V1\AssignRoleResponse::class,
        );
    }

    /**
     * Map a friendly effect string ("ALLOW"/"DENY", case-insensitive, with or
     * without the `POLICY_EFFECT_` prefix) to the {@see \Udb\Core\Authz\Entity\V1\PolicyEffect}
     * enum int. Unknown/empty defaults to ALLOW (the contract default for
     * {@see allowRole()}).
     */
    private static function policyEffect(string $effect): int
    {
        $normalized = strtoupper(trim($effect));
        if ($normalized === '' || $normalized === 'ALLOW' || $normalized === 'POLICY_EFFECT_ALLOW') {
            return \Udb\Core\Authz\Entity\V1\PolicyEffect::POLICY_EFFECT_ALLOW;
        }
        if ($normalized === 'DENY' || $normalized === 'POLICY_EFFECT_DENY') {
            return \Udb\Core\Authz\Entity\V1\PolicyEffect::POLICY_EFFECT_DENY;
        }

        return \Udb\Core\Authz\Entity\V1\PolicyEffect::POLICY_EFFECT_ALLOW;
    }

    /** Stable string identity for a ResourceRef, used in the cache key. */
    private static function resourceKey(ResourceRef $r): string
    {
        return implode(':', [
            $r->getResourceType(),
            $r->getMessageType(),
            $r->getBackend(),
            $r->getInstance(),
            $r->getSchema(),
            $r->getTable(),
            $r->getCollection(),
            $r->getBucket(),
            $r->getPath(),
            $r->getResourceId(),
            $r->getResourceName(),
        ]);
    }

    // ── Stage 2: native database fast-path access (item 138) ──────────────────
    /**
     * Authorize and, when allowed, return the native-access grant (restricted
     * role + scoped DSN + RLS session variables). Returns null when access is
     * allowed but no grant was minted; throws on deny.
     */
    public function nativeAccess(ResourceRef $resource, string $action, string $purpose = '', ?UdbMetadata $metadata = null, ?array $scopes = null): ?NativeAccessGrant
    {
        $meta = $this->context($metadata);
        $requestedScopes = $scopes ?? ($meta->scopes ?? []);
        $principal = (new Principal())
            ->setUserId($meta->userId ?? '')
            ->setServiceIdentity($meta->serviceIdentity ?? '')
            ->setTenantId($meta->tenantId)
            ->setProjectId($meta->projectId ?? '')
            ->setScopes($meta->scopes ?? []);
        $request = (new NativeAccessRequest())
            ->setPrincipal($principal)
            ->setTenantId($meta->tenantId)
            ->setProjectId($meta->projectId ?? '')
            ->setResource($resource)
            ->setAction($action)
            ->setPurpose($purpose !== '' ? $purpose : $meta->purpose)
            ->setRequestedScopes($requestedScopes);
        /** @var NativeAccessResponse $resp */
        $resp = $this->invoke('GetNativeAccess', fn (array $md, array $o) => $this->authz()->GetNativeAccess($request, $md, $o), $metadata, NativeAccessResponse::class);
        $decision = $resp->getDecision();
        if ($decision !== null && ! $decision->getAllowed()) {
            throw new UdbRpcException(status: 7, details: 'udb: native access denied: '.$decision->getDenyReason(), raw: null, rpcName: 'GetNativeAccess');
        }
        return $resp->getGrant();
    }

    // ── Stage 2: signed policy bundle (item 140) ──────────────────────────────
    /**
     * Fetch the tenant/project-scoped {@see SignedPolicyBundle}. When a bundle
     * secret is configured (`policy_bundle_secret` in config), the bundle's
     * HMAC-SHA256 signature is verified before it is returned; a mismatch
     * raises {@see UdbPolicyBundleSignatureException} so an unverified bundle is
     * never handed back for local `can()` evaluation (fail-closed).
     */
    public function getPolicyBundle(?UdbMetadata $metadata = null): ?SignedPolicyBundle
    {
        $meta = $this->context($metadata);
        $request = (new PolicyBundleRequest())->setTenantId($meta->tenantId)->setProjectId($meta->projectId ?? '');
        /** @var PolicyBundleResponse $resp */
        $resp = $this->invoke('GetPolicyBundle', fn (array $md, array $o) => $this->authz()->GetPolicyBundle($request, $md, $o), $metadata, PolicyBundleResponse::class);
        $bundle = $resp->getBundle();

        $secret = (string) ($this->config['policy_bundle_secret'] ?? '');
        if ($bundle !== null && $secret !== '' && ! $this->verifyPolicyBundle($bundle, $secret)) {
            throw new UdbPolicyBundleSignatureException(
                keyId: (string) $bundle->getKeyId(),
                algorithm: (string) $bundle->getAlgorithm(),
            );
        }

        return $bundle;
    }

    /**
     * Verify a {@see SignedPolicyBundle}'s signature by recomputing the keyed
     * HMAC over the raw `bundle` payload and constant-time comparing it to the
     * signature the broker emitted.
     *
     * The broker signs with `lowercase-hex(HMAC-SHA256(secret, bundle))` (see
     * `runtime::authz::bundle`). Although the proto comment labels `signature`
     * as Base64, the server emits lowercase hex; we match the server.
     *
     * Uses {@see hash_equals()} for a timing-safe comparison so a partial-match
     * oracle cannot be built from response timing.
     */
    public function verifyPolicyBundle(SignedPolicyBundle $signed, string $secret): bool
    {
        if ($secret === '') {
            return false;
        }
        $expected = hash_hmac('sha256', (string) $signed->getBundle(), $secret);

        return hash_equals($expected, (string) $signed->getSignature());
    }

    /**
     * Run a transaction on a PDO connection opened with the grant DSN, applying
     * the grant's app.current_* session variables so RLS sees the broker's
     * request context. Commits on success, rolls back on error.
     *
     * @template T
     * @param  callable(\PDO):T  $fn
     * @return T
     */
    public static function withNativeTx(\PDO $pdo, NativeAccessGrant $grant, callable $fn): mixed
    {
        $pdo->beginTransaction();
        try {
            $stmt = $pdo->prepare('SELECT set_config(?, ?, true)');
            foreach ($grant->getSessionVariables() as $key => $value) {
                $stmt->execute([$key, $value]);
            }
            $result = $fn($pdo);
            $pdo->commit();
            return $result;
        } catch (\Throwable $e) {
            $pdo->rollBack();
            throw $e;
        }
    }

    // ── Internals ───────────────────────────────────────────────────────────
    private function authn(): AuthnServiceClient
    {
        return $this->authn ??= new AuthnServiceClient((string) $this->config['endpoint'], $this->channelOptions());
    }

    private function authz(): AuthzServiceClient
    {
        return $this->authz ??= new AuthzServiceClient((string) $this->config['endpoint'], $this->channelOptions());
    }

    /** @return array<string,mixed> */
    private function channelOptions(): array
    {
        return ReconnectBackoff::apply(['credentials' => TlsCredentials::channelCredentials((array) ($this->config['tls'] ?? []))]);
    }

    /**
     * @template T of object
     * @param  callable(array<string,list<string>>, array<string,mixed>):mixed  $invoker
     * @param  class-string<T>  $responseClass
     * @return T
     */
    private function invoke(string $rpcName, callable $invoker, ?UdbMetadata $metadata, string $responseClass): object
    {
        $meta = $this->context($metadata);
        $deadlineMs = (int) ($this->config['deadline_ms'] ?? 30_000);
        $opts = $deadlineMs > 0 ? ['timeout' => $deadlineMs * 1000] : [];
        /** @var \Grpc\UnaryCall $call */
        $call = $invoker($meta->toGrpcMetadata(), $opts);
        [$response, $status] = $call->wait();
        $code = is_object($status) ? ($status->code ?? -1) : ($status['code'] ?? -1);
        if ($code !== 0) {
            throw UdbRpcException::fromGrpcStatus($status, $rpcName);
        }
        if (! $response instanceof $responseClass) {
            throw new UdbRpcException(status: 13, details: "UDB {$rpcName} returned an unexpected response type", raw: $status, rpcName: $rpcName);
        }
        return $response;
    }
}
