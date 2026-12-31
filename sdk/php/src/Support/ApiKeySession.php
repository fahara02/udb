<?php

declare(strict_types=1);

namespace Fahara02\UdbLaravel\Support;

use Fahara02\UdbLaravel\Exceptions\UdbRpcException;

/**
 * A service-account API key, exchanged for a short-lived bearer and kept fresh.
 *
 * The broker's native control plane refuses a raw `x-api-key`, and the bearer
 * `AuthnService.Authenticate` returns for a key has no refresh token. So the key
 * travels only inside that typed request, and this session exchanges it again
 * before the bearer expires: a call made in the last fifth of the bearer's life
 * (or within the skew of its expiry) renews it first. A PHP process makes one
 * call at a time, so one exchange serves every call that follows it. A refused
 * key (revoked, expired, unknown) is thrown to the caller at once and the old
 * bearer is dropped; the key is not tried again before a backoff (1s doubling to
 * 60s) has passed. A temporary outage keeps the bearer that is still valid.
 *
 * @internal
 */
final class ApiKeySession
{
    public const SKEW_SECONDS = 30;

    /** UNAUTHENTICATED, PERMISSION_DENIED, FAILED_PRECONDITION, INVALID_ARGUMENT, NOT_FOUND. */
    private const REFUSED = [16, 7, 9, 3, 5];

    private string $bearer = '';
    private float $expiresAt = 0.0;
    private float $renewAt = 0.0;
    private ?string $account = null;
    private int $failures = 0;
    private float $retryAt = 0.0;
    private ?UdbRpcException $lastError = null;

    /** @var array<string,true> every bearer this session has installed */
    private array $issued = [];

    private readonly \Closure $clock;

    /**
     * @param  \Closure():array{token:string, expiresAtUnix:int, account:string}  $exchange
     *         one `Authenticate` with the key; throws {@see UdbRpcException}
     * @param  (\Closure():float)|null  $clock  Unix time in seconds; null means microtime
     * @param  (\Closure(int):void)|null  $sleep  waits the given milliseconds; null means usleep
     */
    public function __construct(
        private readonly \Closure $exchange,
        private readonly int $skewSeconds = self::SKEW_SECONDS,
        ?\Closure $clock = null,
        private readonly ?\Closure $sleep = null,
    ) {
        $this->clock = $clock ?? static fn (): float => microtime(true);
    }

    /**
     * The bearer to send, exchanging the key first when it is due.
     *
     * @throws UdbRpcException when there is no valid bearer and the exchange failed
     */
    public function bearer(): string
    {
        $now = ($this->clock)();
        if ($this->usable($now) && $now < $this->renewAt) {
            return $this->bearer;
        }
        if ($this->lastError !== null && $now < $this->retryAt) {
            if ($this->usable($now)) {
                return $this->bearer;
            }
            throw $this->lastError;
        }
        try {
            // With a valid bearer in hand one attempt is enough; without one a
            // transient failure is repeated as a sign-in is.
            $this->usable($now)
                ? $this->renew()
                : SignInRetry::run(fn () => $this->renew(), $this->sleep);
        } catch (UdbRpcException $e) {
            if (in_array($e->status, self::REFUSED, true)) {
                $this->bearer = '';
            }
            $failedAt = ($this->clock)();
            $this->failures++;
            $this->retryAt = $failedAt + SignInRetry::backoffMs($this->failures) / 1000;
            $this->lastError = $e;
            if (! $this->usable($failedAt)) {
                throw $e;
            }
        }
        return $this->bearer;
    }

    /** Whether `$token` is a bearer this session installed (current or replaced). */
    public function issued(string $token): bool
    {
        return $token !== '' && isset($this->issued[$token]);
    }

    /** Why the last exchange failed; null after a successful one. */
    public function lastError(): ?UdbRpcException
    {
        return $this->lastError;
    }

    /** @return array<string,string> */
    public function __debugInfo(): array
    {
        return ['bearer' => '<redacted>'];
    }

    private function usable(float $now): bool
    {
        return $this->bearer !== '' && $now < $this->expiresAt;
    }

    private function renew(): void
    {
        $reply = ($this->exchange)();
        $now = ($this->clock)();
        $lifetime = $reply['expiresAtUnix'] - $now;
        if ($reply['token'] === '') {
            throw new UdbRpcException(status: 16, details: 'udb: exchange API key: the broker returned no bearer', rpcName: 'Authenticate');
        }
        if ($lifetime <= 0) {
            throw new UdbRpcException(status: 13, details: 'udb: exchange API key: returned bearer is expired', rpcName: 'Authenticate');
        }
        if ($this->account !== null && $this->account !== $reply['account']) {
            throw new UdbRpcException(status: 9, details: 'udb: exchange API key: the renewal verified as a different principal', rpcName: 'Authenticate');
        }
        $this->bearer = $reply['token'];
        $this->issued[$this->bearer] = true;
        $this->account = $reply['account'];
        $this->expiresAt = (float) $reply['expiresAtUnix'];
        $this->renewAt = $this->expiresAt - min(max($lifetime / 5, $this->skewSeconds), $lifetime);
        $this->failures = 0;
        $this->retryAt = 0.0;
        $this->lastError = null;
    }
}
