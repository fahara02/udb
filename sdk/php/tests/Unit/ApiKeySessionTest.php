<?php

declare(strict_types=1);

use Fahara02\UdbLaravel\Exceptions\UdbRpcException;
use Fahara02\UdbLaravel\Support\ApiKeySession;

/*
 * The API key session against a fake broker. The grpc extension hosts no server,
 * so the fake answers at the exchange itself, with a clock the test moves.
 */

function fakeKeyBroker(): object
{
    return new class {
        public float $now = 1_000_000.0;

        public int $exchanges = 0;

        /** gRPC code every exchange fails with; 0 accepts. */
        public int $refusal = 0;

        public function session(): ApiKeySession
        {
            return new ApiKeySession(
                exchange: function (): array {
                    $this->exchanges++;
                    if ($this->refusal !== 0) {
                        $why = $this->refusal === 16 ? 'api key is revoked' : 'broker is restarting';
                        throw new UdbRpcException(status: $this->refusal, details: $why, rpcName: 'Authenticate');
                    }

                    return [
                        'token' => "access-{$this->exchanges}",
                        'expiresAtUnix' => (int) $this->now + 1000,
                        'account' => 'svc-1|svc-1|2',
                    ];
                },
                clock: fn (): float => $this->now,
                sleep: fn (int $ms) => null,
            );
        }
    };
}

it('makes one exchange for many calls', function () {
    $broker = fakeKeyBroker();
    $session = $broker->session();
    for ($i = 0; $i < 32; $i++) {
        expect($session->bearer())->toBe('access-1');
    }
    expect($broker->exchanges)->toBe(1);
});

it('renews before expiry, again and again', function () {
    $broker = fakeKeyBroker();
    $session = $broker->session();
    expect($session->bearer())->toBe('access-1');
    for ($n = 2; $n <= 5; $n++) {
        $broker->now += 850; // in the last fifth of a 1000s life
        expect($session->bearer())->toBe("access-{$n}");
    }
    expect($broker->exchanges)->toBe(5)
        ->and($session->issued('access-1'))->toBeTrue()
        ->and($session->issued('someone-else'))->toBeFalse();
});

it('fails a revoked key clearly and does not retry it in a loop', function () {
    $broker = fakeKeyBroker();
    $session = $broker->session();
    $session->bearer();
    $broker->refusal = 16;
    $broker->now += 850;
    for ($i = 0; $i < 5; $i++) {
        $err = null;
        try {
            $session->bearer();
        } catch (UdbRpcException $e) {
            $err = $e;
        }
        expect($err?->status)->toBe(16)
            ->and($err->getMessage())->toContain('revoked');
    }
    expect($broker->exchanges)->toBe(2);
});

it('keeps the valid bearer through a temporary outage', function () {
    $broker = fakeKeyBroker();
    $session = $broker->session();
    $session->bearer();
    $broker->refusal = 14;
    $broker->now += 850;
    for ($i = 0; $i < 5; $i++) {
        expect($session->bearer())->toBe('access-1');
    }
    expect($broker->exchanges)->toBe(2)
        ->and($session->lastError()?->status)->toBe(14);
    $broker->refusal = 0;
    $broker->now += 2; // past the first backoff
    expect($session->bearer())->toBe('access-3')
        ->and($session->lastError())->toBeNull();
});
