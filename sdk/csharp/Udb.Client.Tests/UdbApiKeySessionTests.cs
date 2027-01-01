// The API key session against the in-process fake broker.

using Grpc.Core;
using Xunit;
using AuthnV1 = Udb.Core.Authn.Services.V1;

namespace Udb.Client.Tests;

/// <summary>Tests that fill the process-wide thread pool run alone.</summary>
[CollectionDefinition("thread pool", DisableParallelization = true)]
public sealed class ThreadPoolTests
{
}

[Collection("thread pool")]
public sealed class UdbApiKeySessionTests
{
    /// <summary>Longer than the fake's bearer life, so every call is due for renewal.</summary>
    private static readonly TimeSpan AlwaysDue = TimeSpan.FromHours(2);

    private sealed class Fake : IAsyncDisposable
    {
        private int _exchanges;

        public RestartBroker Broker { get; } = new();

        public volatile StatusCode Refusal = StatusCode.OK;

        /// <summary>When set, an exchange is answered only after this is released.</summary>
        public volatile ManualResetEventSlim? Hold;

        public int Exchanges => Volatile.Read(ref _exchanges);

        public static async Task<Fake> StartAsync()
        {
            var fake = new Fake();
            fake.Broker.OnAuthenticate = () =>
            {
                var n = Interlocked.Increment(ref fake._exchanges);
                Thread.Sleep(50); // long enough for concurrent callers to pile up
                fake.Hold?.Wait(TimeSpan.FromSeconds(10));
                if (fake.Refusal != StatusCode.OK)
                {
                    return (fake.Refusal, null);
                }
                return (StatusCode.OK, new AuthnV1.AuthnResponse
                {
                    AccessToken = $"access-{n}",
                    ExpiresAtUnix = DateTimeOffset.UtcNow.ToUnixTimeSeconds() + 3600,
                    Principal = new AuthnV1.Principal
                    {
                        PrincipalId = "svc-1",
                        Subject = "svc-1",
                        TenantId = "tenant-canonical",
                        ProjectId = "project-canonical",
                    },
                });
            };
            await fake.Broker.StartAsync();
            return fake;
        }

        public ValueTask DisposeAsync() => Broker.DisposeAsync();
    }

    private static UdbApiKeySession Session(Fake fake, TimeSpan? skew = null)
        => new(
            UdbChannel.ForAddress(fake.Broker.Address),
            new UdbMetadata("tenant-alias", "unit", "corr-1", Array.Empty<string>(), ""),
            "key-1",
            skew);

    [Fact]
    public async Task ManyCallsMakeOneExchange()
    {
        await using var fake = await Fake.StartAsync();
        var session = Session(fake);
        var tokens = await Task.WhenAll(
            Enumerable.Range(0, 32).Select(_ => Task.Run(session.AccessToken)));
        Assert.All(tokens, token => Assert.Equal("access-1", token));
        Assert.Equal(1, fake.Exchanges);
    }

    [Fact]
    public async Task ManyAsyncCallsHoldNoThread()
    {
        await using var fake = await Fake.StartAsync();
        var session = Session(fake);
        var calls = Task.WhenAll(
            Enumerable.Range(0, 500).Select(_ => Task.Run(() => session.AccessTokenAsync())));
        Assert.Same(calls, await Task.WhenAny(calls, Task.Delay(TimeSpan.FromSeconds(10))));
        Assert.All(await calls, token => Assert.Equal("access-1", token));
        Assert.Equal(1, fake.Exchanges);
    }

    [Fact]
    public async Task ACancelledWaitLeavesTheExchangeToTheOthers()
    {
        await using var fake = await Fake.StartAsync();
        fake.Hold = new ManualResetEventSlim();
        var session = Session(fake);
        var other = session.AccessTokenAsync();
        using var stop = new CancellationTokenSource();
        var cancelled = session.AccessTokenAsync(stop.Token);
        stop.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cancelled);
        fake.Hold.Set();
        Assert.Equal("access-1", await other);
        Assert.Equal(1, fake.Exchanges);
    }

    [Fact]
    public async Task ACallDuringARenewalUsesTheValidBearer()
    {
        await using var fake = await Fake.StartAsync();
        var session = Session(fake, AlwaysDue);
        Assert.Equal("access-1", session.AccessToken());
        fake.Hold = new ManualResetEventSlim();
        var renewing = Task.Run(session.AccessToken);
        while (fake.Exchanges < 2)
        {
            await Task.Delay(5);
        }
        Assert.Equal("access-1", session.AccessToken());
        fake.Hold.Set();
        Assert.Equal("access-2", await renewing);
        Assert.Equal(2, fake.Exchanges);
    }

    [Fact]
    public async Task TheBearerIsRenewedAgainAndAgain()
    {
        await using var fake = await Fake.StartAsync();
        var session = Session(fake, AlwaysDue);
        for (var n = 1; n <= 4; n++)
        {
            Assert.Equal($"access-{n}", session.AccessToken());
        }
        Assert.Equal(4, fake.Exchanges);
    }

    [Fact]
    public async Task ARevokedKeyFailsClearlyAndIsNotRetriedInALoop()
    {
        await using var fake = await Fake.StartAsync();
        var session = Session(fake, AlwaysDue);
        session.AccessToken();
        fake.Refusal = StatusCode.Unauthenticated;
        for (var i = 0; i < 5; i++)
        {
            var err = Assert.Throws<RpcException>(() => session.AccessToken());
            Assert.Equal(StatusCode.Unauthenticated, err.StatusCode);
            Assert.Contains("revoked", err.Status.Detail);
        }
        Assert.Equal(2, fake.Exchanges);
    }

    [Fact]
    public async Task ATemporaryOutageKeepsTheValidBearer()
    {
        await using var fake = await Fake.StartAsync();
        var session = Session(fake, AlwaysDue);
        session.AccessToken();
        fake.Refusal = StatusCode.Unavailable;
        for (var i = 0; i < 5; i++)
        {
            Assert.Equal("access-1", session.AccessToken());
        }
        Assert.Equal(2, fake.Exchanges);
        Assert.Equal(StatusCode.Unavailable, session.LastError!.StatusCode);
        fake.Refusal = StatusCode.OK;
        await Task.Delay(1100); // past the first backoff
        Assert.Equal("access-3", session.AccessToken());
        Assert.Null(session.LastError);
    }

    [Fact]
    public async Task AProjectWithAnApiKeyExchangesItOnceAndSendsTheBearer()
    {
        await using var fake = await Fake.StartAsync();
        await using var project = UdbProject.Open(new UdbProjectConfig
        {
            Target = fake.Broker.Address,
            TenantId = "tenant-alias",
            ApiKey = "key-1",
        });
        var headers = project.Headers();
        Assert.Equal("Bearer access-1", headers.GetValue("authorization"));
        Assert.Null(headers.GetValue("x-api-key"));
        Assert.Equal("tenant-canonical", headers.GetValue("x-tenant-id"));
        Assert.Equal(1, fake.Exchanges);
    }
}
