package dev.udb.client;

import com.udb.core.authn.services.v1.AuthnRequest;
import com.udb.core.authn.services.v1.AuthnResponse;
import com.udb.core.authn.services.v1.AuthnServiceGrpc;
import com.udb.core.authn.services.v1.Principal;
import io.grpc.Channel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.MetadataUtils;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * A service-account API key, exchanged for a short-lived bearer and kept fresh.
 *
 * <p>The broker's native control plane refuses a raw {@code x-api-key}, and the bearer
 * {@code AuthnService.Authenticate} returns for a key has no refresh token. So the key travels only
 * inside that typed request, and this session exchanges it again before the bearer expires:
 *
 * <ul>
 *   <li>a call made in the last fifth of the bearer's life (or within the skew of its expiry)
 *       renews it first;
 *   <li>concurrent calls share one exchange;
 *   <li>a refused key (revoked, expired, unknown) is thrown to the caller at once and the old bearer
 *       is dropped; the key is not tried again before a backoff (1s doubling to 60s) has passed, and
 *       calls in between are refused locally;
 *   <li>a temporary outage keeps the bearer that is still valid.
 * </ul>
 */
public final class UdbApiKeySession {
  /** How long before expiry the bearer is renewed at the latest. */
  public static final Duration DEFAULT_SKEW = Duration.ofSeconds(30);

  private static final long EXCHANGE_TIMEOUT_SECONDS = 30;

  private final AuthnServiceGrpc.AuthnServiceBlockingStub authn;
  private final UdbMetadata configured;
  private final String apiKey;
  private final long skewMillis;
  private final Consumer<Principal> onExchange;

  // All guarded by this.
  private String bearer = "";
  private long expiresAtMillis;
  private long renewAtMillis;
  private Principal principal;
  private int failures;
  private long retryAtMillis;
  private Status lastError;

  /**
   * @param channel reaches the listener that serves AuthnService (the native listener)
   * @param metadata supplies the tenant and project hints, the requested scopes and the audit fields
   */
  public UdbApiKeySession(Channel channel, UdbMetadata metadata, String apiKey) {
    this(channel, metadata, apiKey, DEFAULT_SKEW, null);
  }

  /**
   * @param skew renew this long before expiry, or in the last fifth of the bearer's life when that
   *     is earlier
   * @param onExchange told the verified principal after every successful exchange; may be null
   */
  public UdbApiKeySession(
      Channel channel,
      UdbMetadata metadata,
      String apiKey,
      Duration skew,
      Consumer<Principal> onExchange) {
    this.authn = AuthnServiceGrpc.newBlockingStub(channel);
    this.configured = metadata;
    this.apiKey = apiKey;
    this.skewMillis = skew.toMillis();
    this.onExchange = onExchange;
  }

  /**
   * The bearer to send, exchanging the key first when it is due.
   *
   * @throws StatusRuntimeException when there is no valid bearer and the exchange failed
   */
  public synchronized String accessToken() {
    long now = System.currentTimeMillis();
    if (usable(now) && now < renewAtMillis) {
      return bearer;
    }
    if (lastError != null && now < retryAtMillis) {
      if (usable(now)) {
        return bearer;
      }
      throw lastError.asRuntimeException();
    }
    int attempts = usable(now) ? 1 : UdbProject.LOGIN_ATTEMPTS;
    try {
      exchangeWithRetry(attempts);
      return bearer;
    } catch (StatusRuntimeException err) {
      if (refused(err.getStatus().getCode())) {
        bearer = "";
      }
      long failedAt = System.currentTimeMillis();
      failures++;
      retryAtMillis = failedAt + UdbProject.loginBackoffMillis(failures);
      lastError = err.getStatus();
      if (usable(failedAt)) {
        return bearer;
      }
      throw err;
    }
  }

  /** The principal the broker verified for the key; null before the first exchange. */
  public synchronized Principal principal() {
    return principal;
  }

  /** When the current bearer expires, in epoch milliseconds; 0 when there is none. */
  public synchronized long expiresAtMillis() {
    return bearer.isEmpty() ? 0 : expiresAtMillis;
  }

  /** Why the last exchange failed; null after a successful one. */
  public synchronized Status lastError() {
    return lastError;
  }

  private boolean usable(long now) {
    return !bearer.isEmpty() && now < expiresAtMillis;
  }

  private void exchangeWithRetry(int attempts) {
    for (int attempt = 1; ; attempt++) {
      try {
        exchange();
        return;
      } catch (StatusRuntimeException err) {
        if (attempt >= attempts
            || !UdbProject.transientSignInFailure(err.getStatus().getCode())) {
          throw err;
        }
        try {
          Thread.sleep(UdbProject.loginBackoffMillis(attempt));
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw err;
        }
      }
    }
  }

  private void exchange() {
    AuthnResponse reply =
        authn
            .withDeadlineAfter(EXCHANGE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
            // The key is in the request body; no credential header goes with it.
            .withInterceptors(
                MetadataUtils.newAttachHeadersInterceptor(UdbClient.headers(configured, "", "")))
            .authenticate(
                AuthnRequest.newBuilder()
                    .setApiKey(apiKey)
                    .setTenantHint(configured.tenantId())
                    .setProjectHint(configured.projectId())
                    .addAllRequestedScopes(configured.scopes())
                    .build());
    if (reply.getAccessToken().isBlank() || !reply.hasPrincipal()) {
      throw Status.UNAUTHENTICATED
          .withDescription(
              "udb: exchange API key: the broker returned no bearer or no verified principal (is the"
                  + " key active and bound to a service account grant?)")
          .asRuntimeException();
    }
    long now = System.currentTimeMillis();
    long expires = TimeUnit.SECONDS.toMillis(reply.getExpiresAtUnix());
    long lifetime = expires - now;
    if (lifetime <= 0) {
      throw Status.INTERNAL
          .withDescription("udb: exchange API key: returned bearer is expired")
          .asRuntimeException();
    }
    Principal verified = reply.getPrincipal();
    if (principal != null && !sameAccount(principal, verified)) {
      throw Status.FAILED_PRECONDITION
          .withDescription(
              "udb: exchange API key: the renewal verified as a different principal")
          .asRuntimeException();
    }
    bearer = reply.getAccessToken();
    expiresAtMillis = expires;
    renewAtMillis = expires - Math.min(Math.max(lifetime / 5, skewMillis), lifetime);
    principal = verified;
    failures = 0;
    retryAtMillis = 0;
    lastError = null;
    if (onExchange != null) {
      onExchange.accept(verified);
    }
  }

  private static boolean sameAccount(Principal first, Principal renewed) {
    return first.getPrincipalId().equals(renewed.getPrincipalId())
        && first.getSubject().equals(renewed.getSubject())
        && first.getAccountKindValue() == renewed.getAccountKindValue();
  }

  /** Whether the broker refused the key itself, as opposed to failing to answer. */
  private static boolean refused(Status.Code code) {
    return code == Status.Code.UNAUTHENTICATED
        || code == Status.Code.PERMISSION_DENIED
        || code == Status.Code.FAILED_PRECONDITION
        || code == Status.Code.INVALID_ARGUMENT
        || code == Status.Code.NOT_FOUND;
  }
}
