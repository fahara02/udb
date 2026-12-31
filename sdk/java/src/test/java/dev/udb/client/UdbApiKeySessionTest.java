package dev.udb.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.udb.core.authn.services.v1.AuthnRequest;
import com.udb.core.authn.services.v1.AuthnResponse;
import com.udb.core.authn.services.v1.AuthnServiceGrpc;
import com.udb.core.authn.services.v1.Principal;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.InsecureServerCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The API key session against a fake broker that serves AuthnService.Authenticate. */
final class UdbApiKeySessionTest {
  /** Longer than the fake's bearer life, so every call is due for renewal. */
  private static final Duration ALWAYS_DUE = Duration.ofHours(2);

  private final AtomicInteger exchanges = new AtomicInteger();
  private volatile Status refusal;
  private Server server;
  private ManagedChannel channel;

  private final class Authn extends AuthnServiceGrpc.AuthnServiceImplBase {
    @Override
    public void authenticate(AuthnRequest request, StreamObserver<AuthnResponse> response) {
      int n = exchanges.incrementAndGet();
      try {
        Thread.sleep(50); // long enough for concurrent callers to pile up
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
      }
      Status refused = refusal;
      if (refused != null) {
        response.onError(refused.asRuntimeException());
        return;
      }
      response.onNext(
          AuthnResponse.newBuilder()
              .setAccessToken("access-" + n)
              .setExpiresAtUnix(System.currentTimeMillis() / 1000 + 3600)
              .setPrincipal(
                  Principal.newBuilder()
                      .setPrincipalId("svc-1")
                      .setSubject("svc-1")
                      .setTenantId("tenant-canonical")
                      .setProjectId("project-canonical"))
              .build());
      response.onCompleted();
    }
  }

  @BeforeEach
  void start() throws Exception {
    server =
        Grpc.newServerBuilderForPort(0, InsecureServerCredentials.create())
            .addService(new Authn())
            .build()
            .start();
    channel =
        Grpc.newChannelBuilder("localhost:" + server.getPort(), InsecureChannelCredentials.create())
            .build();
  }

  @AfterEach
  void stop() throws InterruptedException {
    channel.shutdownNow();
    server.shutdownNow();
    server.awaitTermination(5, TimeUnit.SECONDS);
  }

  private UdbApiKeySession session(Duration skew) {
    UdbMetadata metadata =
        new UdbMetadata("tenant-alias", "unit", "", List.of(), "", "", "default", "");
    return new UdbApiKeySession(channel, metadata, "key-1", skew, null);
  }

  @Test
  void manyCallsMakeOneExchange() throws Exception {
    UdbApiKeySession session = session(UdbApiKeySession.DEFAULT_SKEW);
    ExecutorService pool = Executors.newFixedThreadPool(16);
    try {
      List<Future<String>> calls = new ArrayList<>();
      for (int i = 0; i < 32; i++) {
        calls.add(pool.submit(session::accessToken));
      }
      for (Future<String> call : calls) {
        assertEquals("access-1", call.get(10, TimeUnit.SECONDS));
      }
    } finally {
      pool.shutdownNow();
    }
    assertEquals(1, exchanges.get());
  }

  @Test
  void theBearerIsRenewedAgainAndAgain() {
    UdbApiKeySession session = session(ALWAYS_DUE);
    for (int n = 1; n <= 4; n++) {
      assertEquals("access-" + n, session.accessToken());
    }
    assertEquals(4, exchanges.get());
  }

  @Test
  void aRevokedKeyFailsClearlyAndIsNotRetriedInALoop() {
    UdbApiKeySession session = session(ALWAYS_DUE);
    session.accessToken();
    refusal = Status.UNAUTHENTICATED.withDescription("api key is revoked");
    for (int i = 0; i < 5; i++) {
      StatusRuntimeException err =
          assertThrows(StatusRuntimeException.class, session::accessToken);
      assertEquals(Status.Code.UNAUTHENTICATED, err.getStatus().getCode());
      assertTrue(err.getStatus().getDescription().contains("revoked"), err.toString());
    }
    assertEquals(2, exchanges.get());
  }

  @Test
  void aTemporaryOutageKeepsTheValidBearer() throws InterruptedException {
    UdbApiKeySession session = session(ALWAYS_DUE);
    session.accessToken();
    refusal = Status.UNAVAILABLE.withDescription("broker is restarting");
    for (int i = 0; i < 5; i++) {
      assertEquals("access-1", session.accessToken());
    }
    assertEquals(2, exchanges.get());
    assertEquals(Status.Code.UNAVAILABLE, session.lastError().getCode());
    refusal = null;
    Thread.sleep(1100); // past the first backoff
    assertEquals("access-3", session.accessToken());
    assertNull(session.lastError());
  }

  @Test
  void aProjectWithAnApiKeyExchangesItOnceAndSendsTheBearer() {
    try (UdbProject project =
        UdbProject.open(
            UdbProjectConfig.builder()
                .target("localhost:" + server.getPort())
                .tenantId("tenant-alias")
                .apiKey("key-1")
                .build())) {
      assertEquals("access-1", project.credentials().bearerToken());
      assertEquals("", project.credentials().apiKey());
      assertEquals("tenant-canonical", project.metadata().tenantId());
      assertEquals(1, exchanges.get());
    }
  }
}
