package dev.udb.client;

/**
 * Mutable, thread-safe holder for the per-call auth credentials (bearer token
 * and API key). A single instance is shared across all of a {@link UdbProject}'s
 * stubs through the dynamic header interceptor built by
 * {@link UdbClient#credentialInterceptor(UdbMetadata, UdbCredentials)}, so a
 * refreshed token reaches every outbound call without rebuilding channels or
 * stubs (mirrors the TypeScript {@code core.setCredentials} hot-swap).
 *
 * <p>With a {@link UdbApiKeySession} attached, the bearer is the session's (renewed
 * before it expires) and no API key is sent. Setting a credential detaches it.
 */
public final class UdbCredentials {
  private volatile String bearerToken;
  private volatile String apiKey;
  private volatile UdbApiKeySession session;

  public UdbCredentials(String bearerToken, String apiKey) {
    this.bearerToken = bearerToken == null ? "" : bearerToken;
    this.apiKey = apiKey == null ? "" : apiKey;
  }

  /** Seed a holder from a metadata record's static credentials. */
  static UdbCredentials fromMetadata(UdbMetadata metadata) {
    return new UdbCredentials(metadata.bearerToken(), metadata.apiKey());
  }

  /** The bearer to send now; with a session this may exchange the key first and throw. */
  public String bearerToken() {
    UdbApiKeySession current = session;
    return current == null ? bearerToken : current.accessToken();
  }

  public String apiKey() {
    return session == null ? apiKey : "";
  }

  /** Send the bearer {@code session} keeps fresh instead of a static credential. */
  public void useApiKeySession(UdbApiKeySession session) {
    this.bearerToken = "";
    this.apiKey = "";
    this.session = session;
  }

  /** The attached API key session, or null. */
  public UdbApiKeySession apiKeySession() {
    return session;
  }

  /** Replace the bearer token, keeping the API key. */
  public void setBearerToken(String bearerToken) {
    this.bearerToken = bearerToken == null ? "" : bearerToken;
    this.session = null;
  }

  /** Replace the API key, keeping the bearer token. */
  public void setApiKey(String apiKey) {
    this.apiKey = apiKey == null ? "" : apiKey;
    this.session = null;
  }

  /** Replace both bearer token and API key. */
  public void set(String bearerToken, String apiKey) {
    setBearerToken(bearerToken);
    setApiKey(apiKey);
  }
}
