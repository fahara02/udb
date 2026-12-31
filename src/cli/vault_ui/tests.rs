use super::*;

fn words(line: &str) -> Words {
    let args: Vec<String> = line.split_whitespace().map(str::to_string).collect();
    Words::parse(
        &args,
        &["--listen", "--page-cert", "--page-key", "--public-url"],
        &[],
    )
    .expect("words")
}

#[test]
fn only_this_computer_reaches_the_page_without_https() {
    let own = reach(&words("ui")).expect("default");
    assert!(own.listen.ip().is_loopback() && !own.secure);
    assert_eq!(own.origins[0], "http://127.0.0.1:8250");
    for refused in [
        "ui --listen 0.0.0.0:8250",
        "ui --listen 0.0.0.0:8250 --public-url http://vault.example.com",
        "ui --public-url http://vault.example.com",
        "ui --listen 0.0.0.0:8250 --page-cert c.pem --page-key k.pem",
        "ui --page-cert c.pem",
        "ui --listen here",
        "ui --public-url https://vault.example.com/vault",
        "ui --public-url vault.example.com",
    ] {
        assert!(reach(&words(refused)).is_err(), "{refused}");
    }
    let proxied = reach(&words(
        "ui --listen 0.0.0.0:8250 --public-url https://Vault.example.com/",
    ))
    .expect("behind a proxy");
    assert!(proxied.secure);
    assert_eq!(proxied.origins, ["https://vault.example.com"]);
}

fn test_ui(secure: bool) -> Arc<Ui> {
    Arc::new(Ui {
        // Never connected: these requests are answered before the broker is asked.
        channel: tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy(),
        target: "127.0.0.1:1".to_string(),
        origins: vec!["http://127.0.0.1:8250".to_string()],
        secure,
        idle: Duration::from_secs(60),
        tenant: String::new(),
        project: String::new(),
        sessions: Mutex::default(),
    })
}

async fn send(
    ui: &Arc<Ui>,
    path: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, HeaderMap, String) {
    use tower::ServiceExt as _;
    let mut request = axum::http::Request::builder()
        .method(if path.starts_with("/api/") {
            "POST"
        } else {
            "GET"
        })
        .uri(path);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let request = request.body(axum::body::Body::from("{}")).expect("request");
    let response = app(ui.clone()).oneshot(request).await.expect("answer");
    let (parts, body) = response.into_parts();
    let body = axum::body::to_bytes(body, 1 << 20).await.expect("body");
    (
        parts.status,
        parts.headers,
        String::from_utf8_lossy(&body).to_string(),
    )
}

const OWN: &[(&str, &str)] = &[
    ("host", "127.0.0.1:8250"),
    ("origin", "http://127.0.0.1:8250"),
    ("content-type", "application/json"),
    ("x-udb-vault", "1"),
];

#[tokio::test]
async fn a_request_of_another_page_is_refused() {
    let ui = test_ui(false);
    assert_eq!(send(&ui, "/api/me", OWN).await.0, StatusCode::OK);
    for (name, value) in [
        ("host", "evil.example.com:8250"),
        ("origin", "http://evil.example.com"),
        ("origin", ""),
        ("content-type", "text/plain"),
        ("x-udb-vault", ""),
    ] {
        let headers: Vec<_> = OWN
            .iter()
            .map(|(own, kept)| (*own, if *own == name { value } else { *kept }))
            .collect();
        let (status, _, _) = send(&ui, "/api/me", &headers).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{name}={value}");
    }
    let (status, _, _) = send(&ui, "/", &[("host", "evil.example.com:8250")]).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn every_answer_forbids_storing_and_framing_it() {
    let ui = test_ui(true);
    for path in ["/", "/page.js", "/page.css", "/api/me", "/api/secrets"] {
        let (_, headers, _) = send(&ui, path, OWN).await;
        assert_eq!(headers["cache-control"], "no-store", "{path}");
        assert_eq!(headers["x-frame-options"], "DENY", "{path}");
        assert!(headers.contains_key("content-security-policy"), "{path}");
        assert!(headers.contains_key("strict-transport-security"), "{path}");
    }
    // The policy forbids inline code, so the page must not have any.
    for inline in [
        "<script>",
        "<style",
        " style=",
        " onclick=",
        "http://",
        "https://",
    ] {
        assert!(!PAGE.contains(inline), "{inline}");
    }
    assert!(!SCRIPT.contains("innerHTML") && !SCRIPT.contains("localStorage"));
}

#[tokio::test]
async fn a_session_needs_its_guard_and_ends_when_unused() {
    let ui = test_ui(false);
    let session = Arc::new(Mutex::new(Session {
        access_token: "a".to_string(),
        refresh_token: "r".to_string(),
        ends: Instant::now() + Duration::from_secs(600),
        last_used: Instant::now(),
        tenant: "t".to_string(),
        project: String::new(),
        user: "u".to_string(),
        guard: "g".to_string(),
    }));
    ui.sessions
        .lock()
        .await
        .insert("abc".to_string(), session.clone());
    let with = |guard: &'static str| {
        let mut headers = OWN.to_vec();
        headers[3].1 = guard;
        headers.push(("cookie", "other=1; udb_vault=abc"));
        headers
    };
    // An unknown call passes the checks and ends as "not found".
    assert_eq!(
        send(&ui, "/api/x", &with("g")).await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        send(&ui, "/api/x", &with("h")).await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(send(&ui, "/api/x", OWN).await.0, StatusCode::UNAUTHORIZED);
    let (_, _, me) = send(&ui, "/api/me", &with("1")).await;
    assert!(me.contains("\"user\":\"u\""), "{me}");
    assert!(!me.contains("refresh"), "tokens stay on the server: {me}");
    session.lock().await.last_used = Instant::now() - Duration::from_secs(61);
    assert_eq!(
        send(&ui, "/api/x", &with("g")).await.0,
        StatusCode::UNAUTHORIZED
    );
}

#[test]
fn the_cookie_cannot_be_read_by_a_script() {
    let cookie = test_ui_cookie(true);
    assert!(cookie.starts_with("__Host-udb_vault=abc; Path=/; HttpOnly; SameSite=Strict; Secure"));
    assert!(!test_ui_cookie(false).contains("Secure"));
}

fn test_ui_cookie(secure: bool) -> String {
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    let _entered = runtime.enter();
    let cookie = test_ui(secure).cookie("abc");
    cookie.to_str().expect("text").to_string()
}
