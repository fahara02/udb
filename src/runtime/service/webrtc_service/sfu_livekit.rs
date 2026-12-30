//! LiveKit-backed SFU bridge.
//!
//! The broker does not proxy LiveKit media. It mints short-lived LiveKit access
//! tokens bound to the verified UDB tenant/room/peer tuple and uses LiveKit's
//! RoomService API for lifecycle hooks when `http-client` is available.

use jsonwebtoken::{Algorithm, EncodingKey, Header};
use serde::Serialize;

use super::{SfuBridge, SfuJoinToken, SfuParticipant};

#[derive(Clone)]
pub(crate) struct LiveKitSfuBridge {
    /// Where the broker reaches LiveKit.
    url: String,
    /// Where the clients reach it: what a join hands out.
    public_url: String,
    api_key: String,
    api_secret: String,
}

impl std::fmt::Debug for LiveKitSfuBridge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LiveKitSfuBridge")
            .field("url", &self.url)
            .field("public_url", &self.public_url)
            .field("api_key", &self.api_key)
            .field("api_secret", &"[redacted]")
            .finish()
    }
}

#[derive(Serialize)]
struct LiveKitClaims<'a> {
    iss: &'a str,
    sub: &'a str,
    exp: i64,
    nbf: i64,
    video: LiveKitVideoGrant<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    metadata: Option<&'a str>,
}

#[derive(Serialize)]
struct LiveKitVideoGrant<'a> {
    #[serde(rename = "roomJoin", skip_serializing_if = "is_false")]
    room_join: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    room: Option<&'a str>,
    #[serde(rename = "canPublish", skip_serializing_if = "is_false")]
    can_publish: bool,
    #[serde(rename = "canSubscribe", skip_serializing_if = "is_false")]
    can_subscribe: bool,
    #[serde(rename = "roomAdmin", skip_serializing_if = "is_false")]
    room_admin: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// UDB_LIVEKIT_ALLOW_INSECURE is a local-test escape hatch: production refuses
/// it so a plaintext LiveKit URL (which carries signed room tokens) cannot ship.
fn refuse_insecure_in_production(allow_insecure: bool, production: bool) -> Result<(), String> {
    if allow_insecure && production {
        return Err(
            "UDB_LIVEKIT_ALLOW_INSECURE is refused under UDB_ENV=production; use an https:// or \
             wss:// UDB_LIVEKIT_URL and unset UDB_LIVEKIT_ALLOW_INSECURE"
                .to_string(),
        );
    }
    Ok(())
}

impl LiveKitSfuBridge {
    pub(crate) fn from_env() -> Result<Option<Self>, String> {
        let url = std::env::var("UDB_LIVEKIT_URL").ok();
        let api_key = std::env::var("UDB_LIVEKIT_API_KEY").ok();
        let api_secret = std::env::var("UDB_LIVEKIT_API_SECRET").ok();
        let public_url = std::env::var("UDB_LIVEKIT_PUBLIC_URL")
            .ok()
            .filter(|url| !url.trim().is_empty());
        let allow_insecure = env_bool("UDB_LIVEKIT_ALLOW_INSECURE");
        if url.as_deref().unwrap_or("").trim().is_empty()
            && api_key.as_deref().unwrap_or("").trim().is_empty()
            && api_secret.as_deref().unwrap_or("").trim().is_empty()
        {
            return Ok(None);
        }
        let url = required("UDB_LIVEKIT_URL", url)?;
        let api_key = required("UDB_LIVEKIT_API_KEY", api_key)?;
        let api_secret = required("UDB_LIVEKIT_API_SECRET", api_secret)?;
        refuse_insecure_in_production(
            allow_insecure,
            crate::runtime::security::udb_env_is_production(),
        )?;
        Self::configured(url, public_url, api_key, api_secret, allow_insecure).map(Some)
    }

    /// Tokens and room control go to `url`, so it is encrypted unless it stays on
    /// this machine; clients come from anywhere, so theirs always is.
    fn configured(
        url: String,
        public_url: Option<String>,
        api_key: String,
        api_secret: String,
        allow_insecure: bool,
    ) -> Result<Self, String> {
        let clean = |url: &str| url.trim().trim_end_matches('/').to_string();
        let url = clean(&url);
        let local_only =
            public_url.is_some() && crate::runtime::transport_policy::is_local_url(&url);
        check_url("UDB_LIVEKIT_URL", &url, allow_insecure || local_only)?;
        let public_url = match public_url {
            Some(public_url) => {
                let public_url = clean(&public_url);
                check_url("UDB_LIVEKIT_PUBLIC_URL", &public_url, allow_insecure)?;
                public_url
            }
            None => url.clone(),
        };
        Ok(Self {
            url,
            public_url,
            api_key: api_key.trim().to_string(),
            api_secret: api_secret.trim().to_string(),
        })
    }

    #[cfg(test)]
    pub(crate) fn for_test(url: &str, api_key: &str, api_secret: &str) -> Self {
        Self::configured(
            url.to_string(),
            None,
            api_key.to_string(),
            api_secret.to_string(),
            false,
        )
        .expect("test LiveKit config")
    }

    #[cfg(test)]
    pub(crate) fn for_test_insecure(url: &str, api_key: &str, api_secret: &str) -> Self {
        Self::configured(
            url.to_string(),
            None,
            api_key.to_string(),
            api_secret.to_string(),
            true,
        )
        .expect("test insecure LiveKit config")
    }

    #[cfg(feature = "http-client")]
    fn room_service_base(&self) -> String {
        if let Some(rest) = self.url.strip_prefix("wss://") {
            format!("https://{rest}")
        } else if let Some(rest) = self.url.strip_prefix("ws://") {
            format!("http://{rest}")
        } else {
            self.url.clone()
        }
        .trim_end_matches('/')
        .to_string()
    }

    fn participant_identity(tenant_id: &str, room_id: &str, peer_id: &str) -> String {
        format!(
            "udb:{}:{}:{}",
            tenant_id.trim(),
            room_id.trim(),
            peer_id.trim()
        )
    }

    /// `guest` is there only for a guest: their name is what they typed.
    fn participant_metadata(
        tenant_id: &str,
        room_id: &str,
        participant: SfuParticipant<'_>,
    ) -> String {
        let mut metadata = serde_json::json!({
            "tenant_id": tenant_id.trim(),
            "room_id": room_id.trim(),
            "peer_id": participant.peer_id.trim(),
        });
        if participant.guest {
            metadata["guest"] = true.into();
        }
        metadata.to_string()
    }

    fn sign_token(
        &self,
        subject: &str,
        ttl_seconds: i64,
        now_unix: i64,
        grant: LiveKitVideoGrant<'_>,
        name: Option<&str>,
        metadata: Option<&str>,
    ) -> Result<SfuJoinToken, String> {
        let ttl_seconds = ttl_seconds.max(1);
        let claims = LiveKitClaims {
            iss: &self.api_key,
            sub: subject,
            exp: now_unix + ttl_seconds,
            nbf: now_unix.saturating_sub(5),
            video: grant,
            name,
            metadata,
        };
        let token = jsonwebtoken::encode(
            &Header::new(Algorithm::HS256),
            &claims,
            &EncodingKey::from_secret(self.api_secret.as_bytes()),
        )
        .map_err(|err| format!("LiveKit token signing failed: {err}"))?;
        Ok(SfuJoinToken {
            url: self.public_url.clone(),
            token,
            expires_at: claims.exp,
        })
    }

    fn join_token(
        &self,
        tenant_id: &str,
        room_id: &str,
        participant: SfuParticipant<'_>,
        ttl_seconds: i64,
        now_unix: i64,
    ) -> Result<SfuJoinToken, String> {
        let identity = Self::participant_identity(tenant_id, room_id, participant.peer_id);
        let metadata = Self::participant_metadata(tenant_id, room_id, participant);
        self.sign_token(
            &identity,
            ttl_seconds,
            now_unix,
            LiveKitVideoGrant {
                room_join: true,
                room: Some(room_id.trim()),
                can_publish: true,
                can_subscribe: true,
                room_admin: false,
            },
            Some(participant.display_name.trim()).filter(|name| !name.is_empty()),
            Some(&metadata),
        )
    }

    #[cfg(feature = "http-client")]
    fn admin_token(&self, room_id: &str, now_unix: i64) -> Result<String, String> {
        let token = self.sign_token(
            "udb:sfu-admin",
            300,
            now_unix,
            LiveKitVideoGrant {
                room_join: false,
                room: Some(room_id.trim()),
                can_publish: false,
                can_subscribe: false,
                room_admin: true,
            },
            None,
            None,
        )?;
        Ok(token.token)
    }

    #[cfg(feature = "http-client")]
    async fn post_room_service(
        &self,
        method: &str,
        room_id: &str,
        body: serde_json::Value,
    ) -> Result<(), String> {
        self.call_room_service(method, room_id, body)
            .await
            .map(|_| ())
            .map_err(|(_, message)| message)
    }

    /// The answer's body, or the HTTP status (0 = no answer) and what went wrong.
    #[cfg(feature = "http-client")]
    async fn call_room_service(
        &self,
        method: &str,
        room_id: &str,
        body: serde_json::Value,
    ) -> Result<String, (u16, String)> {
        let token = self
            .admin_token(room_id, chrono::Utc::now().timestamp())
            .map_err(|err| (0, err))?;
        let url = format!(
            "{}/twirp/livekit.RoomService/{method}",
            self.room_service_base()
        );
        let response = reqwest::Client::new()
            .post(url)
            .timeout(std::time::Duration::from_secs(10))
            .bearer_auth(token)
            .json(&body)
            .send()
            .await
            .map_err(|err| (0, format!("LiveKit {method} request failed: {err}")))?;
        let status = response.status();
        let body = response
            .text()
            .await
            .map_err(|err| (0, format!("LiveKit {method} answer was cut off: {err}")))?;
        if status.is_success() {
            return Ok(body);
        }
        Err((
            status.as_u16(),
            format!("LiveKit {method} failed with HTTP {status}: {body}"),
        ))
    }
}

/// The peer ids in a ListParticipants answer: identities under `prefix`
/// (`udb:<tenant>:<room>:`); other participants are not UDB's.
#[cfg(feature = "http-client")]
fn peers_in_answer(
    answer: &str,
    prefix: &str,
) -> Result<std::collections::HashSet<String>, String> {
    let answer: serde_json::Value = serde_json::from_str(answer)
        .map_err(|err| format!("LiveKit ListParticipants answer is not JSON: {err}"))?;
    Ok(answer
        .get("participants")
        .and_then(|list| list.as_array())
        .into_iter()
        .flatten()
        .filter_map(|participant| participant.get("identity")?.as_str())
        .filter_map(|identity| identity.strip_prefix(prefix))
        .map(str::to_string)
        .collect())
}

fn check_url(setting: &str, url: &str, allow_plaintext: bool) -> Result<(), String> {
    if url.starts_with("https://") || url.starts_with("wss://") {
        return Ok(());
    }
    if !url.starts_with("http://") && !url.starts_with("ws://") {
        return Err(format!("{setting} must use https:// or wss://"));
    }
    if allow_plaintext {
        return Ok(());
    }
    Err(format!(
        "{setting} uses plaintext; set UDB_LIVEKIT_ALLOW_INSECURE=1 only for local LiveKit tests. \
         A LiveKit on the broker's own machine may be plaintext when UDB_LIVEKIT_PUBLIC_URL is \
         the wss:// address its clients use"
    ))
}

fn required(name: &str, value: Option<String>) -> Result<String, String> {
    value
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .ok_or_else(|| format!("{name} is required when LiveKit SFU is configured"))
}

#[async_trait::async_trait]
impl SfuBridge for LiveKitSfuBridge {
    async fn accept_offer(
        &self,
        _room_id: &str,
        _peer_id: &str,
        _offer_sdp: &str,
    ) -> Result<String, String> {
        Err(
            "LiveKit uses client-side WebRTC join tokens; UDB does not proxy SDP offers"
                .to_string(),
        )
    }

    async fn mint_join_token(
        &self,
        tenant_id: &str,
        room_id: &str,
        participant: SfuParticipant<'_>,
        ttl_seconds: i64,
        now_unix: i64,
    ) -> Result<Option<SfuJoinToken>, String> {
        self.join_token(tenant_id, room_id, participant, ttl_seconds, now_unix)
            .map(Some)
    }

    fn reports_presence(&self) -> bool {
        cfg!(feature = "http-client")
    }

    async fn connected_peers(
        &self,
        tenant_id: &str,
        room_id: &str,
    ) -> Result<Option<std::collections::HashSet<String>>, String> {
        #[cfg(feature = "http-client")]
        {
            let answer = match self
                .call_room_service(
                    "ListParticipants",
                    room_id,
                    serde_json::json!({ "room": room_id }),
                )
                .await
            {
                Ok(answer) => answer,
                // LiveKit has no such room (any more): nobody is in it.
                Err((404, message)) if message.contains("not_found") => {
                    return Ok(Some(Default::default()));
                }
                Err((_, message)) => return Err(message),
            };
            return peers_in_answer(&answer, &Self::participant_identity(tenant_id, room_id, ""))
                .map(Some);
        }
        #[cfg(not(feature = "http-client"))]
        {
            let _ = (tenant_id, room_id);
            Ok(None)
        }
    }

    async fn register_published_track(
        &self,
        _room_id: &str,
        _peer_id: &str,
        _track_id: &str,
        _kind: &str,
    ) -> Result<(), String> {
        Ok(())
    }

    async fn unregister_track(&self, _track_id: &str) -> Result<(), String> {
        Ok(())
    }

    async fn kick_peer(&self, tenant_id: &str, room_id: &str, peer_id: &str) -> Result<(), String> {
        #[cfg(feature = "http-client")]
        {
            let identity = Self::participant_identity(tenant_id, room_id, peer_id);
            return self
                .post_room_service(
                    "RemoveParticipant",
                    room_id,
                    serde_json::json!({
                        "room": room_id,
                        "identity": identity,
                    }),
                )
                .await;
        }
        #[cfg(not(feature = "http-client"))]
        {
            let _ = (tenant_id, room_id, peer_id);
            Err("LiveKit peer kick requires the http-client feature".to_string())
        }
    }

    async fn close_room_hook(&self, room_id: &str) -> Result<(), String> {
        #[cfg(feature = "http-client")]
        {
            return self
                .post_room_service(
                    "DeleteRoom",
                    room_id,
                    serde_json::json!({ "room": room_id }),
                )
                .await;
        }
        #[cfg(not(feature = "http-client"))]
        {
            let _ = room_id;
            Err("LiveKit room close requires the http-client feature".to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode};
    use serde::Deserialize;

    #[derive(Clone, Debug, Deserialize)]
    struct DecodedClaims {
        name: String,
        iss: String,
        sub: String,
        exp: i64,
        video: serde_json::Value,
        metadata: String,
    }

    #[tokio::test]
    async fn livekit_join_token_binds_tenant_room_and_peer() {
        let bridge = LiveKitSfuBridge::for_test("wss://livekit.example", "api-key", "secret");
        let token = bridge
            .mint_join_token(
                "tenant-a",
                "room-a",
                SfuParticipant {
                    peer_id: "peer-a",
                    display_name: " Rina ",
                    guest: false,
                },
                60,
                1_700_000_000,
            )
            .await
            .expect("token minted")
            .expect("LiveKit bridge returns a token");

        assert_eq!(token.url, "wss://livekit.example");
        assert_eq!(token.expires_at, 1_700_000_060);
        let mut validation = Validation::new(Algorithm::HS256);
        validation.validate_exp = false;
        let decoded = decode::<DecodedClaims>(
            &token.token,
            &DecodingKey::from_secret(b"secret"),
            &validation,
        )
        .expect("valid LiveKit JWT");
        assert_eq!(decoded.claims.iss, "api-key");
        assert_eq!(decoded.claims.name, "Rina");
        assert_eq!(decoded.claims.sub, "udb:tenant-a:room-a:peer-a");
        assert_eq!(decoded.claims.exp, 1_700_000_060);
        assert_eq!(decoded.claims.video["roomJoin"], true);
        assert_eq!(decoded.claims.video["room"], "room-a");
        assert_eq!(decoded.claims.video["canPublish"], true);
        assert_eq!(decoded.claims.video["canSubscribe"], true);
        let metadata: serde_json::Value =
            serde_json::from_str(&decoded.claims.metadata).expect("metadata is valid JSON");
        assert_eq!(
            metadata,
            serde_json::json!({
                "peer_id": "peer-a",
                "room_id": "room-a",
                "tenant_id": "tenant-a",
            })
        );
    }

    #[test]
    fn a_guest_is_marked_in_the_metadata() {
        let metadata = LiveKitSfuBridge::participant_metadata(
            "t",
            "r",
            SfuParticipant {
                peer_id: "p",
                display_name: "Dr. Who",
                guest: true,
            },
        );
        let metadata: serde_json::Value = serde_json::from_str(&metadata).unwrap();
        assert_eq!(metadata["guest"], true);
    }

    #[cfg(feature = "http-client")]
    #[test]
    fn a_participant_list_gives_the_rooms_own_peers() {
        let answer = r#"{"participants":[{"identity":"udb:t:r:p1","state":"ACTIVE"},
            {"identity":"udb:t:other:p2"},{"identity":"recorder"}]}"#;
        let peers = peers_in_answer(answer, "udb:t:r:").unwrap();
        assert_eq!(peers.into_iter().collect::<Vec<_>>(), ["p1"]);
        assert!(peers_in_answer("{}", "udb:t:r:").unwrap().is_empty());
        assert!(peers_in_answer("<html>", "udb:t:r:").is_err());
    }

    #[test]
    fn plaintext_livekit_url_requires_explicit_local_opt_in() {
        let configured = |url: &str, public_url: Option<&str>| {
            LiveKitSfuBridge::configured(
                url.to_string(),
                public_url.map(str::to_string),
                "devkey".to_string(),
                "secret".to_string(),
                false,
            )
        };
        // On this machine, with an encrypted address for the clients.
        let split = configured("http://127.0.0.1:7880", Some("wss://calls.example/rtc/"))
            .expect("loopback behind a TLS proxy");
        assert_eq!(split.url, "http://127.0.0.1:7880");
        let token = split
            .join_token(
                "t",
                "r",
                SfuParticipant {
                    peer_id: "p",
                    display_name: "",
                    guest: false,
                },
                60,
                1,
            )
            .unwrap();
        assert_eq!(token.url, "wss://calls.example/rtc");
        assert!(configured("http://127.0.0.1:7880", None).is_err());
        assert!(configured("http://127.0.0.1:7880", Some("ws://calls.example")).is_err());
        assert!(configured("http://livekit:7880", Some("wss://calls.example")).is_err());

        let err = configured("ws://livekit:7880", None)
            .expect_err("plaintext LiveKit must be opt-in only");
        assert!(err.contains("UDB_LIVEKIT_ALLOW_INSECURE=1"));

        let bridge = LiveKitSfuBridge::for_test_insecure("ws://livekit:7880", "devkey", "secret");
        assert_eq!(bridge.url, "ws://livekit:7880");
    }

    #[test]
    fn insecure_livekit_override_is_refused_in_production() {
        let err = refuse_insecure_in_production(true, true).expect_err("production refuses");
        assert!(err.contains("UDB_LIVEKIT_ALLOW_INSECURE"));
        assert!(refuse_insecure_in_production(true, false).is_ok());
        assert!(refuse_insecure_in_production(false, true).is_ok());
    }

    #[cfg(feature = "http-client")]
    #[test]
    fn room_service_base_maps_websocket_urls_to_http_twirp_base() {
        let tls = LiveKitSfuBridge::for_test("wss://livekit.example", "api-key", "secret");
        assert_eq!(tls.room_service_base(), "https://livekit.example");

        let local = LiveKitSfuBridge::for_test_insecure("ws://livekit:7880", "devkey", "secret");
        assert_eq!(local.room_service_base(), "http://livekit:7880");
    }
}

fn env_bool(name: &str) -> bool {
    std::env::var(name)
        .ok()
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(false)
}
