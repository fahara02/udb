//! LiveKit's part in roles, muting, notes to the pages, and recording.

use super::sfu_livekit::LiveKitSfuBridge;
use super::{SfuParticipant, SfuRecording, SfuRecordingState};
use crate::proto::udb::core::webrtc::entity::v1::PeerRole;
use crate::proto::udb::core::webrtc::services::v1::EgressStatus;

/// The topic of the notes `udb gen calls` listens for.
const CALLS_TOPIC: &str = "udb.calls";

/// What LiveKit lets a role do.
pub(super) fn may_publish(role: PeerRole) -> bool {
    !matches!(role, PeerRole::Viewer | PeerRole::Listener)
}

/// Where LiveKit Egress writes: an S3 bucket, reached from where Egress runs.
#[derive(Clone)]
pub(super) struct EgressStore {
    endpoint: String,
    region: String,
    bucket: String,
    access_key: String,
    secret_key: String,
}

impl EgressStore {
    /// `UDB_WEBRTC_EGRESS_S3_*`, else the object store the broker itself uses.
    pub(super) fn from_env() -> Result<Self, String> {
        Self::read(|name| std::env::var(name).ok())
    }

    fn read(env: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let get = |own: &str, shared: &str| {
            [own, shared]
                .into_iter()
                .filter(|name| !name.is_empty())
                .filter_map(&env)
                .map(|value| value.trim().to_string())
                .find(|value| !value.is_empty())
        };
        let need = |own: &str, shared: &str| {
            get(own, shared).ok_or_else(|| format!("recording needs {own} (or {shared})"))
        };
        Ok(Self {
            endpoint: need("UDB_WEBRTC_EGRESS_S3_ENDPOINT", "UDB_MINIO_ENDPOINT")?,
            bucket: need("UDB_WEBRTC_EGRESS_S3_BUCKET", "UDB_OBJECT_BUCKET")?,
            access_key: need("UDB_WEBRTC_EGRESS_S3_ACCESS_KEY", "UDB_MINIO_ACCESS_KEY")?,
            secret_key: need("UDB_WEBRTC_EGRESS_S3_SECRET_KEY", "UDB_MINIO_SECRET_KEY")?,
            region: get("UDB_WEBRTC_EGRESS_S3_REGION", "UDB_MINIO_REGION")
                .unwrap_or_else(|| "us-east-1".to_string()),
        })
    }

    fn s3(&self) -> serde_json::Value {
        serde_json::json!({
            "access_key": self.access_key,
            "secret": self.secret_key,
            "region": self.region,
            "endpoint": self.endpoint,
            "bucket": self.bucket,
            "force_path_style": true,
        })
    }
}

/// LiveKit answers in the proto's names or in camelCase, depending on version.
fn field<'a>(value: &'a serde_json::Value, snake: &str, camel: &str) -> &'a serde_json::Value {
    value
        .get(snake)
        .or_else(|| value.get(camel))
        .unwrap_or(&serde_json::Value::Null)
}

fn text(value: &serde_json::Value, snake: &str, camel: &str) -> String {
    field(value, snake, camel)
        .as_str()
        .unwrap_or_default()
        .to_string()
}

/// Nanoseconds, as a JSON string or number, in seconds.
fn seconds(value: &serde_json::Value, snake: &str, camel: &str) -> i64 {
    let value = field(value, snake, camel);
    value
        .as_i64()
        .or_else(|| value.as_str()?.parse().ok())
        .unwrap_or_default()
        / 1_000_000_000
}

fn recording_state(info: &serde_json::Value) -> SfuRecordingState {
    let status = match field(info, "status", "status") {
        serde_json::Value::String(name) => name.clone(),
        serde_json::Value::Number(number) => match number.as_i64() {
            Some(1) => "EGRESS_ACTIVE",
            Some(2) => "EGRESS_ENDING",
            Some(3) => "EGRESS_COMPLETE",
            Some(4..=6) => "EGRESS_FAILED",
            _ => "EGRESS_STARTING",
        }
        .to_string(),
        _ => String::new(), // the default value, STARTING, may be left out
    };
    let status = match status.as_str() {
        "" | "EGRESS_STARTING" => EgressStatus::Starting,
        "EGRESS_ACTIVE" => EgressStatus::Active,
        "EGRESS_ENDING" => EgressStatus::Stopping,
        "EGRESS_COMPLETE" => EgressStatus::Stopped,
        // Failed, aborted, or cut off by a limit.
        _ => EgressStatus::Failed,
    };
    let request = [("room_composite", "roomComposite"), ("track", "track")]
        .into_iter()
        .map(|(snake, camel)| (snake, field(info, snake, camel)))
        .find(|(_, request)| request.is_object());
    let (kind, asked) = match request {
        Some(("track", request)) => ("track", text(&request["file"], "filepath", "filepath")),
        Some((_, request)) => (
            "room_composite",
            text(
                &field(request, "file_outputs", "fileOutputs")[0],
                "filepath",
                "filepath",
            ),
        ),
        None => ("", String::new()),
    };
    // Egress adds the extension of a track: once it is known, that is the file.
    let written = text(
        &field(info, "file_results", "fileResults")[0],
        "filename",
        "filename",
    );
    SfuRecordingState {
        id: text(info, "egress_id", "egressId"),
        room_id: text(info, "room_name", "roomName"),
        status: status as i32,
        kind,
        path: if written.is_empty() { asked } else { written },
        started_at: seconds(info, "started_at", "startedAt"),
        ended_at: seconds(info, "ended_at", "endedAt"),
        failure: if status == EgressStatus::Failed {
            text(info, "error", "error")
        } else {
            String::new()
        },
    }
}

/// The published tracks of a participant from this source (`MICROPHONE`, …).
fn tracks_from(participant: &serde_json::Value, sources: &[&str]) -> Vec<String> {
    participant["tracks"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|track| {
            let source = match &track["source"] {
                serde_json::Value::String(name) => name.as_str(),
                serde_json::Value::Number(number) => match number.as_i64() {
                    Some(1) => "CAMERA",
                    Some(2) => "MICROPHONE",
                    Some(3) => "SCREEN_SHARE",
                    _ => "",
                },
                _ => "",
            };
            sources.contains(&source)
        })
        .map(|track| text(track, "sid", "sid"))
        .filter(|sid| !sid.is_empty())
        .collect()
}

#[cfg(feature = "http-client")]
impl LiveKitSfuBridge {
    pub(super) async fn update_role(
        &self,
        tenant_id: &str,
        room_id: &str,
        participant: SfuParticipant<'_>,
    ) -> Result<(), String> {
        let body = serde_json::json!({
            "room": room_id,
            "identity": Self::participant_identity(tenant_id, room_id, participant.peer_id),
            "metadata": Self::participant_metadata(tenant_id, room_id, participant),
            // LiveKit takes back what the person already publishes, too.
            "permission": {
                "can_subscribe": true,
                "can_publish": may_publish(participant.role),
                "can_publish_data": participant.role != PeerRole::Listener,
                "hidden": participant.role == PeerRole::Listener,
            },
        });
        match self
            .call_room_service("UpdateParticipant", room_id, body)
            .await
        {
            Ok(_) => Ok(()),
            // Not connected now: the next media token carries the role.
            Err((404, _)) => Ok(()),
            Err((_, message)) => Err(message),
        }
    }

    async fn participant(
        &self,
        tenant_id: &str,
        room_id: &str,
        peer_id: &str,
    ) -> Result<Option<serde_json::Value>, String> {
        let identity = Self::participant_identity(tenant_id, room_id, peer_id);
        let body = serde_json::json!({ "room": room_id, "identity": identity });
        match self
            .call_room_service("GetParticipant", room_id, body)
            .await
        {
            Ok(answer) => serde_json::from_str(&answer)
                .map(Some)
                .map_err(|err| format!("LiveKit GetParticipant answer is not JSON: {err}")),
            Err((404, _)) => Ok(None),
            Err((_, message)) => Err(message),
        }
    }

    pub(super) async fn mute(
        &self,
        tenant_id: &str,
        room_id: &str,
        peer_id: &str,
    ) -> Result<(), String> {
        let Some(participant) = self.participant(tenant_id, room_id, peer_id).await? else {
            return Ok(()); // not connected: nothing to mute
        };
        for sid in tracks_from(&participant, &["MICROPHONE"]) {
            self.post_room_service(
                "MutePublishedTrack",
                room_id,
                serde_json::json!({
                    "room": room_id,
                    "identity": Self::participant_identity(tenant_id, room_id, peer_id),
                    "track_sid": sid,
                    "muted": true,
                }),
            )
            .await?;
        }
        Ok(())
    }

    pub(super) async fn send_note(&self, room_id: &str) -> Result<(), String> {
        use base64::Engine as _;
        let note = base64::engine::general_purpose::STANDARD.encode(r#"{"changed":true}"#);
        let body = serde_json::json!({
            "room": room_id,
            "data": note,
            "kind": "RELIABLE",
            "topic": CALLS_TOPIC,
        });
        match self.call_room_service("SendData", room_id, body).await {
            Ok(_) | Err((404, _)) => Ok(()), // nobody is connected
            Err((_, message)) => Err(message),
        }
    }

    pub(super) async fn record(
        &self,
        recording: SfuRecording,
    ) -> Result<SfuRecordingState, String> {
        let store = self.egress_store()?;
        let mut body = serde_json::json!({ "room_name": recording.room_id });
        let mut file = serde_json::json!({
            "filepath": recording.path,
            "disable_manifest": true,
            "s3": store.s3(),
        });
        let method = if let Some((peer_id, kind)) = &recording.track {
            let sources: &[&str] = match kind.trim_start_matches("TRACK_KIND_") {
                "AUDIO" => &["MICROPHONE"],
                "VIDEO" => &["CAMERA"],
                "SCREEN" => &["SCREEN_SHARE"],
                other => return Err(format!("a track of kind {other} cannot be recorded")),
            };
            let participant = self
                .participant(&recording.tenant_id, &recording.room_id, peer_id)
                .await?
                .ok_or("the person who sends this track is not connected")?;
            let sid = tracks_from(&participant, sources)
                .into_iter()
                .next()
                .ok_or("the person does not send this track now")?;
            body["track_id"] = sid.into();
            body["file"] = file;
            "StartTrackEgress"
        } else {
            file["file_type"] = if recording.audio_only { "OGG" } else { "MP4" }.into();
            body["layout"] = recording.layout.into();
            body["audio_only"] = recording.audio_only.into();
            body["file_outputs"] = serde_json::json!([file]);
            "StartRoomCompositeEgress"
        };
        let mut state = self.call_egress(method, body).await?;
        if state.path.is_empty() {
            state.path = recording.path;
        }
        Ok(state)
    }

    pub(super) async fn stop_record(&self, id: &str) -> Result<SfuRecordingState, String> {
        self.call_egress("StopEgress", serde_json::json!({ "egress_id": id }))
            .await
    }

    pub(super) async fn records(
        &self,
        id: &str,
        room_id: &str,
    ) -> Result<Vec<SfuRecordingState>, String> {
        let mut body = serde_json::json!({});
        if !id.is_empty() {
            body["egress_id"] = id.into();
        }
        if !room_id.is_empty() {
            body["room_name"] = room_id.into();
        }
        let answer = self.post_egress("ListEgress", body).await?;
        Ok(answer["items"]
            .as_array()
            .into_iter()
            .flatten()
            .map(recording_state)
            .collect())
    }

    async fn call_egress(
        &self,
        method: &str,
        body: serde_json::Value,
    ) -> Result<SfuRecordingState, String> {
        let state = recording_state(&self.post_egress(method, body).await?);
        if state.id.is_empty() {
            return Err(format!("LiveKit {method} answered without an egress id"));
        }
        Ok(state)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_store_is_complete_or_names_what_is_missing() {
        let shared = |name: &str| {
            Some(
                match name {
                    "UDB_MINIO_ENDPOINT" => "http://minio:9000",
                    "UDB_OBJECT_BUCKET" => "udb",
                    "UDB_MINIO_ACCESS_KEY" => "key",
                    "UDB_MINIO_SECRET_KEY" => "secret",
                    "UDB_WEBRTC_EGRESS_S3_BUCKET" => "calls",
                    _ => return None,
                }
                .to_string(),
            )
        };
        let store = EgressStore::read(shared).unwrap();
        assert_eq!(
            (store.bucket.as_str(), store.region.as_str()),
            ("calls", "us-east-1")
        );
        let gap = EgressStore::read(|name| shared(name).filter(|_| !name.contains("SECRET")));
        assert!(
            gap.err()
                .unwrap()
                .contains("UDB_WEBRTC_EGRESS_S3_SECRET_KEY")
        );
    }

    #[test]
    fn both_spellings_of_livekit_are_read() {
        let snake = serde_json::json!({
            "egress_id": "EG_1", "room_name": "r", "status": "EGRESS_COMPLETE",
            "started_at": "1798675200000000000", "ended_at": 1_798_675_260_000_000_000_i64,
            "room_composite": { "file_outputs": [{ "filepath": "recordings/t/r/a.mp4" }] },
        });
        let camel = serde_json::json!({
            "egressId": "EG_1", "roomName": "r", "status": 3,
            "startedAt": "1798675200000000000", "endedAt": "1798675260000000000",
            "roomComposite": { "fileOutputs": [{ "filepath": "asked" }] },
            "fileResults": [{ "filename": "recordings/t/r/a.mp4" }],
        });
        let state = recording_state(&snake);
        assert_eq!(state, recording_state(&camel));
        assert_eq!(state.status, EgressStatus::Stopped as i32);
        assert_eq!(
            (state.started_at, state.ended_at),
            (1_798_675_200, 1_798_675_260)
        );
        assert_eq!(
            recording_state(&serde_json::json!({ "egress_id": "EG_2" })).status,
            EgressStatus::Starting as i32
        );
        let failed = recording_state(&serde_json::json!({
            "egress_id": "EG_3", "status": "EGRESS_FAILED", "error": "page load error",
        }));
        assert_eq!(failed.status, EgressStatus::Failed as i32);
        assert_eq!(failed.failure, "page load error");
    }

    #[test]
    fn only_the_microphone_is_muted() {
        let participant = serde_json::json!({ "tracks": [
            { "sid": "TR_a", "source": "MICROPHONE" },
            { "sid": "TR_b", "source": "CAMERA" },
            { "sid": "TR_c", "source": 2 },
        ]});
        assert_eq!(tracks_from(&participant, &["MICROPHONE"]), ["TR_a", "TR_c"]);
    }
}
