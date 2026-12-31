//! Recording a call: LiveKit Egress writes the file, UDB decides who may ask and
//! where it goes.
//!
//! A recording is named `eg-<tenant>-<LiveKit id>`. LiveKit knows no tenants, so
//! the name alone proves nothing: every stop and list also checks that the room
//! the recording belongs to is the tenant's.

use super::*;

/// The id this tenant sees for a recording of the media server.
fn egress_id(tenant_id: &str, sfu_id: &str) -> String {
    format!("{EGRESS_ID_PREFIX}-{}-{sfu_id}", tenant_id.trim())
}

/// The media server's id inside `egress_id`, when it is one of this tenant.
fn sfu_egress_id<'a>(egress_id: &'a str, tenant_id: &str) -> Option<&'a str> {
    let prefix = format!("{EGRESS_ID_PREFIX}-{}-", tenant_id.trim());
    egress_id
        .trim()
        .strip_prefix(&prefix)
        .filter(|id| !id.is_empty() && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'))
}

/// `recordings/<tenant>/<room>/<name>`; a name of the caller's own stays inside.
fn recording_path(
    tenant_id: &str,
    room_id: &str,
    name: &str,
    extension: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<String, Status> {
    let name = name.trim();
    let safe = name.len() <= 512
        && name.split('/').all(|part| {
            !part.is_empty()
                && part != "."
                && part != ".."
                && part
                    .chars()
                    .all(|c| c.is_alphanumeric() || matches!(c, '-' | '_' | '.' | ' '))
        });
    let name = if name.is_empty() {
        let id = Uuid::new_v4().simple().to_string();
        format!("{}-{}{extension}", now.format("%Y%m%dT%H%M%SZ"), &id[..8])
    } else if safe {
        name.to_string()
    } else {
        return Err(webrtc_validation_fields(
            "destination is not acceptable",
            [(
                "destination",
                "must be a file name of letters, digits, '-', '_', '.' and '/'",
            )],
        ));
    };
    Ok(format!(
        "recordings/{}/{}/{name}",
        tenant_id.trim(),
        room_id.trim()
    ))
}

#[derive(Debug, PartialEq)]
struct CompositeOptions {
    layout: String,
    audio_only: bool,
}

fn composite_options(format: &str, options: &str) -> Result<CompositeOptions, Status> {
    let invalid = |field: &'static str, text: &'static str| {
        webrtc_validation_fields(format!("{field} is not acceptable"), [(field, text)])
    };
    let options: serde_json::Value = match options.trim() {
        "" => serde_json::json!({}),
        text => serde_json::from_str(text)
            .ok()
            .filter(serde_json::Value::is_object)
            .ok_or_else(|| invalid("options", "must be a JSON object"))?,
    };
    for key in options
        .as_object()
        .into_iter()
        .flatten()
        .map(|(key, _)| key)
    {
        if key != "layout" && key != "audio_only" {
            return Err(invalid(
                "options",
                "may hold only \"layout\" and \"audio_only\"",
            ));
        }
    }
    let layout = match options.get("layout") {
        None => "grid",
        Some(value) => value
            .as_str()
            .filter(|layout| matches!(*layout, "grid" | "speaker" | "single-speaker"))
            .ok_or_else(|| invalid("options", "layout must be grid, speaker or single-speaker"))?,
    };
    let asked = match options.get("audio_only") {
        None => None,
        Some(value) => Some(
            value
                .as_bool()
                .ok_or_else(|| invalid("options", "audio_only must be true or false"))?,
        ),
    };
    let audio_only = match (format.trim().to_ascii_lowercase().as_str(), asked) {
        ("", asked) => asked.unwrap_or(false),
        ("mp4", Some(true)) | ("ogg", Some(false)) => {
            return Err(invalid("format", "ogg is sound only and mp4 is not"));
        }
        ("mp4", _) => false,
        ("ogg", _) => true,
        _ => return Err(invalid("format", "must be mp4 or ogg")),
    };
    Ok(CompositeOptions {
        layout: layout.to_string(),
        audio_only,
    })
}

#[cfg(feature = "webrtc")]
fn timestamp(seconds: i64) -> Option<prost_types::Timestamp> {
    (seconds > 0).then_some(prost_types::Timestamp { seconds, nanos: 0 })
}

impl WebrtcServiceImpl {
    /// The media server, once it can record; otherwise a refusal that names what
    /// is missing.
    #[cfg(feature = "webrtc")]
    fn recorder(&self, operation: &'static str) -> Result<&dyn SfuBridge, Status> {
        self.require_egress_enabled(operation)?;
        let Some(bridge) = self.sfu_bridge.as_deref() else {
            return Err(egress_backend_unavailable_status(operation));
        };
        match bridge.recording_gap() {
            None => Ok(bridge),
            Some(gap) => {
                tracing::warn!(gap, "a recording was asked for but cannot be made");
                Err(webrtc_capability_status_with_reason(
                    operation,
                    "webrtc_egress_backend",
                    gap,
                    EGRESS_BACKEND_UNAVAILABLE,
                ))
            }
        }
    }

    #[cfg(not(feature = "webrtc"))]
    fn recorder(&self, operation: &'static str) -> Result<(), Status> {
        self.require_egress_enabled(operation)?;
        Err(egress_backend_unavailable_status(operation))
    }

    /// Which of `rooms` are this tenant's.
    #[cfg(feature = "webrtc")]
    async fn rooms_of_tenant(
        &self,
        tenant_id: Uuid,
        rooms: &[Uuid],
    ) -> Result<std::collections::HashSet<String>, Status> {
        let rm = room_model();
        let rows: Vec<String> = sqlx::query_scalar(&format!(
            "SELECT {room}::TEXT FROM {rel} WHERE {tenant} = $1::UUID AND {room} = ANY($2::UUID[])",
            room = rm.q("room_id"),
            rel = rm.relation,
            tenant = rm.q("tenant_id"),
        ))
        .bind(tenant_id)
        .bind(rooms)
        .fetch_all(crate::runtime::system_scope::tenant(
            self.require_pool()?,
            &tenant_id.to_string(),
        ))
        .await
        .map_err(|err| {
            webrtc_internal_status("list_egress", format!("room lookup failed: {err}"))
        })?;
        Ok(rows.into_iter().collect())
    }

    #[cfg(feature = "webrtc")]
    async fn require_open_room(
        &self,
        tenant_id: Uuid,
        room_id: Uuid,
        operation: &'static str,
    ) -> Result<(), Status> {
        let rm = room_model();
        let open: Option<i32> = sqlx::query_scalar(&format!(
            "SELECT 1 FROM {rel} WHERE {room} = $1::UUID AND {tenant} = $2::UUID \
               AND {deleted} IS NULL AND {state} <> 'CLOSED'",
            rel = rm.relation,
            room = rm.q("room_id"),
            tenant = rm.q("tenant_id"),
            deleted = rm.q("deleted_at"),
            state = rm.q("state"),
        ))
        .bind(room_id)
        .bind(tenant_id)
        .fetch_optional(crate::runtime::system_scope::tenant(
            self.require_pool()?,
            &tenant_id.to_string(),
        ))
        .await
        .map_err(|err| webrtc_internal_status(operation, format!("room lookup failed: {err}")))?;
        open.map(|_| ()).ok_or_else(|| {
            webrtc_schema_not_found_status(
                operation,
                "webrtc_room_not_found",
                "room not found or closed",
            )
        })
    }

    /// Start `recording` and tell the event stream how it went.
    #[cfg(feature = "webrtc")]
    async fn begin_recording(
        &self,
        recording: SfuRecording,
        track_id: Option<&str>,
        operation: &'static str,
    ) -> Result<(String, i32, String), Status> {
        let bridge = self.recorder(operation)?;
        let pool = self.require_pool()?;
        let (tenant_id, room_id) = (recording.tenant_id.clone(), recording.room_id.clone());
        let kind = if recording.track.is_some() {
            "track"
        } else {
            "room_composite"
        };
        match bridge.start_recording(recording).await {
            Ok(state) => {
                let id = egress_id(&tenant_id, &state.id);
                self.emit_egress_started(pool, &id, &tenant_id, &room_id, track_id, kind)
                    .await;
                Ok((id, state.status, state.path))
            }
            Err(err) => {
                self.emit_egress_failed(pool, "", &tenant_id, &room_id, &err)
                    .await;
                Err(sfu_backend_unavailable_status(err))
            }
        }
    }

    pub(super) async fn start_room_composite_impl(
        &self,
        request: Request<webrtc_pb::StartRoomCompositeRequest>,
    ) -> Result<Response<webrtc_pb::StartRoomCompositeResponse>, Status> {
        let metadata = request.metadata().clone();
        let req = request.into_inner();
        validate_request_tenant(&metadata, &req.tenant_id)?;
        let _admit = self.admit(&req.tenant_id).await?;
        let room_id = parse_uuid("room_id", &req.room_id)?;
        self.recorder("start_room_composite")?;
        let options = composite_options(&req.format, &req.options)?;
        let path = recording_path(
            &req.tenant_id,
            &room_id.to_string(),
            &req.destination,
            if options.audio_only { ".ogg" } else { ".mp4" },
            chrono::Utc::now(),
        )?;
        #[cfg(feature = "webrtc")]
        {
            let tenant_id = parse_uuid("tenant_id", &req.tenant_id)?;
            self.require_open_room(tenant_id, room_id, "start_room_composite")
                .await?;
            let (egress_id, status, destination) = self
                .begin_recording(
                    SfuRecording {
                        tenant_id: tenant_id.to_string(),
                        room_id: room_id.to_string(),
                        track: None,
                        path,
                        audio_only: options.audio_only,
                        layout: options.layout,
                    },
                    None,
                    "start_room_composite",
                )
                .await?;
            Ok(Response::new(webrtc_pb::StartRoomCompositeResponse {
                egress_id,
                status,
                message: "recording is starting".to_string(),
                error: None,
                destination,
            }))
        }
        #[cfg(not(feature = "webrtc"))]
        {
            let _ = (path, options.layout);
            Err(egress_backend_unavailable_status("start_room_composite"))
        }
    }

    pub(super) async fn start_track_egress_impl(
        &self,
        request: Request<webrtc_pb::StartTrackEgressRequest>,
    ) -> Result<Response<webrtc_pb::StartTrackEgressResponse>, Status> {
        let metadata = request.metadata().clone();
        let req = request.into_inner();
        validate_request_tenant(&metadata, &req.tenant_id)?;
        let _admit = self.admit(&req.tenant_id).await?;
        let room_id = parse_uuid("room_id", &req.room_id)?;
        let track_id = parse_uuid("track_id", &req.track_id)?;
        self.recorder("start_track_egress")?;
        for (field, value) in [("format", &req.format), ("options", &req.options)] {
            if !value.trim().is_empty() {
                return Err(webrtc_validation_fields(
                    format!("{field} is not used for a track"),
                    [(field, "leave it empty: a track is written as it was sent")],
                ));
            }
        }
        let path = recording_path(
            &req.tenant_id,
            &room_id.to_string(),
            &req.destination,
            "",
            chrono::Utc::now(),
        )?;
        #[cfg(feature = "webrtc")]
        {
            let tenant_id = parse_uuid("tenant_id", &req.tenant_id)?;
            self.require_open_room(tenant_id, room_id, "start_track_egress")
                .await?;
            let tm = track_model();
            let track: Option<(String, String)> = sqlx::query_as(&format!(
                "SELECT {peer}::TEXT, {kind} FROM {rel} WHERE {track} = $1::UUID \
                   AND {room} = $2::UUID AND {tenant} = $3::UUID AND {state} <> 'ENDED'",
                peer = tm.q("peer_id"),
                kind = tm.q("kind"),
                rel = tm.relation,
                track = tm.q("track_id"),
                room = tm.q("room_id"),
                tenant = tm.q("tenant_id"),
                state = tm.q("state"),
            ))
            .bind(track_id)
            .bind(room_id)
            .bind(tenant_id)
            .fetch_optional(crate::runtime::system_scope::tenant(
                self.require_pool()?,
                &tenant_id.to_string(),
            ))
            .await
            .map_err(|err| {
                webrtc_internal_status("start_track_egress", format!("track lookup failed: {err}"))
            })?;
            let track = track.ok_or_else(|| {
                webrtc_schema_not_found_status(
                    "start_track_egress",
                    "webrtc_track_not_found",
                    "track not found or ended",
                )
            })?;
            let (egress_id, status, destination) = self
                .begin_recording(
                    SfuRecording {
                        tenant_id: tenant_id.to_string(),
                        room_id: room_id.to_string(),
                        track: Some(track),
                        path,
                        audio_only: false,
                        layout: String::new(),
                    },
                    Some(&track_id.to_string()),
                    "start_track_egress",
                )
                .await?;
            Ok(Response::new(webrtc_pb::StartTrackEgressResponse {
                egress_id,
                status,
                message: "recording is starting".to_string(),
                error: None,
                destination,
            }))
        }
        #[cfg(not(feature = "webrtc"))]
        {
            let _ = (path, track_id);
            Err(egress_backend_unavailable_status("start_track_egress"))
        }
    }

    pub(super) async fn stop_egress_impl(
        &self,
        request: Request<webrtc_pb::StopEgressRequest>,
    ) -> Result<Response<webrtc_pb::StopEgressResponse>, Status> {
        let metadata = request.metadata().clone();
        let req = request.into_inner();
        validate_request_tenant(&metadata, &req.tenant_id)?;
        let _admit = self.admit(&req.tenant_id).await?;
        #[cfg_attr(not(feature = "webrtc"), allow(unused_variables))]
        let sfu_id = sfu_egress_id(&req.egress_id, &req.tenant_id)
            .ok_or_else(egress_tenant_scope_mismatch_status)?;
        #[cfg_attr(not(feature = "webrtc"), allow(unused_variables))]
        let bridge = self.recorder("stop_egress")?;
        #[cfg(feature = "webrtc")]
        {
            let tenant_id = parse_uuid("tenant_id", &req.tenant_id)?;
            let known = bridge
                .recordings(sfu_id, "")
                .await
                .map_err(sfu_backend_unavailable_status)?;
            let not_found = || {
                webrtc_schema_not_found_status(
                    "stop_egress",
                    "webrtc_egress_not_found",
                    "recording not found",
                )
            };
            let room_id = known
                .iter()
                .find(|recording| recording.id == sfu_id)
                .and_then(|recording| Uuid::parse_str(&recording.room_id).ok())
                .ok_or_else(not_found)?;
            if self
                .rooms_of_tenant(tenant_id, &[room_id])
                .await?
                .is_empty()
            {
                return Err(not_found());
            }
            let stopped = bridge
                .stop_recording(sfu_id)
                .await
                .map_err(sfu_backend_unavailable_status)?;
            self.emit_egress_stopped(
                self.require_pool()?,
                &req.egress_id,
                &req.tenant_id,
                &room_id.to_string(),
            )
            .await;
            Ok(Response::new(webrtc_pb::StopEgressResponse {
                egress_id: req.egress_id,
                status: stopped.status,
                message: "recording is stopping".to_string(),
                error: None,
            }))
        }
        #[cfg(not(feature = "webrtc"))]
        {
            Err(egress_backend_unavailable_status("stop_egress"))
        }
    }

    pub(super) async fn list_egress_impl(
        &self,
        request: Request<webrtc_pb::ListEgressRequest>,
    ) -> Result<Response<webrtc_pb::ListEgressResponse>, Status> {
        let metadata = request.metadata().clone();
        let req = request.into_inner();
        validate_request_tenant(&metadata, &req.tenant_id)?;
        let _admit = self.admit_read(&req.tenant_id).await?;
        #[cfg_attr(not(feature = "webrtc"), allow(unused_variables))]
        let bridge = self.recorder("list_egress")?;
        #[cfg(feature = "webrtc")]
        {
            let tenant_id = parse_uuid("tenant_id", &req.tenant_id)?;
            let room_id = if req.room_id.trim().is_empty() {
                String::new()
            } else {
                parse_uuid("room_id", &req.room_id)?.to_string()
            };
            let page = native_offset_page_window(1, req.page_size, &req.page_token, 50);
            let recordings = bridge
                .recordings("", &room_id)
                .await
                .map_err(sfu_backend_unavailable_status)?;
            let rooms: Vec<Uuid> = recordings
                .iter()
                .filter_map(|recording| Uuid::parse_str(&recording.room_id).ok())
                .collect();
            let own = self.rooms_of_tenant(tenant_id, &rooms).await?;
            let all: Vec<_> = recordings
                .into_iter()
                .filter(|recording| own.contains(&recording.room_id))
                .map(|recording| webrtc_pb::EgressInfo {
                    egress_id: egress_id(&tenant_id.to_string(), &recording.id),
                    tenant_id: tenant_id.to_string(),
                    room_id: recording.room_id,
                    track_id: String::new(),
                    kind: recording.kind.to_string(),
                    status: recording.status,
                    destination: recording.path,
                    started_at: timestamp(recording.started_at),
                    stopped_at: timestamp(recording.ended_at),
                    failure_reason: recording.failure,
                })
                .collect();
            let total_count = all.len() as i32;
            Ok(Response::new(webrtc_pb::ListEgressResponse {
                next_page_token: native_next_page_token_for_total(
                    page.offset,
                    page.limit,
                    i64::from(total_count),
                ),
                egresses: all.into_iter().skip(page.offset).take(page.limit).collect(),
                total_count,
                error: None,
            }))
        }
        #[cfg(not(feature = "webrtc"))]
        {
            Err(egress_backend_unavailable_status("list_egress"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_recording_id_names_its_tenant() {
        let id = egress_id("t1", "EG_abc123");
        assert_eq!(sfu_egress_id(&id, "t1"), Some("EG_abc123"));
        assert_eq!(sfu_egress_id(&id, "t2"), None);
        assert_eq!(sfu_egress_id("eg-t1-", "t1"), None);
        assert_eq!(sfu_egress_id("eg-t1-a/b", "t1"), None);
    }

    #[test]
    fn a_recording_stays_in_its_rooms_folder() {
        let now = chrono::DateTime::from_timestamp(1_798_675_200, 0).unwrap();
        let path = |name: &str| recording_path("t", "r", name, ".mp4", now);
        assert_eq!(path("a/b.mp4").unwrap(), "recordings/t/r/a/b.mp4");
        let made = path("").unwrap();
        assert!(
            made.starts_with("recordings/t/r/20") && made.ends_with(".mp4"),
            "{made}"
        );
        assert_ne!(made, path("").unwrap());
        for wrong in [
            "../x",
            "a/../../x",
            "/x",
            "a//b",
            "s3://b/x",
            "a\\b",
            "a\nb",
        ] {
            assert!(path(wrong).is_err(), "{wrong}");
        }
    }

    #[test]
    fn recording_options_are_understood_or_refused() {
        let ok = |format, options| composite_options(format, options).unwrap();
        assert_eq!(
            ok("", ""),
            CompositeOptions {
                layout: "grid".to_string(),
                audio_only: false
            }
        );
        assert!(ok("ogg", "").audio_only);
        assert!(ok("", r#"{"audio_only": true}"#).audio_only);
        assert_eq!(ok("MP4", r#"{"layout": "speaker"}"#).layout, "speaker");
        for (format, options) in [
            ("hls", ""),
            ("", "[]"),
            ("", "{"),
            ("", r#"{"layout": "x"}"#),
            ("", r#"{"bitrate": 1}"#),
            ("mp4", r#"{"audio_only": true}"#),
        ] {
            assert!(
                composite_options(format, options).is_err(),
                "{format} {options}"
            );
        }
    }
}
