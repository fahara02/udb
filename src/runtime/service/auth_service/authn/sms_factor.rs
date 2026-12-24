//! SMS as a second factor: enrolling the verified phone, the code `Login` sends,
//! and the rules every SMS code follows.
//!
//! - The tenant decides (`MfaPolicy.allow_sms`). Enrolment and sign-in need an
//!   explicit `true`; a step-up challenge is refused only on an explicit
//!   `false`, so a tenant that never decided keeps the step-up it has.
//! - Only the account's current, verified phone is used. A code sent to a number
//!   the account no longer has proves nothing.
//! - A code counts as sent only when the operator's gateway accepted it. Without
//!   a gateway, or when it refuses, the call fails and the code is invalidated.

use super::*;

/// Marks the SENSITIVE_OPERATION code of an SMS enrolment, so no other code can
/// confirm one.
const SMS_ENROLLMENT_CORRELATION_PREFIX: &str = "sms_mfa_enroll:";

fn sms_internal_status(operation: &'static str, message: impl Into<String>) -> Status {
    crate::runtime::executor_utils::internal_status("authn", operation, message)
}

/// The code or factor belongs to a number the account does not have any more.
pub(super) fn phone_changed_status(operation: &'static str) -> Status {
    crate::runtime::executor_utils::policy_status(
        operation,
        "phone_changed",
        "the code was sent to a phone number the account no longer has; request a new code",
    )
}

/// SendOTP(PHONE_VERIFICATION) for an account that has no number to prove.
pub(super) fn phone_missing_status(operation: &'static str) -> Status {
    crate::runtime::executor_utils::policy_status(
        operation,
        "phone_missing",
        "the account has no phone number to verify; use SendPhoneVerification with the number",
    )
}

fn sms_factor_not_allowed_status(operation: &'static str) -> Status {
    crate::runtime::executor_utils::policy_status(
        operation,
        "sms_factor_not_allowed",
        "the tenant does not allow SMS codes as a second factor; use another factor, or have a tenant admin set allow_sms with PutMfaPolicy",
    )
}

fn sms_factor_not_enrolled_status(operation: &'static str) -> Status {
    crate::runtime::executor_utils::policy_status(
        operation,
        "sms_factor_not_enrolled",
        "the account has no SMS second factor; enrol it with EnrollMFA (SMS_OTP) and ConfirmMFAEnrollment",
    )
}

fn phone_not_verified_status(operation: &'static str) -> Status {
    crate::runtime::executor_utils::policy_status(
        operation,
        "phone_not_verified",
        "an SMS second factor needs a verified phone number; use SendPhoneVerification and VerifyOTP first",
    )
}

fn sms_delivery_unavailable_status(operation: &'static str) -> Status {
    authn_capability_status(
        operation,
        "sms_delivery_unavailable",
        "no SMS was sent: configure a delivery provider for the SMS channel in UDB_NOTIFICATION_DELIVERY_PROVIDERS_JSON (or the config file), or set UDB_OTP_DELIVERY_WEBHOOK_URL",
    )
}

fn has_verified_phone(user: &UserRecord) -> bool {
    !user.phone.trim().is_empty() && user.phone_verified_at_unix > 0
}

fn is_sms(record: &OtpRecord) -> bool {
    record.delivery_channel.eq_ignore_ascii_case("sms")
}

/// Whether `Login` sends an SMS code on a call without a second factor: asked
/// for, or the account has nothing else to finish with.
fn login_sends_sms(requested: i32, sms_enrolled: bool, has_other_factor: bool) -> bool {
    requested == authn_entity_pb::AuthFactorKind::SmsOtp as i32
        || (requested == authn_entity_pb::AuthFactorKind::Unspecified as i32
            && sms_enrolled
            && !has_other_factor)
}

impl AuthnServiceImpl {
    async fn tenant_allow_sms(
        &self,
        tenant_id: &str,
        operation: &'static str,
    ) -> Result<Option<bool>, Status> {
        self.users
            .tenant_mfa_policy(tenant_id)
            .await
            .map(|policy| policy.allow_sms)
            .map_err(|err| sms_internal_status(operation, err))
    }

    /// The tenant explicitly allows SMS as a second factor.
    async fn require_sms_allowed(
        &self,
        user: &UserRecord,
        operation: &'static str,
    ) -> Result<(), Status> {
        if self.tenant_allow_sms(&user.tenant_id, operation).await? == Some(true) {
            Ok(())
        } else {
            Err(sms_factor_not_allowed_status(operation))
        }
    }

    /// `user` may finish a sign-in with an SMS code right now.
    async fn require_sms_sign_in_factor(
        &self,
        user: &UserRecord,
        operation: &'static str,
    ) -> Result<(), Status> {
        if !user.sms_factor_enrolled() {
            return Err(sms_factor_not_enrolled_status(operation));
        }
        self.require_sms_allowed(user, operation).await
    }

    /// Whether the tenant refuses SMS outright (`allow_sms = false`).
    pub(super) async fn tenant_forbids_sms(
        &self,
        tenant_id: &str,
        operation: &'static str,
    ) -> Result<bool, Status> {
        Ok(self.tenant_allow_sms(tenant_id, operation).await? == Some(false))
    }

    /// `user` may answer a step-up challenge with an SMS code right now.
    pub(super) async fn require_sms_step_up(
        &self,
        user: &UserRecord,
        operation: &'static str,
    ) -> Result<(), Status> {
        if !has_verified_phone(user) {
            return Err(phone_not_verified_status(operation));
        }
        if self.tenant_forbids_sms(&user.tenant_id, operation).await? {
            return Err(sms_factor_not_allowed_status(operation));
        }
        Ok(())
    }

    /// Refuse before anything is stored when no gateway could take an SMS.
    pub(super) fn require_sms_delivery(&self, operation: &'static str) -> Result<(), Status> {
        if self.sms_code_delivery_available() {
            Ok(())
        } else {
            Err(sms_delivery_unavailable_status(operation))
        }
    }

    /// Issue a code and send it to `address` by SMS, waiting for the gateway's
    /// answer. On `Err` no usable code exists: either none was issued, or the
    /// one the gateway did not take was invalidated. The cooldown still counts
    /// from a failed send, so a broken gateway cannot be hammered.
    pub(super) async fn issue_sms_code(
        &self,
        user: &UserRecord,
        address: &str,
        otp_type: i32,
        correlation_id: String,
        operation: &'static str,
        now: u64,
    ) -> Result<(String, String), Status> {
        self.require_sms_delivery(operation)?;
        let (record, code) =
            self.prepare_otp_record(user, otp_type, "sms", address, correlation_id, now)?;
        let otp_id = record.otp_id.clone();
        if let Some(ready_at) = self
            .users
            .put_otp_with_cooldown(record.clone(), self.config.otp_cooldown_secs)
            .await
            .map_err(|err| sms_internal_status("issue_sms_code_store", err))?
        {
            return Err(super::mfa::otp_cooldown_status(ready_at, now));
        }
        if let Err(reason) = self.send_sms_code_now(user, address, &code, otp_type).await {
            // The reason names the gateway failure; it carries no code or number.
            tracing::warn!(operation, reason = %reason, "SMS code not delivered");
            let mut undelivered = record;
            undelivered.status = authn_entity_pb::OtpStatus::Invalidated as i32;
            self.users
                .update_otp(undelivered)
                .await
                .map_err(|err| sms_internal_status("issue_sms_code_invalidate", err))?;
            let retry_after_ms =
                i64::try_from(self.config.otp_cooldown_secs.max(1).saturating_mul(1_000))
                    .unwrap_or(i64::MAX);
            return Err(crate::runtime::executor_utils::retryable_status(
                "authn",
                "sms_delivery_failed",
                retry_after_ms,
                "the SMS code could not be sent; no code is valid, try again or use another factor",
            ));
        }
        #[cfg(test)]
        if let Ok(mut codes) = test_otp_codes().lock() {
            codes.insert(otp_id.clone(), code.clone());
        }
        self.emit_event(
            AuthEvent::new(
                topics::OTP_SENT,
                otp_id.clone(),
                user.tenant_id.clone(),
                serde_json::json!({
                    "otp_id": otp_id.clone(),
                    "user_id": user.user_id.clone(),
                    "otp_type": otp_type,
                    "tenant_id": user.tenant_id.clone(),
                    "channel": "sms",
                }),
            )
            .with_correlation(format!("otp_sent:{otp_id}"))
            .with_compliance(ComplianceEnvelope {
                actor: user.user_id.clone(),
                target_resource: user.user_id.clone(),
                operation: "otp_send".to_string(),
                outcome: "success".to_string(),
                reason_code: "otp_issued".to_string(),
                auth_method: "sms".to_string(),
                ..ComplianceEnvelope::default()
            }),
        )
        .await;
        Ok((otp_id, code))
    }

    /// Hand the code to the gateway: the operator webhook when configured (it
    /// wins, as for every auth code), else the SMS delivery provider with the
    /// tenant's `authn.*` template.
    async fn send_sms_code_now(
        &self,
        user: &UserRecord,
        address: &str,
        code: &str,
        otp_type: i32,
    ) -> Result<(), String> {
        if authn::otp_delivery_webhook_configured() {
            return authn::try_deliver_otp("sms", address, code, otp_type, &user.user_id, None)
                .await;
        }
        let Some(notifier) = &self.system_notifier else {
            return Err("no NotificationService is mounted".to_string());
        };
        let locale = self.user_notification_locale(user).await;
        match notifier
            .send_system_now(
                &user.tenant_id,
                &user.project_id,
                super::step_up::otp_notification_event_type(otp_type),
                crate::proto::udb::core::notification::entity::v1::NotificationChannel::Sms as i32,
                &user.user_id,
                address,
                &locale,
                self.otp_template_variables(user, code),
            )
            .await
        {
            Ok(true) => Ok(()),
            Ok(false) => Err("no notification template applies to the code".to_string()),
            Err(status) => Err(status.message().to_string()),
        }
    }

    /// A code that proves `phone`: it always goes to that phone. With the dev
    /// echo on, the second value is the code and no gateway is needed;
    /// otherwise it is empty and the call fails unless the SMS was accepted.
    pub(super) async fn issue_phone_verification_code(
        &self,
        user: &UserRecord,
        phone: &str,
        correlation_id: String,
        operation: &'static str,
        now: u64,
    ) -> Result<(String, String), Status> {
        let otp_type = authn_entity_pb::OtpType::PhoneVerification as i32;
        if super::mfa::otp_dev_echo_enabled() {
            return self
                .issue_otp_to(user, otp_type, "sms", phone, correlation_id, now)
                .await;
        }
        let (otp_id, _code) = self
            .issue_sms_code(user, phone, otp_type, correlation_id, operation, now)
            .await?;
        Ok((otp_id, String::new()))
    }

    /// ResendOTP for a code that went out by SMS: a fresh code to the same
    /// number, under the rules the original was issued with.
    pub(super) async fn resend_sms_code(
        &self,
        user: &UserRecord,
        original: &OtpRecord,
        now: u64,
    ) -> Result<(String, String), Status> {
        const OPERATION: &str = "resend_otp";
        use authn_entity_pb::OtpType;
        let otp_type = OtpType::try_from(original.otp_type).unwrap_or(OtpType::Unspecified);
        // An invitee's number is stored only once the invitation is accepted;
        // every other code belongs to the number on the account.
        if otp_type != OtpType::Invitation && user.phone.trim() != original.delivery_address.trim()
        {
            return Err(phone_changed_status(OPERATION));
        }
        match otp_type {
            OtpType::PhoneVerification => {
                return self
                    .issue_phone_verification_code(
                        user,
                        &original.delivery_address,
                        original.correlation_id.clone(),
                        OPERATION,
                        now,
                    )
                    .await;
            }
            OtpType::Login2fa => self.require_sms_sign_in_factor(user, OPERATION).await?,
            OtpType::SensitiveOperation => {
                self.require_sms_step_up(user, OPERATION).await?;
                if original
                    .correlation_id
                    .starts_with(SMS_ENROLLMENT_CORRELATION_PREFIX)
                {
                    self.require_sms_allowed(user, OPERATION).await?;
                }
            }
            _ => {}
        }
        self.issue_sms_code(
            user,
            &original.delivery_address,
            original.otp_type,
            original.correlation_id.clone(),
            OPERATION,
            now,
        )
        .await
    }

    /// EnrollMFA with SMS_OTP: send a code to the verified phone. Nothing about
    /// the account changes until ConfirmMFAEnrollment proves it arrived.
    pub(super) async fn enroll_sms_factor(
        &self,
        user: &UserRecord,
        now: u64,
    ) -> Result<authn_pb::EnrollMfaResponse, Status> {
        const OPERATION: &str = "enroll_mfa";
        self.require_sms_allowed(user, OPERATION).await?;
        if !has_verified_phone(user) {
            return Err(phone_not_verified_status(OPERATION));
        }
        let (otp_id, _code) = self
            .issue_sms_code(
                user,
                &user.phone,
                authn_entity_pb::OtpType::SensitiveOperation as i32,
                format!("{SMS_ENROLLMENT_CORRELATION_PREFIX}{}", user.user_id),
                OPERATION,
                now,
            )
            .await?;
        self.emit_sms_factor_event(user, topics::MFA_ENROLLED, "sms_enrollment_started")
            .await;
        Ok(authn_pb::EnrollMfaResponse {
            verify_otp_id: otp_id,
            ..Default::default()
        })
    }

    /// ConfirmMFAEnrollment for an SMS enrolment. `None` when `otp_id` does not
    /// name an SMS enrolment code of this user (the call then confirms an
    /// authenticator app); `Some(false)` for a wrong, used or expired code.
    pub(super) async fn confirm_sms_enrollment(
        &self,
        user: &UserRecord,
        otp_id: &str,
        code: &str,
        now: u64,
    ) -> Result<Option<bool>, Status> {
        const OPERATION: &str = "confirm_mfa_enrollment";
        if Uuid::parse_str(otp_id.trim()).is_err() {
            return Ok(None);
        }
        let Some(record) = self
            .users
            .get_otp(otp_id.trim())
            .await
            .map_err(|err| sms_internal_status("confirm_sms_enrollment_load", err))?
            .filter(|record| {
                record.user_id == user.user_id
                    && is_sms(record)
                    && record
                        .correlation_id
                        .starts_with(SMS_ENROLLMENT_CORRELATION_PREFIX)
            })
        else {
            return Ok(None);
        };
        self.require_sms_allowed(user, OPERATION).await?;
        if !has_verified_phone(user) || record.delivery_address != user.phone {
            return Err(phone_changed_status(OPERATION));
        }
        if self
            .verify_otp_record(
                &record.otp_id,
                code,
                Some(authn_entity_pb::OtpType::SensitiveOperation as i32),
                now,
            )
            .await?
            .is_none()
        {
            return Ok(Some(false));
        }
        // The store checks the phone again in the same statement.
        if !self
            .users
            .enroll_sms_factor(&user.user_id, &record.delivery_address, now)
            .await
            .map_err(|err| sms_internal_status("confirm_sms_enrollment_store", err))?
        {
            return Err(phone_changed_status(OPERATION));
        }
        self.emit_sms_factor_event(user, topics::MFA_CHANGED, "sms_enrollment_confirmed")
            .await;
        Ok(Some(true))
    }

    /// `Login` with a proven password and no second factor yet: name the factors
    /// the user can finish with, and send the SMS code when it was asked for or
    /// is the only factor. An SMS-only account the tenant no longer allows gets
    /// the typed refusal (a recovery code still works), never a password-only
    /// sign-in.
    pub(super) async fn second_factor_prompt(
        &self,
        user: &UserRecord,
        requested: i32,
        now: u64,
    ) -> Result<authn_pb::LoginResponse, Status> {
        const OPERATION: &str = "login";
        use authn_entity_pb::AuthFactorKind;
        let sms_enrolled = user.sms_factor_enrolled();
        let mut factors = Vec::new();
        if !user.totp_secret_hash.trim().is_empty() {
            factors.push(AuthFactorKind::Totp as i32);
        }
        if self.count_webauthn_credentials(&user.user_id).await > 0 {
            factors.push(AuthFactorKind::Webauthn as i32);
        }
        let send_sms = login_sends_sms(requested, sms_enrolled, !factors.is_empty());
        if sms_enrolled && self.tenant_allow_sms(&user.tenant_id, OPERATION).await? == Some(true) {
            factors.push(AuthFactorKind::SmsOtp as i32);
        }
        let mut response = authn_pb::LoginResponse {
            user_id: user.user_id.clone(),
            mfa_required: true,
            mfa_factors: factors,
            ..Default::default()
        };
        if send_sms {
            self.require_sms_sign_in_factor(user, OPERATION).await?;
            let (otp_id, _code) = self
                .issue_sms_code(
                    user,
                    &user.phone,
                    authn_entity_pb::OtpType::Login2fa as i32,
                    format!("login_2fa:{}", user.user_id),
                    OPERATION,
                    now,
                )
                .await?;
            response.mfa_otp_id = otp_id;
            response.mfa_otp_destination_masked =
                super::step_up::mask_delivery_address(&user.phone);
            response.mfa_otp_expires_in_seconds =
                i32::try_from(self.config.otp_ttl_secs).unwrap_or(i32::MAX);
        }
        Ok(response)
    }

    /// Check the LOGIN_2FA code a sign-in is finished with. `Some(true)` = an
    /// SMS code, `Some(false)` = a code sent another way, `None` = not valid. An
    /// SMS code is refused by name when the tenant stopped allowing SMS, or the
    /// phone changed, since it was sent.
    pub(super) async fn verify_login_code(
        &self,
        user: &UserRecord,
        otp_id: &str,
        code: &str,
        now: u64,
    ) -> Result<Option<bool>, Status> {
        const OPERATION: &str = "login";
        let login_2fa = authn_entity_pb::OtpType::Login2fa as i32;
        if let Some(record) = self
            .users
            .get_otp(otp_id)
            .await
            .map_err(|err| sms_internal_status("login_code_load", err))?
            .filter(|record| {
                record.user_id == user.user_id && record.otp_type == login_2fa && is_sms(record)
            })
        {
            if record.delivery_address != user.phone {
                return Err(phone_changed_status(OPERATION));
            }
            self.require_sms_sign_in_factor(user, OPERATION).await?;
        }
        Ok(self
            .verify_otp_record(otp_id, code, Some(login_2fa), now)
            .await?
            .filter(|record| record.user_id == user.user_id)
            .map(|record| is_sms(&record)))
    }

    /// Audit a change of the account's SMS second factor (never the number).
    pub(super) async fn emit_sms_factor_event(
        &self,
        user: &UserRecord,
        topic: &'static str,
        reason_code: &'static str,
    ) {
        let (state, operation) = if topic == topics::MFA_CHANGED {
            ("enabled", "mfa_enable")
        } else if topic == topics::MFA_ENROLLED {
            ("pending", "mfa_enroll")
        } else {
            ("disabled", "mfa_disable")
        };
        self.emit_event(
            AuthEvent::new(
                topic,
                user.user_id.clone(),
                user.tenant_id.clone(),
                serde_json::json!({
                    "user_id": user.user_id.clone(),
                    "factor_kind": authn_entity_pb::AuthFactorKind::SmsOtp as i32,
                    "state": state,
                }),
            )
            .with_correlation(format!("{operation}:{}", user.user_id))
            .with_compliance(ComplianceEnvelope {
                actor: user.user_id.clone(),
                target_resource: user.user_id.clone(),
                operation: operation.to_string(),
                outcome: "success".to_string(),
                reason_code: reason_code.to_string(),
                auth_method: "mfa_sms".to_string(),
                ..ComplianceEnvelope::default()
            }),
        )
        .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::authn::AuthnConfig;
    use authn_entity_pb::AuthFactorKind;

    fn user_with_sms(verified_at: u64, enrolled_at: u64) -> UserRecord {
        UserRecord {
            user_id: "user-1".to_string(),
            tenant_id: "acme".to_string(),
            phone: "+8801712345678".to_string(),
            phone_verified_at_unix: verified_at,
            sms_mfa_enrolled_at_unix: enrolled_at,
            mfa_enabled: true,
            ..UserRecord::default()
        }
    }

    #[test]
    fn the_factor_counts_only_for_the_phone_it_was_confirmed_with() {
        assert!(user_with_sms(100, 100).sms_factor_enrolled());
        assert!(user_with_sms(100, 200).sms_factor_enrolled());
        assert!(!user_with_sms(100, 0).sms_factor_enrolled(), "not enrolled");
        assert!(!user_with_sms(0, 200).sms_factor_enrolled(), "not verified");
        assert!(
            !user_with_sms(300, 200).sms_factor_enrolled(),
            "a number verified after the enrolment is another number"
        );
        let no_phone = UserRecord {
            phone: String::new(),
            ..user_with_sms(100, 200)
        };
        assert!(!no_phone.sms_factor_enrolled());
    }

    #[test]
    fn login_sends_a_code_only_when_asked_or_when_sms_is_the_only_factor() {
        let unset = AuthFactorKind::Unspecified as i32;
        let sms = AuthFactorKind::SmsOtp as i32;
        let totp = AuthFactorKind::Totp as i32;
        assert!(login_sends_sms(unset, true, false));
        assert!(!login_sends_sms(unset, true, true));
        assert!(!login_sends_sms(unset, false, false));
        assert!(login_sends_sms(sms, true, true));
        // Asking without an enrolled factor reaches the typed refusal.
        assert!(login_sends_sms(sms, false, true));
        assert!(!login_sends_sms(totp, true, false));
    }

    /// A store without a policy row is a tenant that never decided: enrolment
    /// and sign-in by SMS are refused by name, before any code exists.
    #[tokio::test]
    async fn an_undecided_tenant_does_not_get_sms() {
        let svc = AuthnServiceImpl::new(AuthnConfig::default(), SecurityConfig::default());
        let user = user_with_sms(100, 200);
        let enroll = svc
            .enroll_sms_factor(&user, 1_000)
            .await
            .expect_err("enrolment needs allow_sms");
        assert_eq!(enroll.code(), tonic::Code::FailedPrecondition);
        assert!(enroll.message().contains("allow_sms"));
        let login = svc
            .second_factor_prompt(&user, 0, 1_000)
            .await
            .expect_err("an SMS-only account is refused, not let in or left waiting");
        assert_eq!(login.code(), tonic::Code::FailedPrecondition);
        // The step-up challenge a tenant already has keeps working.
        svc.require_sms_step_up(&user, "issue_mfa_challenge")
            .await
            .expect("undecided is not forbidden for step-up");
    }

    #[tokio::test]
    async fn step_up_never_uses_an_unverified_phone() {
        let svc = AuthnServiceImpl::new(AuthnConfig::default(), SecurityConfig::default());
        let refused = svc
            .require_sms_step_up(&user_with_sms(0, 0), "issue_mfa_challenge")
            .await
            .expect_err("unverified phone");
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
        assert!(refused.message().contains("verified phone"));
    }
}
