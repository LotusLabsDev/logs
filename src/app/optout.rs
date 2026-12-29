use super::App;
use crate::{error::Error, Result};
use dashmap::mapref::entry::Entry;
use rand::{rng, Rng};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::time::{Duration, Instant};
use uuid::Uuid;

const LIFETIME: Duration = Duration::from_secs(300);
const ALPHABET: &[u8] = b"ABCDEFGHJKLMNPQRSTUVWXYZ23456789";

#[derive(Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Challenge {
    pub code: String,
    pub token: String,
    expires_in: u64,
}

#[derive(Deserialize, JsonSchema)]
pub struct StatusRequest {
    pub code: String,
    pub token: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, JsonSchema)]
#[serde(tag = "status", rename_all = "lowercase")]
pub enum Status {
    Pending,
    Completed { username: String },
    Expired,
    Failed,
}

pub struct Verification {
    token: String,
    deadline: Instant,
    status: Status,
}

impl App {
    pub fn generate_optout(&self) -> Result<Challenge> {
        if self.optout_codes.len() >= 10_000 {
            return Err(Error::VerificationBusy);
        }
        let mut rng = rng();
        let token = Uuid::new_v4().to_string();
        let code = loop {
            let code: String = (0..8)
                .map(|_| ALPHABET[rng.random_range(0..ALPHABET.len())] as char)
                .collect();
            if let Entry::Vacant(entry) = self.optout_codes.entry(code.clone()) {
                entry.insert(Verification {
                    token: token.clone(),
                    deadline: Instant::now() + LIFETIME,
                    status: Status::Pending,
                });
                break code;
            }
        };

        // Keep the final result available if the browser was backgrounded in Twitch.
        let codes = self.optout_codes.clone();
        let key = code.clone();
        tokio::spawn(async move {
            tokio::time::sleep(LIFETIME * 2).await;
            codes.remove(&key);
        });
        Ok(Challenge {
            code,
            token,
            expires_in: LIFETIME.as_secs(),
        })
    }

    pub fn optout_status(&self, request: &StatusRequest) -> Status {
        let Some(entry) = self.optout_codes.get(&request.code) else {
            return Status::Expired;
        };
        if entry.token != request.token
            || (entry.status == Status::Pending && Instant::now() >= entry.deadline)
        {
            return Status::Expired;
        }
        entry.status.clone()
    }

    pub fn redeem_optout(&self, code: &str, id: &str, username: &str) -> anyhow::Result<()> {
        let Some(mut entry) = self.optout_codes.get_mut(code) else {
            return Ok(());
        };
        if entry.status != Status::Pending || Instant::now() >= entry.deadline {
            return Ok(());
        }
        entry.status = Status::Failed;
        self.config.set_opt_out(&[id.to_owned()], true)?;
        entry.status = Status::Completed {
            username: username.to_owned(),
        };
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn expired_codes_cannot_be_redeemed() {
        let app = App::test_app();
        let Challenge {
            code,
            token,
            expires_in,
        } = app.generate_optout().unwrap();
        assert_eq!(expires_in, 300);
        app.optout_codes.get_mut(&code).unwrap().deadline = Instant::now();
        app.redeem_optout(&code, "12345", "visible").unwrap();
        assert_eq!(
            app.optout_status(&StatusRequest { code, token }),
            Status::Expired
        );
        assert!(app.check_user_access("12345").is_ok());
    }

    #[tokio::test]
    async fn persistence_failure_does_not_confirm_or_hide_an_account() {
        let app = App::test_app(); // No config file to save to.
        let Challenge { code, token, .. } = app.generate_optout().unwrap();
        assert!(app.redeem_optout(&code, "12345", "visible").is_err());
        assert_eq!(
            app.optout_status(&StatusRequest { code, token }),
            Status::Failed
        );
        assert!(app.check_user_access("12345").is_ok());
        assert!(app.config.set_opt_out(&["42".into()], false).is_err());
        assert!(app.check_user_access("42").is_err());
    }
}
