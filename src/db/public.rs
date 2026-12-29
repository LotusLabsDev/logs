use crate::{app::App, Result};
use clickhouse::{query::Query, Client};
use std::collections::BTreeSet;

/// One visibility snapshot for a request, including its in-memory messages.
pub struct PublicLogs<'a> {
    db: &'a Client,
    ids: BTreeSet<String>,
    logins: BTreeSet<String>,
}

impl App {
    pub async fn public_logs(&self) -> Result<PublicLogs<'_>> {
        let ids: BTreeSet<_> = self
            .config
            .opt_out
            .iter()
            .map(|id| id.key().clone())
            .collect();
        let mut logins = BTreeSet::new();
        if !ids.is_empty() {
            // Some imports have only a login. Include names from before a rename.
            let users = self
                .get_users(ids.iter().cloned().collect(), vec![], false)
                .await?;
            logins.extend(users.into_values().map(|name| name.to_ascii_lowercase()));
            let previous = self
                .db
                .query(
                    "SELECT DISTINCT lower(trim(LEADING ':' FROM user_login))
                     FROM username_history WHERE user_id IN (SELECT arrayJoin(?)) AND user_login != ''",
                )
                .bind(&ids)
                .fetch_all::<String>()
                .await?;
            logins.extend(previous);
            logins.remove("");
        }
        Ok(PublicLogs {
            db: &self.db,
            ids,
            logins,
        })
    }
}

impl PublicLogs<'_> {
    pub fn is_visible(&self, id: &str, login: &str) -> bool {
        if !id.is_empty() {
            return !self.ids.contains(id);
        }
        !self
            .logins
            .contains(&login.trim_start_matches(':').to_ascii_lowercase())
    }

    // Filter before aggregation, pagination and random selection for every format.
    pub(super) fn query(&self, sql: &str) -> Query {
        if self.ids.is_empty() {
            return self.db.query(&format!(
                "WITH public_messages AS (SELECT * FROM message_structured) {sql}"
            ));
        }
        let query = format!(
            "WITH public_messages AS (
                 SELECT * FROM message_structured
                 WHERE user_id NOT IN (SELECT arrayJoin(?))
                   AND (user_id != '' OR lower(trim(LEADING ':' FROM user_login))
                        NOT IN (SELECT arrayJoin(CAST(? AS Array(String)))))
             ) {sql}"
        );
        self.db.query(&query).bind(&self.ids).bind(&self.logins)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn visibility_prefers_twitch_ids_and_falls_back_to_imported_names() {
        let logs = PublicLogs {
            db: &Client::default(),
            ids: BTreeSet::from(["42".into()]),
            logins: BTreeSet::from(["hidden".into(), "old_name".into()]),
        };
        assert!(!logs.is_visible("42", "renamed"));
        assert!(!logs.is_visible("", "Hidden"));
        assert!(!logs.is_visible("", ":old_name"));
        assert!(logs.is_visible("12345", "old_name"));
        assert!(logs.is_visible("", "other"));
        assert!(logs.is_visible("", ""));
    }
}
