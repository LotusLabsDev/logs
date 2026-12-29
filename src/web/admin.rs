use crate::{app::App, bot::BotMessage, error::Error};
use aide::{
    openapi::{
        HeaderStyle, Parameter, ParameterData, ParameterSchemaOrContent, ReferenceOr, SchemaObject,
    },
    transform::TransformOperation,
};
use axum::{
    extract::{Path, Request, State},
    http::header::{HeaderValue, CACHE_CONTROL},
    middleware::Next,
    response::{IntoResponse, Response},
    Extension, Json,
};
use reqwest::StatusCode;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use tokio::sync::mpsc::Sender;

pub async fn admin_auth(
    app: State<App>,
    request: Request,
    next: Next,
) -> Result<Response, impl IntoResponse> {
    if let Some(admin_key) = app
        .config
        .admin_api_key
        .as_ref()
        .filter(|key| !key.is_empty())
    {
        if request
            .headers()
            .get("X-Api-Key")
            .and_then(|value| value.to_str().ok())
            == Some(admin_key)
        {
            let mut response = next.run(request).await;
            response
                .headers_mut()
                .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
            return Ok(response);
        }
    }

    Err((StatusCode::FORBIDDEN, "No, I don't think so"))
}

pub fn admin_auth_doc(op: &mut TransformOperation) {
    let schema = aide::generate::in_context(|ctx| ctx.schema.subschema_for::<String>());

    op.inner_mut()
        .parameters
        .push(ReferenceOr::Item(Parameter::Header {
            parameter_data: ParameterData {
                name: "X-Api-Key".to_owned(),
                description: Some("Configured admin API key".to_owned()),
                required: true,
                deprecated: None,
                format: ParameterSchemaOrContent::Schema(SchemaObject {
                    json_schema: schema,
                    external_docs: None,
                    example: None,
                }),
                example: None,
                examples: Default::default(),
                explode: None,
                extensions: Default::default(),
            },
            style: HeaderStyle::Simple,
        }));
}

#[derive(Deserialize, JsonSchema)]
pub struct ChannelsRequest {
    /// List of channel ids
    pub channels: Vec<String>,
}

#[derive(Deserialize, JsonSchema)]
pub struct OptOutRequest {
    /// Twitch logins or numeric Twitch IDs prefixed with "id:", e.g. ["alice", "id:12345"].
    users: Vec<String>,
}

#[derive(Deserialize, JsonSchema)]
pub struct OptOutPath {
    /// Twitch login or id:12345.
    username: String,
}

#[derive(Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct OptOutRecord {
    user_id: String,
    username: Option<String>,
    opted_out: bool,
}

async fn resolve_users(app: &App, users: Vec<String>) -> Result<Vec<String>, Error> {
    if users.is_empty() {
        return Err(Error::InvalidParam("Provide at least one user".into()));
    }
    let mut ids = BTreeSet::new();
    let mut names = BTreeSet::new();
    for user in users {
        let user = user.trim().to_ascii_lowercase();
        if let Some(id) = user.strip_prefix("id:") {
            let id: u64 = id.parse()?;
            if id == 0 {
                return Err(Error::InvalidParam("Invalid Twitch ID".into()));
            }
            ids.insert(id.to_string());
        } else if (1..=25).contains(&user.len())
            && user.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            names.insert(user);
        } else {
            return Err(Error::InvalidParam(
                "Expected a Twitch login or id:12345".into(),
            ));
        }
    }
    if !names.is_empty() {
        let resolved = app
            .get_users(vec![], names.iter().cloned().collect(), false)
            .await?;
        if resolved.len() != names.len() {
            return Err(Error::NotFound);
        }
        ids.extend(resolved.into_keys());
    }
    Ok(ids.into_iter().collect())
}

fn record(app: &App, user_id: String) -> OptOutRecord {
    OptOutRecord {
        username: app.users.get_login(&user_id).flatten(),
        opted_out: app.config.opt_out.contains_key(&user_id),
        user_id,
    }
}

async fn update_optouts(
    app: &App,
    request: OptOutRequest,
    hidden: bool,
) -> Result<Json<Vec<OptOutRecord>>, Error> {
    let ids = resolve_users(app, request.users).await?;
    app.config.set_opt_out(&ids, hidden)?;
    Ok(Json(ids.into_iter().map(|id| record(app, id)).collect()))
}

pub async fn add_optouts(
    State(app): State<App>,
    Json(request): Json<OptOutRequest>,
) -> Result<Json<Vec<OptOutRecord>>, Error> {
    update_optouts(&app, request, true).await
}

pub async fn remove_optouts(
    State(app): State<App>,
    Json(request): Json<OptOutRequest>,
) -> Result<Json<Vec<OptOutRecord>>, Error> {
    update_optouts(&app, request, false).await
}

pub async fn get_optout(
    State(app): State<App>,
    Path(path): Path<OptOutPath>,
) -> Result<Json<OptOutRecord>, Error> {
    let mut ids = resolve_users(&app, vec![path.username]).await?;
    Ok(Json(record(&app, ids.pop().ok_or(Error::NotFound)?)))
}

pub async fn list_optouts(State(app): State<App>) -> Result<Json<Vec<OptOutRecord>>, Error> {
    let mut ids: Vec<_> = app
        .config
        .opt_out
        .iter()
        .map(|entry| entry.key().clone())
        .collect();
    ids.sort();
    app.get_users(ids.clone(), vec![], false).await?;
    Ok(Json(ids.into_iter().map(|id| record(&app, id)).collect()))
}

pub async fn add_channels(
    Extension(bot_tx): Extension<Sender<BotMessage>>,
    app: State<App>,
    Json(ChannelsRequest { channels }): Json<ChannelsRequest>,
) -> Result<(), Error> {
    let users = app.get_users(channels, vec![], false).await?;
    let names = users.into_values().collect();

    bot_tx.send(BotMessage::JoinChannels(names)).await.unwrap();

    Ok(())
}

pub async fn remove_channels(
    Extension(bot_tx): Extension<Sender<BotMessage>>,
    app: State<App>,
    Json(ChannelsRequest { channels }): Json<ChannelsRequest>,
) -> Result<(), Error> {
    let users = app.get_users(channels, vec![], false).await?;
    let names = users.into_values().collect();

    bot_tx.send(BotMessage::PartChannels(names)).await.unwrap();

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use std::{fs, sync::Arc};

    #[tokio::test]
    async fn bulk_updates_validate_before_writing_and_persist_both_directions() {
        let path = std::env::temp_dir().join(format!("rustlog-{}.json", uuid::Uuid::new_v4()));
        fs::write(&path, include_str!("../../config.dist.json")).unwrap();
        let mut app = App::test_app();
        app.config = Arc::new(Config::load(&path).unwrap());
        app.users.insert_optional(None, Some("missing".into()));
        let invalid = OptOutRequest {
            users: vec!["visible".into(), "missing".into()],
        };
        assert!(matches!(
            update_optouts(&app, invalid, true).await,
            Err(Error::NotFound)
        ));
        assert!(app.config.opt_out.is_empty());

        let request = || {
            Json(OptOutRequest {
                users: vec!["Visible".into(), "id:42".into(), "id:12345".into()],
            })
        };
        let added = add_optouts(State(app.clone()), request()).await.unwrap();
        assert_eq!(added.len(), 2);
        assert!(added.iter().all(|user| user.opted_out));
        assert_eq!(Config::load(&path).unwrap().opt_out.len(), 2);
        assert_eq!(list_optouts(State(app.clone())).await.unwrap().len(), 2);
        let removed = remove_optouts(State(app.clone()), request()).await.unwrap();
        assert!(removed.iter().all(|user| !user.opted_out));
        assert!(Config::load(&path).unwrap().opt_out.is_empty());
        fs::remove_file(path).unwrap();
    }
}
