use super::{
    responders::logs::LogsResponse,
    schema::{
        AvailableLogs, AvailableLogsParams, Channel, ChannelIdType, ChannelLogsByDatePath,
        ChannelLogsStats, ChannelParam, ChannelsList, LogsParams, LogsPathChannel, SearchParams,
        UserIdType, UserLogPathParams, UserLogsDatePath, UserLogsStats, UserNameHistoryParam,
        UserParam,
    },
};
use crate::{
    app::App,
    db::{
        self, read_available_channel_logs, read_available_user_logs, read_channel,
        read_random_channel_line, read_random_user_line, read_user,
    },
    error::Error,
    logs::{
        schema::LogRangeParams,
        stream::{LogSource, LogsStream},
    },
    web::schema::LogsPathDate,
    Result,
};
use aide::axum::IntoApiResponse;
use axum::{
    extract::{Path, Query, RawQuery, State},
    response::{IntoResponse, Redirect, Response},
    Json,
};
use axum_extra::{headers::CacheControl, TypedHeader};
use chrono::{DateTime, Days, Months, NaiveDate, NaiveTime, Utc};
use tracing::debug;

pub async fn get_channels(app: State<App>) -> impl IntoApiResponse {
    let channel_ids = app.config.channels.read().unwrap().clone();

    let channels = app
        .get_users(Vec::from_iter(channel_ids), vec![], false)
        .await
        .unwrap();

    let json = Json(ChannelsList {
        channels: channels
            .into_iter()
            .filter(|(id, _)| app.check_channel_access(id).is_ok())
            .map(|(user_id, name)| Channel { name, user_id })
            .collect(),
    });
    (no_cache_header(), json)
}

pub async fn get_channel_logs(
    Path(LogsPathChannel {
        channel_id_type,
        channel,
    }): Path<LogsPathChannel>,
    Query(range_params): Query<LogRangeParams>,
    Query(logs_params): Query<LogsParams>,
    RawQuery(query): RawQuery,
    app: State<App>,
) -> Result<Response> {
    let channel_id = match channel_id_type {
        ChannelIdType::Name => app.get_user_id_by_name(&channel).await?,
        ChannelIdType::Id => channel.clone(),
    };
    app.check_channel_access(&channel_id)?;

    if let Some(range) = range_params.range() {
        let logs = get_channel_logs_inner(&app, &channel_id, logs_params, range).await?;
        Ok(logs.into_response())
    } else {
        let available_logs =
            read_available_channel_logs(&app.public_logs().await?, &channel_id).await?;
        let latest_log = available_logs.first().ok_or(Error::NotFound)?;

        let mut new_uri = format!("/{channel_id_type}/{channel}/{latest_log}");
        if let Some(query) = query {
            new_uri.push('?');
            new_uri.push_str(&query);
        }

        Ok(Redirect::to(&new_uri).into_response())
    }
}

pub async fn get_channel_stats(
    Path(LogsPathChannel {
        channel_id_type,
        channel,
    }): Path<LogsPathChannel>,
    Query(range_params): Query<LogRangeParams>,
    app: State<App>,
) -> Result<impl IntoApiResponse> {
    let channel_id = match channel_id_type {
        ChannelIdType::Name => app.get_user_id_by_name(&channel).await?,
        ChannelIdType::Id => channel.clone(),
    };
    app.check_channel_access(&channel_id)?;
    let (message_count, stats_rows) =
        db::get_channel_stats(&app.public_logs().await?, &channel_id, range_params).await?;

    let user_ids = stats_rows.iter().map(|row| row.user_id.clone()).collect();
    let mut users = app.get_users(user_ids, vec![], false).await?;

    let top_chatters = stats_rows
        .into_iter()
        .map(|row| UserLogsStats {
            user_login: users.remove(&row.user_id),
            user_id: row.user_id,
            message_count: row.cnt,
        })
        .collect();

    Ok((
        no_cache_header(),
        Json(ChannelLogsStats {
            message_count,
            top_chatters,
        }),
    ))
}

pub async fn get_user_stats(
    Path(user_params): Path<UserLogPathParams>,
    Query(range_params): Query<LogRangeParams>,
    app: State<App>,
) -> Result<impl IntoApiResponse> {
    let (channel_id, user_id, user_login) = resolve_user_params(&user_params, &app).await?;

    let stats = db::get_user_stats(
        &app.public_logs().await?,
        &channel_id,
        user_id,
        user_login,
        range_params,
    )
    .await?;

    Ok((no_cache_header(), Json(stats)))
}

pub async fn get_channel_logs_by_date(
    app: State<App>,
    Path(channel_log_params): Path<ChannelLogsByDatePath>,
    Query(logs_params): Query<LogsParams>,
) -> Result<impl IntoApiResponse> {
    debug!("Params: {logs_params:?}");

    let channel_id = match channel_log_params.channel_info.channel_id_type {
        ChannelIdType::Name => {
            app.get_user_id_by_name(&channel_log_params.channel_info.channel)
                .await?
        }
        ChannelIdType::Id => channel_log_params.channel_info.channel.clone(),
    };
    app.check_channel_access(&channel_id)?;

    let LogsPathDate { year, month, day } = channel_log_params.date;

    let from = NaiveDate::from_ymd_opt(year.parse()?, month.parse()?, day.parse()?)
        .ok_or_else(|| Error::InvalidParam("Invalid date".to_owned()))?
        .and_time(NaiveTime::default())
        .and_utc();
    let to = from
        .checked_add_days(Days::new(1))
        .ok_or_else(|| Error::InvalidParam("Date out of range".to_owned()))?;

    get_channel_logs_inner(&app, &channel_id, logs_params, (from, to)).await
}

async fn get_channel_logs_inner(
    app: &App,
    channel_id: &str,
    params: LogsParams,
    range: (DateTime<Utc>, DateTime<Utc>),
) -> Result<impl IntoApiResponse> {
    let stream = read_channel(
        &app.public_logs().await?,
        channel_id,
        params,
        &app.flush_buffer,
        range,
    )
    .await?;

    let logs = LogsResponse {
        response_type: params.response_type(),
        stream: LogsStream::new(stream, app.config.clone()),
    };

    Ok((no_cache_header(), logs))
}

pub async fn get_user_logs(
    Path(user_params): Path<UserLogPathParams>,
    Query(range_params): Query<LogRangeParams>,
    Query(logs_params): Query<LogsParams>,
    RawQuery(query): RawQuery,
    app: State<App>,
) -> Result<impl IntoApiResponse> {
    let (channel_id, user_id, user_login) = resolve_user_params(&user_params, &app).await?;

    if let Some(range) = range_params.range() {
        let logs =
            get_user_logs_inner(&app, &channel_id, &user_id, &user_login, logs_params, range)
                .await?;
        Ok(logs.into_response())
    } else {
        let available_logs = read_available_user_logs(
            &app.public_logs().await?,
            &channel_id,
            &user_id,
            &user_login,
        )
        .await?;
        let latest_log = available_logs.first().ok_or(Error::NotFound)?;

        let UserLogPathParams {
            channel_id_type,
            channel,
            user_id_type,
            user,
        } = user_params;

        let mut new_uri =
            format!("/{channel_id_type}/{channel}/{user_id_type}/{user}/{latest_log}");
        if let Some(query) = query {
            new_uri.push('?');
            new_uri.push_str(&query);
        }
        Ok(Redirect::to(&new_uri).into_response())
    }
}

pub async fn get_user_logs_by_date(
    app: State<App>,
    Path(user_params): Path<UserLogPathParams>,
    Path(user_logs_date): Path<UserLogsDatePath>,
    Query(logs_params): Query<LogsParams>,
) -> Result<impl IntoApiResponse> {
    let (channel_id, user_id, user_login) = resolve_user_params(&user_params, &app).await?;

    let year = user_logs_date.year.parse()?;
    let month = user_logs_date.month.parse()?;

    let from = NaiveDate::from_ymd_opt(year, month, 1)
        .ok_or_else(|| Error::InvalidParam("Invalid date".to_owned()))?
        .and_time(NaiveTime::default())
        .and_utc();
    let to = from
        .checked_add_months(Months::new(1))
        .ok_or_else(|| Error::InvalidParam("Date out of range".to_owned()))?;

    get_user_logs_inner(
        &app,
        &channel_id,
        &user_id,
        &user_login,
        logs_params,
        (from, to),
    )
    .await
}

async fn get_user_logs_inner(
    app: &App,
    channel_id: &str,
    user_id: &str,
    user_login: &str,
    logs_params: LogsParams,
    range: (DateTime<Utc>, DateTime<Utc>),
) -> Result<impl IntoApiResponse> {
    let stream = read_user(
        &app.public_logs().await?,
        channel_id,
        user_id,
        user_login,
        logs_params,
        &app.flush_buffer,
        range,
    )
    .await?;

    let logs = LogsResponse {
        stream: LogsStream::new(stream, app.config.clone()),
        response_type: logs_params.response_type(),
    };

    Ok((no_cache_header(), logs))
}

pub async fn list_available_logs(
    Query(AvailableLogsParams { user, channel }): Query<AvailableLogsParams>,
    app: State<App>,
) -> Result<impl IntoApiResponse> {
    let channel_id = match channel {
        ChannelParam::ChannelId(id) => id,
        ChannelParam::Channel(name) => app.get_user_id_by_name(&name).await?,
    };
    app.check_channel_access(&channel_id)?;

    let available_logs = if let Some(user) = user {
        let (user_id, user_login) = resolve_user(&app, user).await?;
        read_available_user_logs(
            &app.public_logs().await?,
            &channel_id,
            &user_id,
            &user_login,
        )
        .await?
    } else {
        read_available_channel_logs(&app.public_logs().await?, &channel_id).await?
    };

    if !available_logs.is_empty() {
        Ok((no_cache_header(), Json(AvailableLogs { available_logs })))
    } else {
        Err(Error::NotFound)
    }
}

pub async fn random_channel_line(
    app: State<App>,
    Path(LogsPathChannel {
        channel_id_type,
        channel,
    }): Path<LogsPathChannel>,
    Query(logs_params): Query<LogsParams>,
) -> Result<impl IntoApiResponse> {
    let channel_id = match channel_id_type {
        ChannelIdType::Name => app.get_user_id_by_name(&channel).await?,
        ChannelIdType::Id => channel,
    };
    app.check_channel_access(&channel_id)?;

    let random_line = read_random_channel_line(&app.public_logs().await?, &channel_id).await?;
    let stream = LogSource::new_provided(vec![random_line])?;

    let logs = LogsResponse {
        stream: LogsStream::new(stream, app.config.clone()),
        response_type: logs_params.response_type(),
    };
    Ok((no_cache_header(), logs))
}

pub async fn random_user_line(
    app: State<App>,
    Path(user_params): Path<UserLogPathParams>,
    Query(logs_params): Query<LogsParams>,
) -> Result<impl IntoApiResponse> {
    let (channel_id, user_id, user_login) = resolve_user_params(&user_params, &app).await?;

    let random_line = read_random_user_line(
        &app.public_logs().await?,
        &channel_id,
        &user_id,
        &user_login,
    )
    .await?;
    let stream = LogSource::new_provided(vec![random_line])?;

    let logs = LogsResponse {
        stream: LogsStream::new(stream, app.config.clone()),
        response_type: logs_params.response_type(),
    };
    Ok((no_cache_header(), logs))
}

pub async fn search_user_logs(
    app: State<App>,
    Path(user_params): Path<UserLogPathParams>,
    Query(search_params): Query<SearchParams>,
    Query(logs_params): Query<LogsParams>,
) -> Result<impl IntoApiResponse> {
    let (channel_id, user_id, user_login) = resolve_user_params(&user_params, &app).await?;

    let stream = db::search_user_logs(
        &app.public_logs().await?,
        &channel_id,
        &user_id,
        &user_login,
        &search_params.q,
        logs_params,
    )
    .await?;

    let logs = LogsResponse {
        stream: LogsStream::new(stream, app.config.clone()),
        response_type: logs_params.response_type(),
    };
    Ok((no_cache_header(), logs))
}

pub async fn get_user_name_history(
    app: State<App>,
    Path(UserNameHistoryParam { user_id }): Path<UserNameHistoryParam>,
) -> Result<impl IntoApiResponse> {
    app.check_user_access(&user_id)?;

    let names = db::get_user_name_history(&app.db, &user_id).await?;

    Ok((no_cache_header(), Json(names)))
}

pub async fn optout(app: State<App>) -> Result<impl IntoApiResponse> {
    Ok((no_cache_header(), Json(app.generate_optout()?)))
}

pub async fn optout_status(
    app: State<App>,
    Json(request): Json<crate::app::optout::StatusRequest>,
) -> impl IntoApiResponse {
    (no_cache_header(), Json(app.optout_status(&request)))
}

pub fn no_cache_header() -> TypedHeader<CacheControl> {
    TypedHeader(CacheControl::new().with_no_store())
}

async fn resolve_user_params(
    params: &UserLogPathParams,
    app: &App,
) -> Result<(String, String, String)> {
    let channel_id = match params.channel_id_type {
        ChannelIdType::Name => app.get_user_id_by_name(&params.channel).await?,
        ChannelIdType::Id => params.channel.clone(),
    };
    app.check_channel_access(&channel_id)?;
    let user = match params.user_id_type {
        UserIdType::Name => UserParam::User(params.user.clone()),
        UserIdType::Id => UserParam::UserId(params.user.clone()),
    };
    let (user_id, user_login) = resolve_user(app, user).await?;
    Ok((channel_id, user_id, user_login))
}

async fn resolve_user(app: &App, user: UserParam) -> Result<(String, String)> {
    match user {
        UserParam::User(name) => {
            let id = app.get_user_id_by_name(&name).await?;
            app.check_user_access(&id)?;
            Ok((id, name.to_ascii_lowercase()))
        }
        UserParam::UserId(id) => {
            app.check_user_access(&id)?;
            let mut users = app.get_users(vec![id.clone()], vec![], false).await?;
            let login = users.remove(&id).unwrap_or_default();
            Ok((id, login))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;

    #[tokio::test]
    async fn user_and_channel_lookups_block_names_and_ids_before_reading_logs() {
        let app = App::test_app();
        for (channel, user) in [
            (
                ChannelParam::Channel("visible".into()),
                Some(UserParam::User("hidden".into())),
            ),
            (
                ChannelParam::ChannelId("12345".into()),
                Some(UserParam::UserId("42".into())),
            ),
            (ChannelParam::Channel("hidden".into()), None),
            (
                ChannelParam::ChannelId("42".into()),
                Some(UserParam::User("visible".into())),
            ),
        ] {
            let response = list_available_logs(
                Query(AvailableLogsParams { channel, user }),
                State(app.clone()),
            )
            .await
            .into_response();
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
        }
    }

    #[tokio::test]
    async fn hidden_channel_blocks_random_stats_and_latest_redirect() {
        let app = App::test_app();
        let channel = || {
            Path(LogsPathChannel {
                channel_id_type: ChannelIdType::Id,
                channel: "42".into(),
            })
        };
        let params = serde_json::from_str("{}").unwrap();
        let range = LogRangeParams {
            from: None,
            to: None,
        };
        let random = random_channel_line(State(app.clone()), channel(), Query(params)).await;
        let stats = get_channel_stats(channel(), Query(range), State(app.clone())).await;
        let latest = get_channel_logs(
            channel(),
            Query(range),
            Query(params),
            RawQuery(None),
            State(app),
        )
        .await;
        for result in [random.err(), stats.err(), latest.err()] {
            assert!(matches!(result, Some(Error::ChannelOptedOut)));
        }
    }
}
