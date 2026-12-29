use crate::{
    app::App,
    db::schema::{StructuredMessage, UnstructuredMessage},
    logs::extract::{extract_channel_and_user_from_raw, extract_raw_timestamp},
    ShutdownRx,
};
use anyhow::{anyhow, Context};
use chrono::Utc;
use lazy_static::lazy_static;
use prometheus::{register_int_counter_vec, IntCounterVec};
use std::time::Duration;
use tokio::{
    sync::mpsc::{Receiver, Sender},
    time::sleep,
};
use tracing::{debug, error, info, log::warn, trace};
use twitch_irc::{
    login::LoginCredentials,
    message::{AsRawIRC, IRCMessage, PrivmsgMessage, ServerMessage},
    ClientConfig, SecureTCPTransport, TwitchIRCClient,
};

const CHANNEL_REJOIN_INTERVAL_SECONDS: u64 = 3600;
const CHANENLS_REFETCH_RETRY_INTERVAL_SECONDS: u64 = 5;

type TwitchClient<C> = TwitchIRCClient<SecureTCPTransport, C>;

#[derive(Debug)]
pub enum BotMessage {
    JoinChannels(Vec<String>),
    PartChannels(Vec<String>),
}

lazy_static! {
    static ref MESSAGES_RECEIVED_COUNTERS: IntCounterVec = register_int_counter_vec!(
        "rustlog_messages_received",
        "How many messages were written",
        &["channel_id"]
    )
    .unwrap();
}

const VERIFICATION_CHANNEL: &str = "lotuslabsdev";
const COMMAND_PREFIX: &str = "!rustlog ";

pub async fn run<C: LoginCredentials>(
    login_credentials: C,
    app: App,
    writer_tx: Sender<StructuredMessage<'static>>,
    shutdown_rx: ShutdownRx,
    command_rx: Receiver<BotMessage>,
) {
    let bot = Bot::new(app, writer_tx);
    bot.run(login_credentials, shutdown_rx, command_rx).await;
}

#[derive(Clone)]
struct Bot {
    app: App,
    writer_tx: Sender<StructuredMessage<'static>>,
}

impl Bot {
    pub fn new(app: App, writer_tx: Sender<StructuredMessage<'static>>) -> Bot {
        Self { app, writer_tx }
    }

    pub async fn run<C: LoginCredentials>(
        self,
        login_credentials: C,
        mut shutdown_rx: ShutdownRx,
        mut command_rx: Receiver<BotMessage>,
    ) {
        let client_config = ClientConfig::new_simple(login_credentials);
        let (mut receiver, client) = TwitchIRCClient::<SecureTCPTransport, C>::new(client_config);

        let app = self.app.clone();
        let join_client = client.clone();
        tokio::spawn(async move {
            loop {
                join_client
                    .join(VERIFICATION_CHANNEL.to_owned())
                    .expect("Invalid verification channel");
                let channel_ids = app.config.channels.read().unwrap().clone();

                let interval = match app
                    .get_users(Vec::from_iter(channel_ids), vec![], true)
                    .await
                {
                    Ok(users) => {
                        info!("Joining {} channels", users.len());
                        for channel_login in users.into_values() {
                            if channel_login == VERIFICATION_CHANNEL {
                                continue;
                            }
                            debug!("Logging channel {channel_login}");
                            join_client
                                .join(channel_login)
                                .expect("Failed to join channel");
                        }
                        CHANNEL_REJOIN_INTERVAL_SECONDS
                    }
                    Err(err) => {
                        error!("Could not fetch users list: {err}");
                        CHANENLS_REFETCH_RETRY_INTERVAL_SECONDS
                    }
                };
                sleep(Duration::from_secs(interval)).await;
            }
        });

        let bot = self.clone();
        let msg_client = client.clone();
        tokio::spawn(async move {
            while let Some(msg) = command_rx.recv().await {
                match msg {
                    BotMessage::JoinChannels(channels) => {
                        if let Err(err) = bot
                            .update_channels(
                                &msg_client,
                                &channels.iter().map(String::as_str).collect::<Vec<_>>(),
                                ChannelAction::Join,
                            )
                            .await
                        {
                            error!("Could not join channels: {err}");
                        }
                    }
                    BotMessage::PartChannels(channels) => {
                        if let Err(err) = bot
                            .update_channels(
                                &msg_client,
                                &channels.iter().map(String::as_str).collect::<Vec<_>>(),
                                ChannelAction::Part,
                            )
                            .await
                        {
                            error!("Could not join channels: {err}");
                        }
                    }
                }
            }
        });

        loop {
            tokio::select! {
                Some(msg) = receiver.recv() => {
                    if let Err(e) = self.handle_message(msg, &client).await {
                        error!("Could not handle message: {e}");
                    }
                }
                _ = shutdown_rx.changed() => {
                    debug!("Shutting down bot task");
                    break;
                }
            }
        }
    }

    async fn handle_message<C: LoginCredentials>(
        &self,
        msg: ServerMessage,
        client: &TwitchClient<C>,
    ) -> anyhow::Result<()> {
        if let ServerMessage::Privmsg(privmsg) = &msg {
            if self.handle_optout(privmsg)? {
                return Ok(());
            }
            trace!("Processing message {}", privmsg.message_text);
            if let Some(cmd) = privmsg.message_text.strip_prefix(COMMAND_PREFIX) {
                if let Err(err) = self
                    .handle_command(cmd, client, &privmsg.sender.login)
                    .await
                {
                    warn!("Could not handle command {cmd}: {err:#}");
                }
            }
        }

        self.write_message(msg).await?;

        Ok(())
    }

    fn handle_optout(&self, message: &PrivmsgMessage) -> anyhow::Result<bool> {
        let mut words = message.message_text.split_whitespace();
        if words.next() != Some("!lotuslogs") || words.next() != Some("optout") {
            return Ok(false);
        }
        // Shared chat can relay a message sent in a different Twitch room.
        let source = message
            .source
            .tags
            .0
            .get("source-room-id")
            .and_then(|id| id.as_deref());
        if message.channel_login == VERIFICATION_CHANNEL
            && source.is_none_or(|id| id == message.channel_id)
        {
            if let (Some(code), None) = (words.next(), words.next()) {
                self.app.redeem_optout(
                    &code.to_ascii_uppercase(),
                    &message.sender.id,
                    &message.sender.login,
                )?;
            }
        }
        // A verification command is never part of the public chat archive.
        Ok(true)
    }

    fn check_admin(&self, user_login: &str) -> anyhow::Result<()> {
        if self
            .app
            .config
            .admins
            .iter()
            .any(|login| login == user_login)
        {
            Ok(())
        } else {
            Err(anyhow!("User {user_login} is not an admin"))
        }
    }

    async fn write_message(&self, msg: ServerMessage) -> anyhow::Result<()> {
        // Ignore
        if matches!(msg, ServerMessage::RoomState(_)) {
            return Ok(());
        }

        let irc_message = IRCMessage::from(msg);

        if let Some((channel_id, maybe_user_id)) = extract_channel_and_user_from_raw(&irc_message) {
            // Joining the verification room alone must not enable logging for it.
            if !self
                .app
                .config
                .channels
                .read()
                .unwrap()
                .contains(channel_id)
            {
                return Ok(());
            }
            if !channel_id.is_empty() {
                MESSAGES_RECEIVED_COUNTERS
                    .with_label_values(&[channel_id])
                    .inc();
            }

            let timestamp = extract_raw_timestamp(&irc_message)
                .unwrap_or_else(|| Utc::now().timestamp_millis().try_into().unwrap());
            let user_id = maybe_user_id.unwrap_or_default().to_owned();

            let raw_irc = irc_message.as_raw_irc();
            let unstructured = UnstructuredMessage {
                channel_id,
                user_id: &user_id,
                timestamp,
                raw: &raw_irc,
            };
            match StructuredMessage::from_unstructured(&unstructured) {
                Ok(msg) => {
                    self.writer_tx.send(msg.into_owned()).await?;
                }
                Err(err) => {
                    error!("Could not convert message {unstructured:?} to be logged: {err}");
                }
            }
        }

        Ok(())
    }

    async fn handle_command<C: LoginCredentials>(
        &self,
        cmd: &str,
        client: &TwitchClient<C>,
        sender_login: &str,
    ) -> anyhow::Result<()> {
        debug!("Processing command {cmd}");
        let mut split = cmd.split_whitespace();
        if let Some(action) = split.next() {
            let args: Vec<&str> = split.collect();

            match action {
                "join" => {
                    self.check_admin(sender_login)?;
                    self.update_channels(client, &args, ChannelAction::Join)
                        .await?
                }
                "leave" | "part" => {
                    self.check_admin(sender_login)?;
                    self.update_channels(client, &args, ChannelAction::Part)
                        .await?
                }
                "optout" => {
                    self.check_admin(sender_login)?;
                    let login = args.first().context("No Twitch login provided")?;
                    let id = self.app.get_user_id_by_name(login).await?;
                    self.app.config.set_opt_out(&[id], true)?;
                }
                _ => (),
            }
        }

        Ok(())
    }

    async fn update_channels<C: LoginCredentials>(
        &self,
        client: &TwitchClient<C>,
        channels: &[&str],
        action: ChannelAction,
    ) -> anyhow::Result<()> {
        if channels.is_empty() {
            return Err(anyhow!("no channels specified"));
        }

        let channels = self
            .app
            .get_users(
                vec![],
                channels.iter().map(ToString::to_string).collect(),
                false,
            )
            .await?;

        {
            let mut config_channels = self.app.config.channels.write().unwrap();

            for (channel_id, channel_name) in channels {
                match action {
                    ChannelAction::Join => {
                        info!("Joining channel {channel_name}");
                        config_channels.insert(channel_id);
                        client.join(channel_name)?;
                    }
                    ChannelAction::Part => {
                        info!("Parting channel {channel_name}");
                        config_channels.remove(&channel_id);
                        if channel_name != VERIFICATION_CHANNEL {
                            client.part(channel_name);
                        }
                    }
                }
            }
        }

        self.app.config.save()?;

        Ok(())
    }
}

enum ChannelAction {
    Join,
    Part,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        app::optout::{Status, StatusRequest},
        config::Config,
    };
    use std::{fs, sync::Arc};

    #[tokio::test]
    async fn only_local_lotuslabsdev_messages_can_redeem_once() {
        let path = std::env::temp_dir().join(format!("rustlog-{}.json", uuid::Uuid::new_v4()));
        fs::write(&path, include_str!("../config.dist.json")).unwrap();
        let mut app = App::test_app();
        app.config = Arc::new(Config::load(&path).unwrap());
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let bot = Bot::new(app.clone(), tx);
        let challenge = app.generate_optout().unwrap();
        let request = StatusRequest {
            code: challenge.code,
            token: challenge.token,
        };
        let message = |channel: &str, sender: &str, source: &str| {
            let raw = format!(
                "@{source}badge-info=;badges=;color=;mod=0;subscriber=0;turbo=0;user-type=;display-name=Alice;emotes=;id=e9d998c3-36f1-430f-89ec-6b887c28af36;room-id=77;tmi-sent-ts=1594545155039;user-id={sender} :alice!alice@alice.tmi.twitch.tv PRIVMSG #{channel} :!lotuslogs optout {}",
                request.code
            );
            PrivmsgMessage::try_from(IRCMessage::parse(&raw).unwrap()).unwrap()
        };
        bot.handle_optout(&message("another", "3", "")).unwrap();
        bot.handle_optout(&message("lotuslabsdev", "3", "source-room-id=99;"))
            .unwrap();
        assert_eq!(app.optout_status(&request), Status::Pending);
        let local = message("lotuslabsdev", "7", "");
        bot.handle_optout(&local).unwrap();
        bot.handle_optout(&message("lotuslabsdev", "3", ""))
            .unwrap();
        assert_eq!(
            app.optout_status(&request),
            Status::Completed {
                username: "alice".into()
            }
        );
        assert_eq!(
            app.optout_status(&StatusRequest {
                code: request.code,
                token: "wrong".into()
            }),
            Status::Expired
        );
        let saved = Config::load(&path).unwrap();
        fs::remove_file(path).unwrap();
        assert!(saved.opt_out.contains_key("7"));
        assert!(!saved.opt_out.contains_key("3"));
        bot.write_message(ServerMessage::Privmsg(local))
            .await
            .unwrap();
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn opt_out_keeps_logging_user_and_channel() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let bot = Bot::new(App::test_app(), tx);
        bot.app.config.channels.write().unwrap().insert("42".into());
        for (user, room) in [("42", "12345"), ("12345", "42")] {
            let raw = format!(
                "@badge-info=;badges=;color=;mod=0;subscriber=0;turbo=0;user-type=;display-name=Chatter;emotes=;id=e9d998c3-36f1-430f-89ec-6b887c28af36;room-id={room};tmi-sent-ts=1594545155039;user-id={user} :chatter!chatter@chatter.tmi.twitch.tv PRIVMSG #room :hello"
            );
            let msg = ServerMessage::try_from(IRCMessage::parse(&raw).unwrap()).unwrap();
            bot.write_message(msg).await.unwrap();
            let stored = rx.try_recv().unwrap();
            assert_eq!(stored.user_id, user);
            assert_eq!(stored.channel_id, room);
            assert_eq!(stored.user_friendly_text(), "hello");
        }
    }
}
