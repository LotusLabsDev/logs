mod buffer_response;
mod cursor;
mod multi_query;

pub use buffer_response::FlushBufferResponse;
use cursor::CursorStream;
use multi_query::MultiQueryStream;

use crate::{config::Config, db::schema::StructuredMessage, error::Error, Result};
use clickhouse::query::RowCursor;
use futures::{Stream, StreamExt};
use std::{
    ops::DerefMut,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

pub enum LogSource {
    Cursor(CursorStream),
    MultiQuery(MultiQueryStream),
    Provided(Option<Vec<StructuredMessage<'static>>>),
}

impl LogSource {
    pub async fn new_cursor(
        cursor: RowCursor<StructuredMessage<'static>>,
        buffer_response: FlushBufferResponse,
    ) -> Result<Self> {
        Ok(Self::Cursor(
            CursorStream::new(cursor, buffer_response).await?,
        ))
    }

    pub fn new_provided(messages: Vec<StructuredMessage<'static>>) -> Result<Self> {
        if messages.is_empty() {
            Err(Error::NotFound)
        } else {
            Ok(Self::Provided(Some(messages)))
        }
    }

    pub fn new_multi_query(
        cursors: Vec<RowCursor<StructuredMessage<'static>>>,
        buffer_response: FlushBufferResponse,
    ) -> Result<Self> {
        // if streams.is_empty() {
        //     return Err(Error::NotFound);
        // }

        Ok(Self::MultiQuery(MultiQueryStream::new(
            cursors,
            buffer_response,
        )))
    }
}

impl Stream for LogSource {
    type Item = Result<Vec<StructuredMessage<'static>>>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.deref_mut() {
            LogSource::Cursor(stream) => stream.poll_next_unpin(cx),
            LogSource::MultiQuery(stream) => stream.poll_next_unpin(cx),
            LogSource::Provided(values) => Poll::Ready(values.take().map(Ok)),
        }
    }
}

pub struct LogsStream {
    source: LogSource,
    config: Arc<Config>,
}

impl LogsStream {
    pub fn new(source: LogSource, config: Arc<Config>) -> Self {
        Self { source, config }
    }
}

impl Stream for LogsStream {
    type Item = Result<Vec<StructuredMessage<'static>>>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut result = self.source.poll_next_unpin(cx);
        if let Poll::Ready(Some(Ok(messages))) = &mut result {
            for message in messages {
                // Twitch embeds the original text inside another user's reply tags.
                if message.extra_tags.iter().any(|(key, value)| {
                    matches!(
                        key.as_ref(),
                        "reply-parent-user-id" | "reply-thread-parent-user-id"
                    ) && self.config.opt_out.contains_key(value.as_ref())
                }) {
                    message
                        .extra_tags
                        .retain(|(key, _)| !key.starts_with("reply-"));
                }
            }
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{app::App, db::schema::UnstructuredMessage};

    #[tokio::test]
    async fn public_replies_do_not_quote_hidden_messages() {
        let reply = UnstructuredMessage {
            channel_id: "12345",
            user_id: "10",
            timestamp: 1709251274940,
            raw: "@reply-parent-user-id=42;reply-parent-msg-body=private :user!user@user.tmi.twitch.tv PRIVMSG #visible :hello",
        };
        let original = StructuredMessage::from_unstructured(&reply)
            .unwrap()
            .into_owned();
        let source = LogSource::new_provided(vec![original.clone()]).unwrap();
        let mut stream = LogsStream::new(source, App::test_app().config);
        let messages = stream.next().await.unwrap().unwrap();
        assert_eq!(messages[0].user_friendly_text(), "hello");
        assert!(!messages[0].to_raw_irc().contains("private"));
        assert!(original.to_raw_irc().contains("private"));
    }
}
