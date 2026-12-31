#[cfg(feature = "discord")]
use crate::{
    chat::discord::{DiscordBot, DiscordError},
    manifest::chat::{DiscordConfig, DiscordEvent},
};
#[cfg(feature = "telegram")]
use crate::{
    chat::telegram::{TelegramBot, TelegramError},
    manifest::chat::{TelegramConfig, TelegramEvent},
};
use crate::{
    chat::{
        opsgenie::{OpsGenieBot, OpsGenieError},
        pagerduty::{PagerDutyBot, PagerDutyError},
        slack::{SlackBot, SlackError},
        template::Template,
        twilio::{TwilioBot, TwilioError},
    },
    event::{filter_by_expression, filter_event_data_by_conditions, EventMessage},
    manifest::chat::{
        ChatConfig, OpsGenieConfig, OpsGenieEvent, PagerDutyConfig, PagerDutyEvent, SlackConfig,
        SlackEvent, TwilioConfig, TwilioEvent,
    },
};
use alloy::primitives::U64;
use futures::future::join_all;
use serde_json::Value;
#[cfg(feature = "discord")]
use serenity::all::ChannelId;
use std::sync::Arc;
#[cfg(feature = "telegram")]
use teloxide::types::ChatId;
use thiserror::Error;
use tokio::task::{self, JoinError, JoinHandle};

type SendMessage = Vec<JoinHandle<Result<(), ChatError>>>;

#[derive(Error, Debug)]
pub enum ChatError {
    #[error("Telegram error: {0}")]
    #[cfg(feature = "telegram")]
    Telegram(#[from] TelegramError),

    #[error("Discord error: {0}")]
    #[cfg(feature = "discord")]
    Discord(#[from] DiscordError),

    #[error("Slack error: {0}")]
    Slack(#[from] SlackError),

    #[error("Twilio error: {0}")]
    Twilio(#[from] TwilioError),

    #[error("PagerDuty error: {0}")]
    PagerDuty(#[from] PagerDutyError),

    #[error("OpsGenie error: {0}")]
    OpsGenie(#[from] OpsGenieError),

    #[error("Task failed: {0}")]
    JoinError(JoinError),
}

#[derive(Debug, Clone)]
#[cfg(feature = "telegram")]
struct TelegramInstance {
    config: TelegramConfig,
    client: Arc<TelegramBot>,
}

#[derive(Debug)]
#[cfg(feature = "discord")]
struct DiscordInstance {
    config: DiscordConfig,
    client: Arc<DiscordBot>,
}

#[derive(Debug)]
struct SlackInstance {
    config: SlackConfig,
    client: Arc<SlackBot>,
}

#[derive(Debug, Clone)]
struct TwilioInstance {
    config: TwilioConfig,
    client: Arc<TwilioBot>,
}

#[derive(Debug, Clone)]
struct PagerDutyInstance {
    config: PagerDutyConfig,
    client: Arc<PagerDutyBot>,
}

#[derive(Debug, Clone)]
struct OpsGenieInstance {
    config: OpsGenieConfig,
    client: Arc<OpsGenieBot>,
}

pub struct ChatClients {
    #[cfg(feature = "telegram")]
    telegram: Option<Vec<TelegramInstance>>,
    #[cfg(feature = "discord")]
    discord: Option<Vec<DiscordInstance>>,
    slack: Option<Vec<SlackInstance>>,
    twilio: Option<Vec<TwilioInstance>>,
    pagerduty: Option<Vec<PagerDutyInstance>>,
    opsgenie: Option<Vec<OpsGenieInstance>>,
}

impl ChatClients {
    pub async fn new(chat_config: ChatConfig) -> Self {
        #[cfg(feature = "telegram")]
        let telegram = chat_config.telegram.map(|config| {
            config
                .into_iter()
                .map(|config| {
                    let client = Arc::new(TelegramBot::new(&config.bot_token));
                    TelegramInstance { config, client }
                })
                .collect()
        });

        #[cfg(feature = "discord")]
        let discord = chat_config.discord.map(|config| {
            config
                .into_iter()
                .map(|config| {
                    let client = Arc::new(DiscordBot::new(&config.bot_token));
                    DiscordInstance { config, client }
                })
                .collect()
        });

        let slack = chat_config.slack.map(|config| {
            config
                .into_iter()
                .map(|config| {
                    let client = Arc::new(SlackBot::new(config.bot_token.clone()));
                    SlackInstance { config, client }
                })
                .collect()
        });

        let twilio = chat_config.twilio.map(|config| {
            config
                .into_iter()
                .map(|config| {
                    let client = Arc::new(TwilioBot::new(
                        config.account_sid.clone(),
                        config.auth_token.clone(),
                        config.from_number.clone(),
                    ));
                    TwilioInstance { config, client }
                })
                .collect()
        });

        let pagerduty = chat_config.pagerduty.map(|config| {
            config
                .into_iter()
                .map(|config| {
                    let client = Arc::new(PagerDutyBot::new(
                        config.routing_key.clone(),
                        config.severity.clone(),
                    ));
                    PagerDutyInstance { config, client }
                })
                .collect()
        });

        let opsgenie = chat_config.opsgenie.map(|config| {
            config
                .into_iter()
                .map(|config| {
                    let client =
                        Arc::new(OpsGenieBot::new(config.api_key.clone(), config.priority.clone()));
                    OpsGenieInstance { config, client }
                })
                .collect()
        });

        Self {
            #[cfg(feature = "telegram")]
            telegram,
            #[cfg(feature = "discord")]
            discord,
            slack,
            twilio,
            pagerduty,
            opsgenie,
        }
    }

    fn find_accepted_block_range(&self, from_block: &U64, to_block: &U64) -> U64 {
        if from_block > to_block {
            panic!("Invalid range: from_block must be less than or equal to to_block");
        }

        match from_block.overflowing_add(to_block - from_block) {
            (result, false) => result,
            (_, true) => U64::MAX,
        }
    }

    pub fn is_in_block_range_to_send(&self, from_block: &U64, to_block: &U64) -> bool {
        // only 10 blocks at a time else rate limits will kick in
        U64::from(10) <= self.find_accepted_block_range(from_block, to_block)
    }

    fn has_any_chat(&self) -> bool {
        [
            #[cfg(feature = "telegram")]
            self.telegram.is_some(),
            #[cfg(feature = "discord")]
            self.discord.is_some(),
            self.slack.is_some(),
            self.twilio.is_some(),
            self.pagerduty.is_some(),
            self.opsgenie.is_some(),
        ]
        .into_iter()
        .any(|enabled| enabled)
    }

    #[cfg(feature = "telegram")]
    fn telegram_send_message_tasks(
        &self,
        instance: &TelegramInstance,
        event_for: &TelegramEvent,
        events_data: &[Value],
    ) -> SendMessage {
        let tasks: Vec<_> = events_data
            .iter()
            .filter(|event_data| {
                // Filter expression has priority over conditions
                // If both are present, the filter expression will be used
                // If neither is present, all events will be sent
                if let Some(expression) = &event_for.filter_expression {
                    let result = filter_by_expression(expression, event_data);

                    return result.unwrap_or_else(|e| {
                        tracing::error!("Error evaluating filter expression: {}", e);
                        false
                    });
                }
                if let Some(conditions) = &event_for.conditions {
                    return filter_event_data_by_conditions(event_data, conditions);
                }
                true
            })
            .map(|event_data| {
                let client = Arc::clone(&instance.client);
                let chat_id = ChatId(instance.config.chat_id);
                let message = Template::new(event_for.template_inline.clone())
                    .parse_template_inline(event_data);
                task::spawn(async move {
                    client.send_message(chat_id, &message).await?;
                    Ok(())
                })
            })
            .collect();
        tasks
    }

    #[cfg(feature = "discord")]
    fn discord_send_message_tasks(
        &self,
        instance: &DiscordInstance,
        event_for: &DiscordEvent,
        events_data: &[Value],
    ) -> SendMessage {
        let tasks: Vec<_> = events_data
            .iter()
            .filter(|event_data| {
                // Filter expression has priority over conditions
                // If both are present, the filter expression will be used
                // If neither is present, all events will be sent
                if let Some(expression) = &event_for.filter_expression {
                    let result = filter_by_expression(expression, event_data);

                    return result.unwrap_or_else(|e| {
                        tracing::error!("Error evaluating filter expression: {}", e);
                        false
                    });
                }
                if let Some(conditions) = &event_for.conditions {
                    return filter_event_data_by_conditions(event_data, conditions);
                }
                true
            })
            .map(|event_data| {
                let client = Arc::clone(&instance.client);
                let channel_id = ChannelId::new(instance.config.channel_id);
                let message = Template::new(event_for.template_inline.clone())
                    .parse_template_inline(event_data);
                task::spawn(async move {
                    client.send_message(channel_id, &message).await?;
                    Ok(())
                })
            })
            .collect();
        tasks
    }

    fn slack_send_message_tasks(
        &self,
        instance: &SlackInstance,
        event_for: &SlackEvent,
        events_data: &[Value],
    ) -> SendMessage {
        let tasks: Vec<_> = events_data
            .iter()
            .filter(|event_data| {
                // Filter expression has priority over conditions
                // If both are present, the filter expression will be used
                // If neither is present, all events will be sent
                if let Some(expression) = &event_for.filter_expression {
                    let result = filter_by_expression(expression, event_data);

                    return result.unwrap_or_else(|e| {
                        tracing::error!("Error evaluating filter expression: {}", e);
                        false
                    });
                }
                if let Some(conditions) = &event_for.conditions {
                    return filter_event_data_by_conditions(event_data, conditions);
                }
                true
            })
            .map(|event_data| {
                let client = Arc::clone(&instance.client);
                let channel = instance.config.channel.clone();
                let message = Template::new(event_for.template_inline.clone())
                    .parse_template_inline(event_data);
                task::spawn(async move {
                    client.send_message(&channel, &message).await?;
                    Ok(())
                })
            })
            .collect();
        tasks
    }

    fn twilio_send_message_tasks(
        &self,
        instance: &TwilioInstance,
        event_for: &TwilioEvent,
        events_data: &[Value],
    ) -> SendMessage {
        let tasks: Vec<_> = events_data
            .iter()
            .filter(|event_data| {
                if let Some(expression) = &event_for.filter_expression {
                    let result = filter_by_expression(expression, event_data);

                    return result.unwrap_or_else(|e| {
                        tracing::error!("Error evaluating filter expression: {}", e);
                        false
                    });
                }
                if let Some(conditions) = &event_for.conditions {
                    return filter_event_data_by_conditions(event_data, conditions);
                }
                true
            })
            .map(|event_data| {
                let client = Arc::clone(&instance.client);
                let to_number = instance.config.to_number.clone();
                let message = Template::new(event_for.template_inline.clone())
                    .parse_template_inline(event_data);
                task::spawn(async move {
                    client.send_message(&to_number, &message).await?;
                    Ok(())
                })
            })
            .collect();
        tasks
    }

    fn pagerduty_send_message_tasks(
        &self,
        instance: &PagerDutyInstance,
        event_for: &PagerDutyEvent,
        events_data: &[Value],
    ) -> SendMessage {
        let tasks: Vec<_> = events_data
            .iter()
            .filter(|event_data| {
                if let Some(expression) = &event_for.filter_expression {
                    let result = filter_by_expression(expression, event_data);

                    return result.unwrap_or_else(|e| {
                        tracing::error!("Error evaluating filter expression: {}", e);
                        false
                    });
                }
                if let Some(conditions) = &event_for.conditions {
                    return filter_event_data_by_conditions(event_data, conditions);
                }
                true
            })
            .map(|event_data| {
                let client = Arc::clone(&instance.client);
                let message = Template::new(event_for.template_inline.clone())
                    .parse_template_inline(event_data);
                task::spawn(async move {
                    client.send_message(&message).await?;
                    Ok(())
                })
            })
            .collect();
        tasks
    }

    fn opsgenie_send_message_tasks(
        &self,
        instance: &OpsGenieInstance,
        event_for: &OpsGenieEvent,
        events_data: &[Value],
    ) -> SendMessage {
        let tasks: Vec<_> = events_data
            .iter()
            .filter(|event_data| {
                if let Some(expression) = &event_for.filter_expression {
                    let result = filter_by_expression(expression, event_data);

                    return result.unwrap_or_else(|e| {
                        tracing::error!("Error evaluating filter expression: {}", e);
                        false
                    });
                }
                if let Some(conditions) = &event_for.conditions {
                    return filter_event_data_by_conditions(event_data, conditions);
                }
                true
            })
            .map(|event_data| {
                let client = Arc::clone(&instance.client);
                let message = Template::new(event_for.template_inline.clone())
                    .parse_template_inline(event_data);
                task::spawn(async move {
                    client.send_message(&message).await?;
                    Ok(())
                })
            })
            .collect();
        tasks
    }

    /// Spawns the sends of one event for every chat that listens to it. A chat can
    /// list the same event more than once, each time with its own conditions and
    /// template, so every matching entry is used and not only the first one.
    fn message_tasks(
        &self,
        event_message: &EventMessage,
        data_array: &[Value],
    ) -> Vec<SendMessage> {
        let mut messages: Vec<SendMessage> = Vec::new();

        #[cfg(feature = "telegram")]
        if let Some(telegram) = &self.telegram {
            for instance in telegram {
                if instance.config.networks.contains(&event_message.network) {
                    for telegram_event in instance
                        .config
                        .messages
                        .iter()
                        .filter(|e| e.event_name == event_message.event_name)
                    {
                        let message =
                            self.telegram_send_message_tasks(instance, telegram_event, data_array);
                        messages.push(message);
                    }
                }
            }
        }

        #[cfg(feature = "discord")]
        if let Some(discord) = &self.discord {
            for instance in discord {
                if instance.config.networks.contains(&event_message.network) {
                    for discord_event in instance
                        .config
                        .messages
                        .iter()
                        .filter(|e| e.event_name == event_message.event_name)
                    {
                        let message =
                            self.discord_send_message_tasks(instance, discord_event, data_array);
                        messages.push(message);
                    }
                }
            }
        }

        if let Some(slack) = &self.slack {
            for instance in slack {
                if instance.config.networks.contains(&event_message.network) {
                    for slack_event in instance
                        .config
                        .messages
                        .iter()
                        .filter(|e| e.event_name == event_message.event_name)
                    {
                        let message =
                            self.slack_send_message_tasks(instance, slack_event, data_array);
                        messages.push(message);
                    }
                }
            }
        }

        if let Some(twilio) = &self.twilio {
            for instance in twilio {
                if instance.config.networks.contains(&event_message.network) {
                    for twilio_event in instance
                        .config
                        .messages
                        .iter()
                        .filter(|e| e.event_name == event_message.event_name)
                    {
                        let message =
                            self.twilio_send_message_tasks(instance, twilio_event, data_array);
                        messages.push(message);
                    }
                }
            }
        }

        if let Some(pagerduty) = &self.pagerduty {
            for instance in pagerduty {
                if instance.config.networks.contains(&event_message.network) {
                    for pagerduty_event in instance
                        .config
                        .messages
                        .iter()
                        .filter(|e| e.event_name == event_message.event_name)
                    {
                        let message = self.pagerduty_send_message_tasks(
                            instance,
                            pagerduty_event,
                            data_array,
                        );
                        messages.push(message);
                    }
                }
            }
        }

        if let Some(opsgenie) = &self.opsgenie {
            for instance in opsgenie {
                if instance.config.networks.contains(&event_message.network) {
                    for opsgenie_event in instance
                        .config
                        .messages
                        .iter()
                        .filter(|e| e.event_name == event_message.event_name)
                    {
                        let message =
                            self.opsgenie_send_message_tasks(instance, opsgenie_event, data_array);
                        messages.push(message);
                    }
                }
            }
        }

        messages
    }

    #[allow(clippy::result_large_err, reason = "preserve existing error API")]
    pub async fn send_message(
        &self,
        event_message: &EventMessage,
        index_event_in_order: bool,
        from_block: &U64,
        to_block: &U64,
    ) -> Result<usize, ChatError> {
        if !self.has_any_chat() || !self.is_in_block_range_to_send(from_block, to_block) {
            return Ok(0);
        }

        // will always have something even if the event has no parameters due to the tx_information
        if let Value::Array(data_array) = &event_message.event_data {
            let messages = self.message_tasks(event_message, data_array);
            let mut messages_sent = 0;

            if index_event_in_order {
                for message in messages {
                    for publish in message {
                        match publish.await {
                            Ok(Ok(_)) => messages_sent += 1,
                            Ok(Err(e)) => return Err(e),
                            Err(e) => return Err(ChatError::JoinError(e)),
                        }
                    }
                }
            } else {
                let tasks: Vec<_> = messages.into_iter().flatten().collect();
                let results = join_all(tasks).await;
                for result in results {
                    match result {
                        Ok(Ok(_)) => messages_sent += 1,
                        Ok(Err(e)) => return Err(e),
                        Err(e) => return Err(ChatError::JoinError(e)),
                    }
                }
            }

            Ok(messages_sent)
        } else {
            unreachable!("Event data should be an array");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy::primitives::B256;
    use serde_json::json;

    /// Two alerts for the same event in one chat, each with its own condition.
    fn messages() -> Value {
        json!([
            {
                "event_name": "Transfer",
                "filter_expression": "value >= 1000",
                "template_inline": "large {{value}}"
            },
            {
                "event_name": "Transfer",
                "filter_expression": "from == '0xaa'",
                "template_inline": "from 0xaa {{value}}"
            },
            { "event_name": "Approval", "template_inline": "approval" }
        ])
    }

    /// Number of messages `config` sends for one `Transfer`. The spawned sends are
    /// aborted before the single threaded test runtime can poll them, so nothing
    /// reaches the network.
    async fn count_messages(config: Value, event: Value) -> usize {
        let chat = ChatClients::new(serde_json::from_value(config).unwrap()).await;
        let event_message = EventMessage {
            event_name: "Transfer".to_string(),
            event_data: Value::Array(vec![event]),
            event_signature_hash: B256::ZERO,
            network: "ethereum".to_string(),
            block_number: 100,
        };

        let tasks: Vec<_> = chat
            .message_tasks(&event_message, event_message.event_data.as_array().unwrap())
            .into_iter()
            .flatten()
            .collect();
        tasks.iter().for_each(|task| task.abort());
        tasks.len()
    }

    async fn assert_every_matching_message_is_sent(config: Value) {
        let both = json!({ "from": "0xaa", "value": "5000" });
        let only_first = json!({ "from": "0xbb", "value": "5000" });
        let only_second = json!({ "from": "0xaa", "value": "1" });
        let none = json!({ "from": "0xbb", "value": "1" });

        assert_eq!(count_messages(config.clone(), both).await, 2);
        assert_eq!(count_messages(config.clone(), only_first).await, 1);
        assert_eq!(count_messages(config.clone(), only_second).await, 1);
        assert_eq!(count_messages(config, none).await, 0);
    }

    #[cfg(feature = "telegram")]
    #[tokio::test]
    async fn telegram_sends_every_message_of_the_same_event() {
        assert_every_matching_message_is_sent(json!({ "telegram": [{
            "bot_token": "token", "chat_id": 1, "networks": ["ethereum"], "messages": messages()
        }] }))
        .await;
    }

    #[cfg(feature = "discord")]
    #[tokio::test]
    async fn discord_sends_every_message_of_the_same_event() {
        assert_every_matching_message_is_sent(json!({ "discord": [{
            "bot_token": "token", "channel_id": 1, "networks": ["ethereum"], "messages": messages()
        }] }))
        .await;
    }

    #[tokio::test]
    async fn slack_sends_every_message_of_the_same_event() {
        assert_every_matching_message_is_sent(json!({ "slack": [{
            "bot_token": "token", "channel": "alerts", "networks": ["ethereum"],
            "messages": messages()
        }] }))
        .await;
    }

    #[tokio::test]
    async fn twilio_sends_every_message_of_the_same_event() {
        assert_every_matching_message_is_sent(json!({ "twilio": [{
            "account_sid": "sid", "auth_token": "token", "from_number": "+1", "to_number": "+2",
            "networks": ["ethereum"], "messages": messages()
        }] }))
        .await;
    }

    #[tokio::test]
    async fn pagerduty_sends_every_message_of_the_same_event() {
        assert_every_matching_message_is_sent(json!({ "pagerduty": [{
            "routing_key": "key", "severity": "info", "networks": ["ethereum"],
            "messages": messages()
        }] }))
        .await;
    }

    #[tokio::test]
    async fn opsgenie_sends_every_message_of_the_same_event() {
        assert_every_matching_message_is_sent(json!({ "opsgenie": [{
            "api_key": "key", "priority": "P5", "networks": ["ethereum"],
            "messages": messages()
        }] }))
        .await;
    }
}
