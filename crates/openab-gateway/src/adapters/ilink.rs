use crate::schema::*;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{broadcast, RwLock};
use tracing::{error, info, warn};

// --- Config ---

#[derive(Debug, Clone)]
pub struct ILinkConfig {
    pub allow_all_users: Option<bool>,
    pub allowed_users: Option<Vec<String>>,
}

impl ILinkConfig {
    pub fn from_env() -> Option<Self> {
        let allow_all_users = std::env::var("ILINK_ALLOW_ALL_USERS")
            .ok()
            .map(|v| v == "true" || v == "1");

        let allowed_users = std::env::var("ILINK_ALLOWED_USERS")
            .ok()
            .map(|v| v.split(',').map(|s| s.trim().to_string()).collect());

        Some(Self {
            allow_all_users,
            allowed_users,
        })
    }
}

// --- API Types ---

#[derive(Debug, Serialize, Deserialize)]
pub struct BaseInfo {
    pub channel_version: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct GetBotQRCodeRequest {
    pub bot_type: String,
    pub base_info: BaseInfo,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct GetBotQRCodeResponse {
    pub ret: i32,
    pub qrcode: Option<String>,
    pub qrcode_img_content: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct GetQRCodeStatusRequest {
    pub qrcode: String,
    pub base_info: BaseInfo,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct GetQRCodeStatusResponse {
    pub ret: i32,
    pub errcode: Option<i32>,
    pub errmsg: Option<String>,
    pub status: Option<String>,
    pub bot_token: Option<String>,
    pub ilink_bot_id: Option<String>,
    pub ilink_user_id: Option<String>,
    pub baseurl: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct GetUpdatesRequest {
    pub sync_buf: Option<String>,
    pub get_updates_buf: Option<String>,
    pub base_info: BaseInfo,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ILinkMessage {
    pub seq: i64,
    pub message_id: i64,
    pub from_user_id: String,
    pub to_user_id: String,
    pub client_id: String,
    pub create_time_ms: i64,
    pub message_type: i32,
    pub message_state: i32,
    pub item_list: Vec<MessageItem>,
    pub context_token: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct MessageItem {
    #[serde(rename = "type")]
    pub item_type: i32,
    pub text_item: Option<TextItem>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct TextItem {
    pub text: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct GetUpdatesResponse {
    pub ret: i32,
    pub errcode: Option<i32>,
    pub errmsg: Option<String>,
    pub msgs: Option<Vec<ILinkMessage>>,
    pub get_updates_buf: Option<String>,
    pub longpolling_timeout_ms: Option<i32>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SendMessageRequest {
    pub msg: ILinkMessage,
    pub base_info: BaseInfo,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SendMessageResponse {
    pub ret: i32,
    pub errcode: Option<i32>,
    pub errmsg: Option<String>,
}

// --- Adapter ---

pub struct ILinkAdapter {
    pub config: ILinkConfig,
    pub client: reqwest::Client,
    pub context_tokens: Arc<RwLock<HashMap<String, String>>>,
    pub bot_token: Arc<RwLock<Option<String>>>,
}

impl ILinkAdapter {
    pub fn new(config: ILinkConfig) -> Self {
        Self {
            config,
            client: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(45))
                .build()
                .unwrap(),
            context_tokens: Arc::new(RwLock::new(HashMap::new())),
            bot_token: Arc::new(RwLock::new(std::env::var("ILINK_BOT_TOKEN").ok())),
        }
    }

    fn build_base_info() -> BaseInfo {
        BaseInfo {
            channel_version: "1.0.0".to_string(),
        }
    }

    pub async fn start_polling(self: Arc<Self>, event_tx: broadcast::Sender<String>) {
        info!("ilink: starting adapter");

        let token_exists = self.bot_token.read().await.is_some();
        if !token_exists {
            if let Err(e) = self.login_flow().await {
                error!(error = %e, "ilink: login flow failed");
                return;
            }
        }

        self.poll_updates(event_tx).await;
    }

    async fn login_flow(&self) -> anyhow::Result<()> {
        info!("ilink: getting bot qrcode");
        let _req = GetBotQRCodeRequest {
            bot_type: "3".to_string(),
            base_info: Self::build_base_info(),
        };

        let resp: GetBotQRCodeResponse = self
            .client
            .get("https://ilinkai.weixin.qq.com/ilink/bot/get_bot_qrcode?bot_type=3")
            .header("Content-Type", "application/json")
            .header("AuthorizationType", "ilink_bot_token")
            .send()
            .await?
            .json()
            .await?;

        if resp.ret != 0 {
            anyhow::bail!("get_bot_qrcode failed with ret {}", resp.ret);
        }

        let qrcode = resp
            .qrcode
            .ok_or_else(|| anyhow::anyhow!("missing qrcode"))?;
        let img_content = resp
            .qrcode_img_content
            .ok_or_else(|| anyhow::anyhow!("missing qrcode img content"))?;

        println!("============================================================");
        println!("Please scan the WeChat iLink bot QR code to login");
        println!(
            "You can decode this base64 string to an image: data:image/png;base64,{}",
            img_content
        );
        println!("Or access via URL if possible: {}", qrcode);
        println!("============================================================");

        // Poll for scan status
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;

            let _status_req = GetQRCodeStatusRequest {
                qrcode: qrcode.clone(),
                base_info: Self::build_base_info(),
            };

            let status_url = format!(
                "https://ilinkai.weixin.qq.com/ilink/bot/get_qrcode_status?qrcode={}",
                qrcode
            );

            let status_resp: GetQRCodeStatusResponse = match self
                .client
                .get(&status_url)
                .header("Content-Type", "application/json")
                .header("AuthorizationType", "ilink_bot_token")
                .header("iLink-App-ClientVersion", "1")
                .send()
                .await
            {
                Ok(r) => match r.json().await {
                    Ok(json) => json,
                    Err(e) => {
                        warn!("Failed to parse status JSON: {}", e);
                        continue;
                    }
                },
                Err(e) => {
                    warn!("Failed to fetch status: {}", e);
                    continue;
                }
            };

            if let Some(status) = status_resp.status {
                match status.as_str() {
                    "confirmed" => {
                        if let Some(token) = status_resp.bot_token {
                            info!("ilink: login successful");
                            *self.bot_token.write().await = Some(token);
                            break;
                        }
                    }
                    "expired" => {
                        anyhow::bail!("QR code expired, please restart");
                    }
                    "scaned" => {
                        info!("ilink: QR code scanned, waiting for confirmation");
                    }
                    _ => {
                        // "wait"
                    }
                }
            }
        }

        Ok(())
    }

    async fn poll_updates(self: Arc<Self>, event_tx: broadcast::Sender<String>) {
        info!("ilink: starting getupdates long polling");

        let sync_buf: Option<String> = None;
        let mut get_updates_buf: Option<String> = None;

        loop {
            let bot_token = {
                let token = self.bot_token.read().await;
                if let Some(t) = token.as_ref() {
                    t.clone()
                } else {
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    continue;
                }
            };

            let req = GetUpdatesRequest {
                sync_buf: sync_buf.clone(),
                get_updates_buf: get_updates_buf.clone(),
                base_info: Self::build_base_info(),
            };

            let req_body = match serde_json::to_string(&req) {
                Ok(b) => b,
                Err(e) => {
                    error!("ilink: failed to serialize request: {}", e);
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    continue;
                }
            };

            let resp = match self
                .client
                .post("https://ilinkai.weixin.qq.com/ilink/bot/getupdates")
                .header("Content-Type", "application/json")
                .header("AuthorizationType", "ilink_bot_token")
                .header("Authorization", format!("Bearer {}", bot_token))
                .body(req_body)
                .send()
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    warn!("ilink: long poll network error: {}", e);
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    continue;
                }
            };

            if resp.status().is_client_error() || resp.status().is_server_error() {
                warn!("ilink: long poll HTTP error: {}", resp.status());
                if resp.status() == 401 || resp.status() == 403 {
                    error!("ilink: token unauthorized, invalidating token");
                    *self.bot_token.write().await = None;
                }
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                continue;
            }

            let resp_json: GetUpdatesResponse = match resp.json().await {
                Ok(j) => j,
                Err(e) => {
                    warn!("ilink: failed to parse response: {}", e);
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    continue;
                }
            };

            if resp_json.ret != 0 {
                warn!(
                    "ilink: getupdates returned ret {} errcode {:?} errmsg {:?}",
                    resp_json.ret, resp_json.errcode, resp_json.errmsg
                );
                if resp_json.errcode == Some(-14) {
                    error!("ilink: SessionExpiredErrCode (-14), invalidating token");
                    *self.bot_token.write().await = None;
                }
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                continue;
            }

            if let Some(buf) = resp_json.get_updates_buf {
                get_updates_buf = Some(buf);
            }

            if let Some(msgs) = resp_json.msgs {
                for msg in msgs {
                    self.process_message(msg, &event_tx).await;
                }
            }
        }
    }

    async fn process_message(&self, msg: ILinkMessage, event_tx: &broadcast::Sender<String>) {
        if msg.message_type != 1 {
            // MessageTypeUser
            return;
        }

        let text = msg
            .item_list
            .iter()
            .find(|item| item.item_type == 1) // MessageItemTypeText
            .and_then(|item| item.text_item.as_ref())
            .map(|text_item| text_item.text.clone())
            .unwrap_or_default();

        if text.is_empty() {
            info!("ilink: ignoring empty or non-text message");
            return;
        }

        info!(from = %msg.from_user_id, "ilink: received message");

        self.context_tokens
            .write()
            .await
            .insert(msg.from_user_id.clone(), msg.context_token.clone());

        let channel_id = format!("ilink:{}", msg.from_user_id);

        let event = GatewayEvent {
            schema: "openab.gateway.event.v1".to_string(),
            event_id: msg.message_id.to_string(),
            timestamp: chrono::Utc::now().to_rfc3339(),
            platform: "ilink".to_string(),
            event_type: "message".to_string(),
            channel: ChannelInfo {
                id: channel_id.clone(),
                channel_type: "dm".to_string(),
                thread_id: None,
            },
            sender: SenderInfo {
                id: msg.from_user_id.clone(),
                name: "User".to_string(),
                display_name: "User".to_string(),
                is_bot: false,
            },
            content: Content {
                content_type: "text".to_string(),
                text,
                attachments: vec![],
            },
            mentions: vec![],
            message_id: msg.message_id.to_string(),
        };

        if let Ok(json) = serde_json::to_string(&event) {
            let _ = event_tx.send(json);
        }
    }

    pub async fn handle_reply(&self, reply: &GatewayReply, _event_tx: &broadcast::Sender<String>) {
        if let Some(cmd) = reply.command.as_deref() {
            info!(command = cmd, "ilink: ignoring unsupported command");
            return;
        }

        let user_id = if reply.channel.id.starts_with("ilink:") {
            reply.channel.id.trim_start_matches("ilink:").to_string()
        } else {
            reply.channel.id.clone()
        };

        let context_token = {
            let tokens = self.context_tokens.read().await;
            match tokens.get(&user_id) {
                Some(t) => t.clone(),
                None => {
                    error!(user_id = %user_id, "ilink: no context_token found for user, cannot send message");
                    return;
                }
            }
        };

        let bot_token = {
            let token = self.bot_token.read().await;
            match token.as_ref() {
                Some(t) => t.clone(),
                None => {
                    error!("ilink: not logged in (no bot_token)");
                    return;
                }
            }
        };

        let req = SendMessageRequest {
            msg: ILinkMessage {
                seq: 0,
                message_id: 0,
                from_user_id: "".to_string(),
                to_user_id: user_id.clone(),
                client_id: format!("openab-{}", chrono::Utc::now().timestamp_millis()),
                create_time_ms: 0,
                message_type: 2,  // MessageTypeBot
                message_state: 2, // MessageStateFinish
                item_list: vec![MessageItem {
                    item_type: 1, // MessageItemTypeText
                    text_item: Some(TextItem {
                        text: reply.content.text.clone(),
                    }),
                }],
                context_token,
            },
            base_info: Self::build_base_info(),
        };

        let req_body = match serde_json::to_string(&req) {
            Ok(b) => b,
            Err(e) => {
                error!("ilink: failed to serialize sendmessage request: {}", e);
                return;
            }
        };

        let resp = match self
            .client
            .post("https://ilinkai.weixin.qq.com/ilink/bot/sendmessage")
            .header("Content-Type", "application/json")
            .header("AuthorizationType", "ilink_bot_token")
            .header("Authorization", format!("Bearer {}", bot_token))
            .body(req_body)
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                warn!("ilink: send message network error: {}", e);
                return;
            }
        };

        if resp.status().is_client_error() || resp.status().is_server_error() {
            warn!("ilink: send message HTTP error: {}", resp.status());
            return;
        }

        let resp_json: SendMessageResponse = match resp.json().await {
            Ok(j) => j,
            Err(e) => {
                warn!("ilink: failed to parse sendmessage response: {}", e);
                return;
            }
        };

        if resp_json.ret != 0 {
            warn!(
                "ilink: sendmessage returned ret {} errcode {:?} errmsg {:?}",
                resp_json.ret, resp_json.errcode, resp_json.errmsg
            );
        } else {
            info!("ilink: reply sent successfully");
        }
    }
}
