use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use futures_util::{SinkExt, StreamExt};
use regex::Regex;
use reqwest::header;
use serde::Deserialize;
use tokio::time::{sleep, interval, Duration as TokioDuration};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, Message},
};

use crate::types::CommentRecord;
use crate::xml_writer::CommentWriter;

const USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36";
const SERVICE_NAME: &str = "mirrativ";

pub struct MirrativClient {
    client: reqwest::Client,
    cookie: Option<String>,
    re_live: Regex,
    re_user: Regex,
    re_live_id: Regex,
}

impl MirrativClient {
    pub fn new(cookie: Option<String>) -> Result<Self> {
        let mut default_headers = header::HeaderMap::new();
        if let Some(c) = &cookie {
            let val = header::HeaderValue::from_str(c)?;
            default_headers.insert(header::COOKIE, val);
        }
        let client = reqwest::Client::builder()
            .user_agent(USER_AGENT)
            .default_headers(default_headers)
            .timeout(Duration::from_secs(20))
            .build()?;

        Ok(MirrativClient {
            client,
            cookie,
            re_live: Regex::new(r"mirrativ\.com/(?:live|broadcast)/([A-Za-z0-9_-]+)")?,
            re_user: Regex::new(r"mirrativ\.com/user/(\d+)")?,
            re_live_id: Regex::new(r"^[A-Za-z0-9_-]+$")?,
        })
    }

    pub async fn resolve_live_id(&self, input: &str) -> Result<String> {
        if let Some(id) = self.extract_live_id(input) {
            return Ok(id);
        }
        if let Some(user_id) = self.extract_user_id(input) {
            let profile = self.get_user_profile(&user_id).await?;
            if let Some(onlive) = profile.onlive {
                if let Some(live_id) = onlive.live_id {
                    return Ok(live_id);
                }
            }
            return Err(anyhow!(
                "user {} is not live or live_id could not be resolved",
                user_id
            ));
        }
        Err(anyhow!("could not resolve live_id from input: {}", input))
    }

    pub async fn fetch_initial_comments(&self, live_id: &str) -> Result<Vec<CommentRecord>> {
        let url = format!(
            "https://www.mirrativ.com/api/live/live_comments?live_id={}",
            live_id
        );
        let resp = self
            .client
            .get(url)
            .send()
            .await
            .context("request live_comments failed")?
            .error_for_status()
            .context("live_comments returned error")?;
        let data: LiveCommentsResponse = resp.json().await.context("parse live_comments failed")?;
        let mut out = Vec::new();
        for c in data.comments {
            let ts = parse_i64(&c.created_at).unwrap_or_else(current_ts);
            out.push(CommentRecord {
                body: c.comment.unwrap_or_default(),
                handle: c.user_name.unwrap_or_default(),
                unix_time: ts,
                service: SERVICE_NAME.to_string(),
            });
        }
        // API returns desc; reverse to append oldest first
        out.reverse();
        Ok(out)
    }

    pub async fn get_live_info(&self, live_id: &str) -> Result<LiveInfo> {
        let url = format!("https://www.mirrativ.com/api/live/live?live_id={}", live_id);
        let resp = self
            .client
            .get(url)
            .send()
            .await
            .context("request live info failed")?
            .error_for_status()
            .context("live info returned error")?;
        let data: LiveInfo = resp.json().await.context("parse live info failed")?;
        Ok(data)
    }

    pub async fn get_live_polling_info(&self, live_id: &str) -> Result<LivePollingInfo> {
        let url = format!(
            "https://www.mirrativ.com/api/live/live_polling?live_id={}",
            live_id
        );
        let resp = self
            .client
            .get(url)
            .send()
            .await
            .context("request live_polling failed")?
            .error_for_status()
            .context("live_polling returned error")?;
        let data: LivePollingInfo =
            resp.json().await.context("parse live_polling failed")?;
        Ok(data)
    }

    pub async fn stream_live_comments(
        &self,
        live_id: &str,
        include_join: bool,
        writer: &CommentWriter,
        bouyomi: Option<&crate::bouyomi::BouyomiClient>,
        bouyomi_with_handle: bool,
    ) -> Result<()> {
        // reconnect loop
        loop {
            // refresh ws key every connect attempt
            let mut ws_key = self.get_live_info(live_id).await.ok().and_then(|li| li.websocket_key());
            if ws_key.is_none() {
                if let Ok(polling) = self.get_live_polling_info(live_id).await {
                    ws_key = polling.websocket_key();
                    if ws_key.is_some() {
                        eprintln!("websocket key fetched from live_polling endpoint");
                    }
                }
            }
            let ws_key = ws_key
                .or_else(|| {
                    eprintln!(
                        "live info did not contain websocket key; fallback to live_id as key: {}",
                        live_id
                    );
                    Some(live_id.to_string())
                })
                .ok_or_else(|| anyhow!("live info did not contain websocket key"))?;

            let mut request = "wss://online.mirrativ.com/".into_client_request()?;
            {
                let headers = request.headers_mut();
                headers.insert("Origin", "https://www.mirrativ.com".parse()?);
                headers.insert("User-Agent", USER_AGENT.parse()?);
                headers.insert("Host", "online.mirrativ.com".parse()?);
                if let Some(cookie) = &self.cookie {
                    headers.insert("Cookie", cookie.parse()?);
                }
            }

            match connect_async(request).await {
                Ok((mut ws, _)) => {
                    let mut ping_interval = interval(TokioDuration::from_secs(30));

                    if let Err(e) = ws.send(Message::Text(format!("SUB\t{}", ws_key))).await {
                        eprintln!("websocket send SUB failed: {e}");
                        sleep(TokioDuration::from_secs(2)).await;
                        continue;
                    }

                    loop {
                        tokio::select! {
                            _ = ping_interval.tick() => {
                                if let Err(e) = ws.send(Message::Ping(vec![])).await {
                                    eprintln!("websocket ping failed: {e}");
                                    break;
                                }
                            }
                            msg = ws.next() => {
                                match msg {
                                    Some(Ok(Message::Text(text))) => {
                                        if let Some(json) = extract_payload(&text) {
                                            if let Some(rec) = parse_realtime_message(json, include_join) {
                                                if let Err(e) = writer.append(&rec).await {
                                                    eprintln!("failed to write comment: {e}");
                                                } else {
                                                    println!("{}: {}", rec.handle, rec.body);
                                                }
                                                if let Some(b) = bouyomi {
                                                    let speech = if bouyomi_with_handle && !rec.handle.is_empty() {
                                                        format!("{} {}", rec.handle, rec.body)
                                                    } else {
                                                        rec.body.clone()
                                                    };
                                                    if let Err(e) = b.talk(&speech).await {
                                                        eprintln!("BouyomiChan send failed: {e}");
                                                    }
                                                }
                                            }
                                        }
                                    }
                                    Some(Ok(Message::Close(frame))) => {
                                        if let Some(f) = frame {
                                            eprintln!("websocket closed: {:?} {:?}", f.code, f.reason);
                                        }
                                        break;
                                    }
                                    Some(Ok(_)) => {}
                                    Some(Err(e)) => {
                                        eprintln!("websocket error: {e}");
                                        break;
                                    }
                                    None => {
                                        eprintln!("websocket stream ended");
                                        break;
                                    }
                                }
                            }
                        }
                    } // end inner loop
                }
                Err(e) => {
                    let msg = e.to_string();
                    if msg.contains("close_notify") || msg.contains("UnexpectedEof") {
                        eprintln!("websocket TLS EOF/close_notify; retrying in 2s: {msg}");
                        sleep(TokioDuration::from_secs(2)).await;
                        continue;
                    } else {
                        return Err(anyhow!("websocket connect failed: {e}"));
                    }
                }
            }
            // reconnect on loop
            eprintln!("websocket disconnected; reconnecting in 2s");
            sleep(TokioDuration::from_secs(2)).await;
        }
    }

    fn extract_live_id(&self, input: &str) -> Option<String> {
        if let Some(caps) = self.re_live.captures(input) {
            return Some(caps[1].to_string());
        }
        if self.re_live_id.is_match(input) {
            return Some(input.to_string());
        }
        None
    }

    fn extract_user_id(&self, input: &str) -> Option<String> {
        if let Some(caps) = self.re_user.captures(input) {
            return Some(caps[1].to_string());
        }
        if input.chars().all(|c| c.is_ascii_digit()) {
            return Some(input.to_string());
        }
        None
    }

    async fn get_user_profile(&self, user_id: &str) -> Result<UserProfile> {
        let url = format!(
            "https://www.mirrativ.com/api/user/profile?user_id={}",
            user_id
        );
        let resp = self
            .client
            .get(url)
            .send()
            .await
            .context("request user profile failed")?
            .error_for_status()
            .context("user profile returned error")?;
        let data: UserProfile = resp.json().await.context("parse user profile failed")?;
        Ok(data)
    }
}

fn extract_payload(raw: &str) -> Option<&str> {
    let parts: Vec<&str> = raw.split('\t').collect();
    if parts.get(0) == Some(&"MSG") && parts.len() >= 3 {
        return Some(parts[2]);
    }
    // fallback: treat entire message as JSON
    if raw.starts_with('{') {
        return Some(raw);
    }
    None
}

fn parse_realtime_message(json: &str, include_join: bool) -> Option<CommentRecord> {
    let v: serde_json::Value = serde_json::from_str(json).ok()?;
    let t = v.get("t").and_then(|v| v.as_i64()).unwrap_or_default();
    match t {
        1 => {
            let body = v
                .get("cm")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string();
            let handle = v
                .get("ac")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string();
            let ts = v
                .get("created_at")
                .and_then(|v| to_i64(v))
                .unwrap_or_else(current_ts);
            Some(CommentRecord {
                body,
                handle,
                unix_time: ts,
                service: SERVICE_NAME.to_string(),
            })
        }
        3 if include_join => {
            let name = v
                .get("ac")
                .and_then(|v| v.as_str())
                .unwrap_or("anonymous")
                .to_string();
            let ts = v
                .get("created_at")
                .and_then(|v| to_i64(v))
                .unwrap_or_else(current_ts);
            Some(CommentRecord {
                body: format!("{}が入室しました", name),
                handle: name,
                unix_time: ts,
                service: SERVICE_NAME.to_string(),
            })
        }
        _ => None,
    }
}

fn to_i64(v: &serde_json::Value) -> Option<i64> {
    match v {
        serde_json::Value::Number(n) => n.as_i64(),
        serde_json::Value::String(s) => parse_i64(s),
        _ => None,
    }
}

fn parse_i64(s: &str) -> Option<i64> {
    s.parse::<i64>().ok()
}

fn current_ts() -> i64 {
    chrono::Utc::now().timestamp()
}

#[derive(Debug, Deserialize)]
struct LiveCommentsResponse {
    comments: Vec<LiveCommentDto>,
}

#[derive(Debug, Deserialize)]
struct LiveCommentDto {
    #[serde(rename = "comment")]
    comment: Option<String>,
    #[serde(rename = "created_at")]
    created_at: String,
    #[serde(rename = "user_name")]
    user_name: Option<String>,
}

#[derive(Debug, Deserialize)]
struct UserProfile {
    onlive: Option<OnLive>,
}

#[derive(Debug, Deserialize)]
struct OnLive {
    live_id: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct LiveInfo {
    #[serde(rename = "bcsvr_key")]
    bcsvr_key: Option<String>,
    #[serde(rename = "broadcast_key")]
    broadcast_key: Option<String>,
}

impl LiveInfo {
    pub fn websocket_key(&self) -> Option<String> {
        self.bcsvr_key
            .clone()
            .or_else(|| self.broadcast_key.clone())
    }
}

#[derive(Debug, Deserialize)]
pub struct LivePollingInfo {
    #[serde(rename = "bcsvr_key")]
    bcsvr_key: Option<String>,
    #[serde(rename = "broadcast_key")]
    broadcast_key: Option<String>,
}

impl LivePollingInfo {
    pub fn websocket_key(&self) -> Option<String> {
        self.bcsvr_key
            .clone()
            .or_else(|| self.broadcast_key.clone())
    }
}
