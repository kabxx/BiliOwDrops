use std::{
    collections::{BTreeMap, HashMap},
    time::Duration,
};

use anyhow::{bail, Context};
use chrono::{Datelike, FixedOffset, NaiveDate, Utc};
use md5::{Digest as Md5Digest, Md5};
use reqwest::{header, Method};
use serde_json::{json, Map, Value};
use tokio_util::sync::CancellationToken;

use crate::{
    domain::{BiliApi, Cookie, LiveRoomInfo, TaskProgress, TraceState},
    tasks::{parse_task_progress_with_allowed_by_task, TaskScope},
    watch_protocol::{build_x25kn_signature, strict_secret_rules, X25knSignaturePayload},
};

pub const BILIBILI_USER_AGENT: &str =
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36 Edg/131.0.0.0";

const WBI_MIXIN_KEY_TABLE: [usize; 64] = [
    46, 47, 18, 2, 53, 8, 23, 32, 15, 50, 10, 31, 58, 3, 45, 35, 27, 43, 5, 49, 33, 9, 42, 19, 29,
    28, 14, 39, 12, 38, 41, 13, 37, 48, 7, 16, 24, 55, 40, 61, 26, 17, 0, 1, 60, 51, 30, 4, 22, 25,
    54, 21, 56, 59, 6, 63, 57, 62, 11, 36, 20, 34, 44, 52,
];

const NAV: &str = "https://api.bilibili.com/x/web-interface/nav";
const TASK: &str = "https://api.bilibili.com/x/task/totalv2";
const MISSION: &str = "https://api.bilibili.com/x/activity_components/mission/info";
const RECEIVE: &str = "https://api.bilibili.com/x/activity_components/mission/receive";
const ROOM_BASE: &str = "https://api.live.bilibili.com/xlive/web-room/v1/index/getRoomBaseInfo";
const LIVE_ROOM_PAGE: &str = "https://live.bilibili.com/";
const ROOM_ENTRY: &str = "https://api.live.bilibili.com/xlive/web-room/v1/index/roomEntryAction";
const TRACE_ENTER: &str = "https://live-trace.bilibili.com/xlive/data-interface/v1/x25Kn/E";
const TRACE_HEARTBEAT: &str = "https://live-trace.bilibili.com/xlive/data-interface/v1/x25Kn/X";
const LIVE_TRACE_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RewardInfo {
    pub task_id: String,
    pub task_name: String,
    pub status: i32,
    pub message: String,
    pub activity_id: String,
    pub activity_name: String,
    pub reward_name: String,
}

#[derive(Clone)]
pub struct BiliClient {
    http: reqwest::Client,
    cookies: HashMap<String, String>,
    cookie_header: String,
    csrf: String,
    user_agent: String,
    wbi: std::sync::Arc<std::sync::Mutex<WbiState>>,
    wbi_refresh: std::sync::Arc<tokio::sync::Mutex<()>>,
    active_task_scopes: std::sync::Arc<std::sync::Mutex<HashMap<String, TaskScope>>>,
    endpoint_base: Option<String>,
}

#[derive(Clone, Debug, Default)]
struct WbiState {
    img_key: String,
    sub_key: String,
    generation: u64,
}

impl BiliClient {
    pub fn new(browser_cookies: &[Cookie], browser_user_agent: &str) -> anyhow::Result<Self> {
        let mut values = HashMap::new();
        for cookie in preferred_cookies(browser_cookies) {
            if !allowed_cookie_name(&cookie.name) {
                continue;
            }
            values.insert(cookie.name.clone(), cookie.value.clone());
        }
        for required in ["SESSDATA", "bili_jct", "DedeUserID"] {
            if values
                .get(required)
                .is_none_or(|value| value.trim().is_empty())
            {
                bail!("Bilibili cookie is missing {required}");
            }
        }
        if values
            .get("buvid3")
            .is_none_or(|value| value.trim().is_empty())
        {
            values.insert(
                "buvid3".into(),
                format!("{}infoc", uuid::Uuid::new_v4().simple()),
            );
        }
        Ok(Self::from_parts(
            reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(10))
                .timeout(Duration::from_secs(20))
                .pool_max_idle_per_host(64)
                .build()?,
            values,
            browser_user_agent,
            None,
        ))
    }

    pub fn from_discovery(discovery: &crate::domain::DiscoveryResult) -> anyhow::Result<Self> {
        Self::new(&discovery.cookies, &discovery.user_agent)
    }

    #[cfg(test)]
    pub fn for_test(http: reqwest::Client, cookies: HashMap<String, String>, base: &str) -> Self {
        Self::from_parts(
            http,
            cookies,
            "test-agent",
            Some(base.trim_end_matches('/').into()),
        )
    }

    fn from_parts(
        http: reqwest::Client,
        cookies: HashMap<String, String>,
        browser_user_agent: &str,
        endpoint_base: Option<String>,
    ) -> Self {
        let mut names: Vec<_> = cookies.keys().cloned().collect();
        names.sort();
        let cookie_header = names
            .into_iter()
            .filter_map(|name| cookies.get(&name).map(|value| format!("{name}={value}")))
            .collect::<Vec<_>>()
            .join("; ");
        Self {
            http,
            csrf: cookies.get("bili_jct").cloned().unwrap_or_default(),
            cookies,
            cookie_header,
            user_agent: if browser_user_agent.trim().is_empty() {
                BILIBILI_USER_AGENT.into()
            } else {
                browser_user_agent.into()
            },
            wbi: Default::default(),
            wbi_refresh: Default::default(),
            active_task_scopes: Default::default(),
            endpoint_base,
        }
    }

    pub async fn nav(&self, cancel: &CancellationToken) -> anyhow::Result<Value> {
        let payload = self
            .request_json(
                cancel,
                Method::GET,
                self.endpoint(NAV),
                &BTreeMap::new(),
                None,
                None,
                &BTreeMap::new(),
            )
            .await?;
        ensure_code(&payload, "Bilibili login check")?;
        let data = payload
            .get("data")
            .and_then(Value::as_object)
            .context("nav has no data")?;
        if data.get("isLogin").and_then(Value::as_bool) == Some(false) {
            bail!("Bilibili session is not logged in");
        }
        let image = data
            .get("wbi_img")
            .and_then(Value::as_object)
            .context("nav has no WBI image")?;
        let img_key = image_key(
            image
                .get("img_url")
                .and_then(Value::as_str)
                .unwrap_or_default(),
        );
        let sub_key = image_key(
            image
                .get("sub_url")
                .and_then(Value::as_str)
                .unwrap_or_default(),
        );
        if img_key.is_empty() || sub_key.is_empty() {
            bail!("Bilibili nav response did not contain WBI keys");
        }
        let mut wbi = self
            .wbi
            .lock()
            .map_err(|_| anyhow::anyhow!("WBI state poisoned"))?;
        wbi.img_key = img_key;
        wbi.sub_key = sub_key;
        wbi.generation += 1;
        Ok(payload)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn signed_request(
        &self,
        cancel: &CancellationToken,
        method: Method,
        endpoint: &str,
        params: &BTreeMap<String, String>,
        body: Option<Value>,
        form: Option<BTreeMap<String, String>>,
        headers: &BTreeMap<String, String>,
    ) -> anyhow::Result<Value> {
        for attempt in 0..2 {
            self.ensure_wbi(cancel).await?;
            let (signed, generation) = self.sign_wbi(params)?;
            let payload = self
                .request_json(
                    cancel,
                    method.clone(),
                    endpoint.to_string(),
                    &signed,
                    body.clone(),
                    form.clone(),
                    headers,
                )
                .await?;
            if payload_code(&payload) == "0"
                || attempt == 1
                || is_rate_limited(&payload)
                || !is_wbi_signature_error(&payload)
                || method != Method::GET
            {
                if method != Method::GET && is_wbi_signature_error(&payload) {
                    self.clear_wbi_if_generation(generation);
                }
                return Ok(payload);
            }
            self.clear_wbi_if_generation(generation);
        }
        bail!("unreachable signed request state")
    }

    async fn ensure_wbi(&self, cancel: &CancellationToken) -> anyhow::Result<()> {
        let _refresh = self.wbi_refresh.lock().await;
        let ready = self
            .wbi
            .lock()
            .map_err(|_| anyhow::anyhow!("WBI state poisoned"))
            .map(|wbi| !wbi.img_key.is_empty() && !wbi.sub_key.is_empty())?;
        if !ready {
            self.nav(cancel).await?;
        }
        Ok(())
    }

    fn sign_wbi(
        &self,
        params: &BTreeMap<String, String>,
    ) -> anyhow::Result<(BTreeMap<String, String>, u64)> {
        let wbi = self
            .wbi
            .lock()
            .map_err(|_| anyhow::anyhow!("WBI state poisoned"))?;
        let combined = format!("{}{}", wbi.img_key, wbi.sub_key);
        let mixin: String = WBI_MIXIN_KEY_TABLE
            .iter()
            .filter_map(|index| combined.as_bytes().get(*index).copied())
            .map(char::from)
            .take(32)
            .collect();
        let mut signed = params.clone();
        signed.insert("wts".into(), Utc::now().timestamp().to_string());
        let query = wbi_signing_query(&signed);
        signed.insert(
            "w_rid".into(),
            md5_hex(format!("{query}{mixin}").as_bytes()),
        );
        Ok((signed, wbi.generation))
    }

    fn clear_wbi_if_generation(&self, generation: u64) {
        if let Ok(mut wbi) = self.wbi.lock() {
            if wbi.generation == generation {
                wbi.img_key.clear();
                wbi.sub_key.clear();
            }
        }
    }

    pub async fn task_progress(
        &self,
        cancel: &CancellationToken,
        task_ids: &[String],
    ) -> anyhow::Result<Vec<TaskProgress>> {
        let ids = normalized_task_ids(task_ids);
        if ids.is_empty() {
            bail!("no task IDs were discovered");
        }
        let mut params = BTreeMap::new();
        params.insert("csrf".into(), self.csrf.clone());
        params.insert("task_ids".into(), ids.join(","));
        params.insert("web_location".into(), "0.0".into());
        let payload = self
            .signed_request(
                cancel,
                Method::GET,
                &self.endpoint(TASK),
                &params,
                None,
                None,
                &BTreeMap::new(),
            )
            .await?;
        ensure_code(&payload, "get task progress")?;
        let data_value = payload
            .get("data")
            .context("task progress data is not ready")?;
        let Some(data) = data_value.as_object() else {
            if data_value.is_null()
                || data_value
                    .as_array()
                    .map(|items| items.is_empty())
                    .unwrap_or(false)
            {
                return Ok(Vec::new());
            }
            bail!("task progress data is not ready");
        };
        let Some(task_list) = data.get("list").or_else(|| data.get("tasks")) else {
            // A successful response with no task list means the room currently
            // has no active drops. Transport and malformed-payload failures
            // still return an error and stay in the reading state.
            return Ok(Vec::new());
        };
        if task_list.is_null() {
            return Ok(Vec::new());
        }
        anyhow::ensure!(task_list.is_array(), "task progress list is not ready");
        let task_scopes_by_task = self
            .active_task_scopes
            .lock()
            .map_err(|_| anyhow::anyhow!("今天的掉宝节点读取状态不可用"))?
            .clone();
        let progress = parse_task_progress_with_allowed_by_task(&payload, &task_scopes_by_task);
        Ok(progress)
    }

    pub async fn discover_task_ids(
        &self,
        cancel: &CancellationToken,
        room_id: u64,
    ) -> anyhow::Result<Vec<String>> {
        anyhow::ensure!(room_id > 0, "直播间 ID 必须为正数");
        let html = self
            .request_text(cancel, format!("{LIVE_ROOM_PAGE}{room_id}"))
            .await?;
        let (task_ids, task_scopes_by_task) = extract_task_scope_from_page(&html)?;
        if let Ok(mut active) = self.active_task_scopes.lock() {
            *active = task_scopes_by_task;
        }
        Ok(task_ids)
    }

    pub async fn resolve_room(
        &self,
        cancel: &CancellationToken,
        requested_room_id: u64,
    ) -> anyhow::Result<LiveRoomInfo> {
        if requested_room_id == 0 {
            bail!("直播间 ID 必须为正数");
        }
        let mut params = BTreeMap::new();
        params.insert("room_ids".into(), requested_room_id.to_string());
        params.insert("req_biz".into(), "web_heartbeat".into());
        let mut headers = BTreeMap::new();
        headers.insert(
            "Referer".into(),
            format!("https://live.bilibili.com/{requested_room_id}"),
        );
        let payload = self
            .request_json(
                cancel,
                Method::GET,
                self.endpoint(ROOM_BASE),
                &params,
                None,
                None,
                &headers,
            )
            .await?;
        ensure_code(&payload, "获取直播间信息")?;
        let raw = payload
            .get("data")
            .and_then(|value| value.get("by_room_ids"));
        let room = find_room_base_info(raw, requested_room_id).context("直播间信息缺失")?;
        if room.room_id == 0 || room.ruid == 0 || room.parent_area_id == 0 || room.area_id == 0 {
            bail!("直播间信息不完整");
        }
        Ok(room)
    }

    pub async fn enter_room(
        &self,
        cancel: &CancellationToken,
        room: &LiveRoomInfo,
    ) -> anyhow::Result<()> {
        let mut params = BTreeMap::new();
        params.insert("csrf".into(), self.csrf.clone());
        let body = json!({"room_id": room.room_id, "platform": "pc"});
        let mut headers = BTreeMap::new();
        headers.insert(
            "Referer".into(),
            format!("https://live.bilibili.com/{}", room.room_id),
        );
        let payload = self
            .signed_request(
                cancel,
                Method::POST,
                &self.endpoint(ROOM_ENTRY),
                &params,
                Some(body),
                None,
                &headers,
            )
            .await?;
        ensure_code(&payload, "进入直播间")
    }

    pub async fn trace_enter(
        &self,
        cancel: &CancellationToken,
        room: &LiveRoomInfo,
        page_uuid: &str,
    ) -> anyhow::Result<TraceState> {
        let page_uuid = if page_uuid.is_empty() {
            uuid::Uuid::new_v4().to_string()
        } else {
            page_uuid.into()
        };
        let buvid = self.live_trace_buvid();
        let mut params = BTreeMap::new();
        params.insert(
            "id".into(),
            serde_json::to_string(&[room.parent_area_id, room.area_id, 0, room.room_id])?,
        );
        params.insert(
            "device".into(),
            serde_json::to_string(&[buvid, page_uuid.clone()])?,
        );
        params.insert("ruid".into(), room.ruid.to_string());
        params.insert("ts".into(), Utc::now().timestamp_millis().to_string());
        params.insert("is_patch".into(), "0".into());
        params.insert("heart_beat".into(), "[]".into());
        params.insert("ua".into(), self.user_agent.clone());
        params.insert("web_location".into(), "444.8".into());
        params.insert("csrf".into(), self.csrf.clone());
        let mut headers = BTreeMap::new();
        headers.insert(
            "Referer".into(),
            format!("https://live.bilibili.com/{}", room.room_id),
        );
        let payload = self
            .signed_request(
                cancel,
                Method::POST,
                &self.endpoint(TRACE_ENTER),
                &params,
                None,
                None,
                &headers,
            )
            .await?;
        ensure_code(&payload, "x25Kn/E")?;
        let data = payload
            .get("data")
            .and_then(Value::as_object)
            .context("x25Kn/E 没有 data")?;
        let heartbeat = strict_i64(data.get("heartbeat_interval"))
            .context("x25Kn/E 缺少 heartbeat_interval")?;
        let timestamp = strict_i64(data.get("timestamp")).context("x25Kn/E 缺少 timestamp")?;
        let secret_key = data
            .get("secret_key")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .trim()
            .to_string();
        let secret_rule = strict_secret_rules(data.get("secret_rule"))?;
        if heartbeat <= 0 || timestamp <= 0 || secret_key.is_empty() || secret_rule.is_empty() {
            bail!("x25Kn/E 返回的会话状态不完整");
        }
        Ok(TraceState {
            room: room.clone(),
            page_uuid,
            seq: 0,
            timestamp,
            heartbeat_interval: Duration::from_secs(heartbeat as u64),
            secret_key,
            secret_rule,
        })
    }

    pub async fn trace_heartbeat(
        &self,
        cancel: &CancellationToken,
        state: &TraceState,
    ) -> anyhow::Result<TraceState> {
        if state.secret_key.is_empty() || state.secret_rule.is_empty() || state.page_uuid.is_empty()
        {
            bail!("x25Kn 会话状态不完整");
        }
        let duration = if state.heartbeat_interval.is_zero() {
            60
        } else {
            state.heartbeat_interval.as_secs() as i64
        };
        let next_seq = state.seq + 1;
        let now = Utc::now().timestamp_millis();
        let signature = build_x25kn_signature(
            &X25knSignaturePayload {
                platform: "web",
                parent_id: state.room.parent_area_id,
                area_id: state.room.area_id,
                seq_id: next_seq,
                room_id: state.room.room_id,
                buvid: self.live_trace_buvid(),
                uuid: &state.page_uuid,
                ets: state.timestamp,
                time: duration,
                ts: now,
            },
            &state.secret_key,
            &state.secret_rule,
        )?;
        let buvid = self.live_trace_buvid();
        let mut params = BTreeMap::new();
        params.insert("s".into(), signature);
        params.insert(
            "id".into(),
            serde_json::to_string(&json!([
                state.room.parent_area_id,
                state.room.area_id,
                next_seq,
                state.room.room_id
            ]))?,
        );
        params.insert(
            "device".into(),
            serde_json::to_string(&[buvid, state.page_uuid.clone()])?,
        );
        params.insert("ruid".into(), state.room.ruid.to_string());
        params.insert("ets".into(), state.timestamp.to_string());
        params.insert("benchmark".into(), state.secret_key.clone());
        params.insert("time".into(), duration.to_string());
        params.insert("ts".into(), now.to_string());
        params.insert("trackid".into(), "-999998".into());
        params.insert("ua".into(), self.user_agent.clone());
        params.insert("web_location".into(), "444.8".into());
        params.insert("csrf".into(), self.csrf.clone());
        let mut headers = BTreeMap::new();
        headers.insert(
            "Referer".into(),
            format!("https://live.bilibili.com/{}", state.room.room_id),
        );
        let payload = self
            .signed_request(
                cancel,
                Method::POST,
                &self.endpoint(TRACE_HEARTBEAT),
                &params,
                None,
                None,
                &headers,
            )
            .await?;
        ensure_code(&payload, "x25Kn/X")?;
        let data = payload
            .get("data")
            .and_then(Value::as_object)
            .context("x25Kn/X 没有 data")?;
        let mut next = state.clone();
        next.seq = next_seq;
        next.timestamp = strict_i64(data.get("timestamp"))
            .filter(|timestamp| *timestamp > 0)
            .unwrap_or(state.timestamp + duration);
        if let Some(interval) = strict_i64(data.get("heartbeat_interval")) {
            if interval > 0 {
                next.heartbeat_interval = Duration::from_secs(interval as u64);
            }
        }
        if let Some(key) = data
            .get("secret_key")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            next.secret_key = key.into();
        }
        if let Some(raw_rules) = data.get("secret_rule").filter(|value| !value.is_null()) {
            next.secret_rule = strict_secret_rules(Some(raw_rules))?;
            if next.secret_rule.is_empty() {
                bail!("x25Kn/X secret_rule 为空");
            }
        }
        Ok(next)
    }

    pub fn live_trace_buvid(&self) -> String {
        self.cookies
            .get("LIVE_BUVID")
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .unwrap_or("null")
            .into()
    }

    pub async fn reward_info(
        &self,
        cancel: &CancellationToken,
        task_id: &str,
    ) -> anyhow::Result<RewardInfo> {
        let mut params = BTreeMap::new();
        params.insert("task_id".into(), task_id.into());
        let mut headers = BTreeMap::new();
        headers.insert(
            "Referer".into(),
            format!(
                "https://www.bilibili.com/blackboard/era/award-exchange.html?task_id={task_id}"
            ),
        );
        let payload = self
            .signed_request(
                cancel,
                Method::GET,
                &self.endpoint(MISSION),
                &params,
                None,
                None,
                &headers,
            )
            .await?;
        ensure_code(&payload, "get reward info")?;
        let data = payload
            .get("data")
            .and_then(Value::as_object)
            .context("reward info has no data")?;
        let status =
            strict_i64(data.get("status")).context("reward info has no valid status")? as i32;
        let returned_task = string_value(data.get("task_id"));
        if !returned_task.is_empty() && returned_task != task_id {
            bail!("reward info task mismatch: requested {task_id}, got {returned_task}");
        }
        let reward = data.get("reward_info").and_then(Value::as_object);
        let info = RewardInfo {
            task_id: if returned_task.is_empty() {
                task_id.into()
            } else {
                returned_task
            },
            task_name: {
                let value = string_value(data.get("task_name"));
                if value.trim().is_empty() {
                    task_id.into()
                } else {
                    value
                }
            },
            status,
            message: string_value(data.get("message")),
            activity_id: string_value(data.get("act_id")),
            activity_name: string_value(data.get("act_name")),
            reward_name: reward
                .map(|value| string_value(value.get("award_name")))
                .unwrap_or_default(),
        };
        if info.status == 0 {
            validate_claimable_reward(&info)?;
        }
        Ok(info)
    }

    pub async fn receive_reward(
        &self,
        cancel: &CancellationToken,
        info: &RewardInfo,
    ) -> anyhow::Result<()> {
        if is_reward_settled_status(info.status) {
            return Ok(());
        }
        if info.status != 0 {
            bail!(
                "reward {} is not claimable: status={} message={}",
                info.task_id,
                info.status,
                info.message
            );
        }
        validate_claimable_reward(info)?;
        let form = BTreeMap::from([
            ("task_id".into(), info.task_id.clone()),
            ("activity_id".into(), info.activity_id.clone()),
            ("activity_name".into(), info.activity_name.clone()),
            ("task_name".into(), info.task_name.clone()),
            ("reward_name".into(), info.reward_name.clone()),
            ("gaia_vtoken".into(), String::new()),
            ("receive_from".into(), "missionPage".into()),
            ("csrf".into(), self.csrf.clone()),
            ("csrf_token".into(), self.csrf.clone()),
        ]);
        let mut headers = BTreeMap::new();
        headers.insert(
            "Content-Type".into(),
            "application/x-www-form-urlencoded".into(),
        );
        headers.insert(
            "Referer".into(),
            format!(
                "https://www.bilibili.com/blackboard/era/award-exchange.html?task_id={}",
                info.task_id
            ),
        );
        let payload = self
            .signed_request(
                cancel,
                Method::POST,
                &self.endpoint(RECEIVE),
                &BTreeMap::new(),
                None,
                Some(form),
                &headers,
            )
            .await?;
        ensure_code(&payload, &format!("claim reward for {}", info.task_id))
    }

    #[allow(clippy::too_many_arguments)]
    async fn request_json(
        &self,
        cancel: &CancellationToken,
        method: Method,
        endpoint: String,
        params: &BTreeMap<String, String>,
        body: Option<Value>,
        form: Option<BTreeMap<String, String>>,
        headers: &BTreeMap<String, String>,
    ) -> anyhow::Result<Value> {
        let max_attempts = if method == Method::GET { 3 } else { 1 };
        let mut last_error = None;
        for attempt in 0..max_attempts {
            if cancel.is_cancelled() {
                bail!("操作已取消");
            }
            let request_url = if params.is_empty() {
                endpoint.clone()
            } else {
                format!("{endpoint}?{}", encode_query_values(params))
            };
            let mut request = self.http.request(method.clone(), &request_url);
            request = request
                .header(header::ACCEPT, "application/json, text/plain, */*")
                .header(header::USER_AGENT, &self.user_agent)
                .header(header::COOKIE, &self.cookie_header);
            if endpoint.contains("live.bilibili.com")
                || endpoint.contains("live-trace.bilibili.com")
            {
                request = request
                    .header(header::ORIGIN, "https://live.bilibili.com")
                    .header(header::REFERER, "https://live.bilibili.com/");
            } else {
                request = request
                    .header(header::ORIGIN, "https://www.bilibili.com")
                    .header(header::REFERER, "https://www.bilibili.com/");
            }
            for (key, value) in headers {
                request = request.header(key, value);
            }
            if let Some(body) = &body {
                request = request.json(body);
            }
            if let Some(form) = &form {
                request = request.form(form);
            }
            if endpoint.contains("live-trace.bilibili.com") {
                request = request.timeout(LIVE_TRACE_TIMEOUT);
            }
            let response = tokio::select! {
                _ = cancel.cancelled() => bail!("操作已取消"),
                response = request.send() => response,
            };
            match response {
                Ok(response) => {
                    let status = response.status();
                    if !status.is_success() {
                        bail!("HTTP {} from {}", status, endpoint_path(&endpoint));
                    }
                    if response
                        .content_length()
                        .is_some_and(|length| length > 4 << 20)
                    {
                        bail!("response from {} exceeds 4 MiB", endpoint_path(&endpoint));
                    }
                    let bytes = tokio::select! {
                        _ = cancel.cancelled() => bail!("操作已取消"),
                        bytes = response.bytes() => bytes,
                    };
                    match bytes {
                        Ok(bytes) => {
                            if bytes.len() > 4 << 20 {
                                bail!("response from {} exceeds 4 MiB", endpoint_path(&endpoint));
                            }
                            return serde_json::from_slice(&bytes).with_context(|| {
                                format!("invalid JSON from {}", endpoint_path(&endpoint))
                            });
                        }
                        Err(error) => {
                            last_error = Some(error);
                            if attempt + 1 < max_attempts {
                                tokio::select! {
                                    _ = cancel.cancelled() => bail!("操作已取消"),
                                    _ = tokio::time::sleep([Duration::from_millis(350), Duration::from_millis(800)][attempt]) => {}
                                }
                                continue;
                            }
                        }
                    }
                }
                Err(error) => {
                    last_error = Some(error);
                    if attempt + 1 < max_attempts {
                        tokio::select! { _ = cancel.cancelled() => bail!("操作已取消"), _ = tokio::time::sleep([Duration::from_millis(350), Duration::from_millis(800)][attempt]) => {} }
                    }
                }
            }
        }
        Err(anyhow::anyhow!(
            "request to {} failed after retries: {}",
            endpoint_path(&endpoint),
            last_error
                .map(|v| v.to_string())
                .unwrap_or_else(|| "request failed".into())
        ))
    }

    async fn request_text(
        &self,
        cancel: &CancellationToken,
        endpoint: String,
    ) -> anyhow::Result<String> {
        if cancel.is_cancelled() {
            bail!("操作已取消");
        }
        let request = self
            .http
            .get(&endpoint)
            .header(header::ACCEPT, "text/html,application/xhtml+xml")
            .header(header::USER_AGENT, &self.user_agent)
            .header(header::COOKIE, &self.cookie_header)
            .header(header::ORIGIN, "https://live.bilibili.com")
            .header(header::REFERER, "https://live.bilibili.com/");
        let response = tokio::select! {
            _ = cancel.cancelled() => bail!("操作已取消"),
            response = request.send() => response.context("请求直播间页面失败")?,
        };
        anyhow::ensure!(
            response.status().is_success(),
            "HTTP {} from {}",
            response.status(),
            endpoint_path(&endpoint)
        );
        if response
            .content_length()
            .is_some_and(|length| length > 8 << 20)
        {
            bail!("直播间页面超过 8 MiB");
        }
        let bytes = tokio::select! {
            _ = cancel.cancelled() => bail!("操作已取消"),
            bytes = response.bytes() => bytes.context("读取直播间页面失败")?,
        };
        anyhow::ensure!(bytes.len() <= 8 << 20, "直播间页面超过 8 MiB");
        String::from_utf8(bytes.to_vec()).context("直播间页面不是有效文本")
    }

    fn endpoint(&self, absolute: &str) -> String {
        self.endpoint_base
            .as_ref()
            .map(|base| format!("{base}/{}", absolute.rsplit('/').next().unwrap_or_default()))
            .unwrap_or_else(|| absolute.into())
    }
}

#[async_trait::async_trait]
impl BiliApi for BiliClient {
    async fn nav(&self, cancel: &CancellationToken) -> anyhow::Result<Value> {
        self.nav(cancel).await
    }
    async fn task_progress(
        &self,
        cancel: &CancellationToken,
        task_ids: &[String],
    ) -> anyhow::Result<Vec<TaskProgress>> {
        self.task_progress(cancel, task_ids).await
    }
    async fn resolve_room(
        &self,
        cancel: &CancellationToken,
        requested_room_id: u64,
    ) -> anyhow::Result<LiveRoomInfo> {
        self.resolve_room(cancel, requested_room_id).await
    }
    async fn enter_room(
        &self,
        cancel: &CancellationToken,
        room: &LiveRoomInfo,
    ) -> anyhow::Result<()> {
        self.enter_room(cancel, room).await
    }
    async fn trace_enter(
        &self,
        cancel: &CancellationToken,
        room: &LiveRoomInfo,
        page_uuid: &str,
    ) -> anyhow::Result<crate::domain::TraceState> {
        self.trace_enter(cancel, room, page_uuid).await
    }
    async fn trace_heartbeat(
        &self,
        cancel: &CancellationToken,
        state: &crate::domain::TraceState,
    ) -> anyhow::Result<crate::domain::TraceState> {
        self.trace_heartbeat(cancel, state).await
    }
    async fn claim_reward(
        &self,
        cancel: &CancellationToken,
        checkpoint_id: &str,
    ) -> anyhow::Result<()> {
        let info = self.reward_info(cancel, checkpoint_id).await?;
        if is_reward_settled_status(info.status) {
            return Ok(());
        }
        if info.status != 0 {
            bail!(
                "奖励 {checkpoint_id} 当前不可领取 status={} message={}",
                info.status,
                info.message
            );
        }
        self.receive_reward(cancel, &info).await
    }
}

fn is_reward_settled_status(status: i32) -> bool {
    matches!(status, 3 | 6)
}

pub fn preferred_cookies(cookies: &[Cookie]) -> Vec<Cookie> {
    let mut selected = HashMap::<String, Cookie>::new();
    for cookie in cookies {
        if cookie.name.is_empty() || cookie.value.is_empty() || !is_bilibili_host(&cookie.domain) {
            continue;
        }
        let replace = selected
            .get(&cookie.name)
            .is_none_or(|current| cookie_preference(cookie) > cookie_preference(current));
        if replace {
            selected.insert(cookie.name.clone(), cookie.clone());
        }
    }
    let mut result: Vec<_> = selected.into_values().collect();
    result.sort_by(|left, right| left.name.cmp(&right.name));
    result
}

pub fn allowed_cookie_name(name: &str) -> bool {
    matches!(
        name,
        "SESSDATA"
            | "bili_jct"
            | "DedeUserID"
            | "DedeUserID__ckMd5"
            | "buvid3"
            | "b_nut"
            | "sid"
            | "LIVE_BUVID"
            | "buvid4"
            | "buvid_fp"
            | "b_lsid"
    )
}

fn is_bilibili_host(value: &str) -> bool {
    let host = value.trim().trim_start_matches('.').to_lowercase();
    host == "bilibili.com" || host.ends_with(".bilibili.com")
}
fn cookie_preference(cookie: &Cookie) -> f64 {
    (if cookie
        .domain
        .trim()
        .trim_start_matches('.')
        .eq_ignore_ascii_case("bilibili.com")
    {
        100.0
    } else {
        0.0
    }) + (if cookie.path.is_empty() || cookie.path == "/" {
        10.0
    } else {
        0.0
    }) + cookie.expiration_date.unwrap_or_default() / 1e12
}
fn normalized_task_ids(values: &[String]) -> Vec<String> {
    let mut ids = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for value in values
        .iter()
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
    {
        if seen.insert(value.to_string()) {
            ids.push(value.to_string());
        }
    }
    ids
}

type TaskScopeMap = HashMap<String, TaskScope>;

fn extract_task_scope_from_page(html: &str) -> anyhow::Result<(Vec<String>, TaskScopeMap)> {
    extract_task_scope_from_page_on(html, current_bilibili_date())
}

fn current_bilibili_date() -> NaiveDate {
    let beijing = FixedOffset::east_opt(8 * 3600).expect("UTC+8 offset is valid");
    Utc::now().with_timezone(&beijing).date_naive()
}

fn extract_task_scope_from_page_on(
    html: &str,
    today: NaiveDate,
) -> anyhow::Result<(Vec<String>, TaskScopeMap)> {
    let marker = "window.__BILIACT_EVAPAGEDATA__";
    let Some(marker_start) = html.find(marker) else {
        // A valid room page without the activity payload means there is no
        // active drop panel today. Transport errors are returned by the caller.
        return Ok((Vec::new(), HashMap::new()));
    };
    let assignment_start =
        eva_assignment_start(html, marker, marker_start).context("直播间掉宝页面数据不完整")?;
    let payload = html[assignment_start..].trim_start();
    if payload.starts_with("null") || payload.starts_with("undefined") || payload.starts_with("[]")
    {
        return Ok((Vec::new(), HashMap::new()));
    }
    let raw_json = balanced_json_object(payload).context("直播间掉宝页面数据不完整")?;
    let root = serde_json::from_str::<Value>(raw_json).context("直播间掉宝页面数据无效")?;
    if root.is_null() || root.is_array() {
        return Ok((Vec::new(), HashMap::new()));
    }
    let tab_containers = find_tab_containers(&root);
    if !tab_containers.is_empty() {
        // Prefer a tab container whose panels actually hold drop tasklists;
        // otherwise keep the first tab container to preserve legacy empty-panel behavior.
        let (tab_container, active_panel_id) = tab_containers
            .iter()
            .copied()
            .find(|(container, _)| {
                collect_tab_panels(container)
                    .into_iter()
                    .any(node_has_task_list)
            })
            .unwrap_or(tab_containers[0]);
        if let Some(panel) = select_tab_panel(&root, tab_container, active_panel_id, today) {
            return Ok(task_scope_from_node(panel));
        }
        // Old tab layout with a panel id but no matching panel: still empty.
        return Ok((Vec::new(), HashMap::new()));
    }
    // 2026-10 OWCS layerTree payload has tasklist but no activatedTabPanelId.
    Ok(task_scope_from_node(&root))
}

fn task_scope_from_node(node: &Value) -> (Vec<String>, TaskScopeMap) {
    let mut values = Vec::new();
    let mut checkpoint_ids_by_task = HashMap::new();
    if !collect_task_list_data(node, &mut values, &mut checkpoint_ids_by_task) {
        return (Vec::new(), HashMap::new());
    }
    let task_ids = normalized_task_ids(&values);
    for task_id in &task_ids {
        checkpoint_ids_by_task.entry(task_id.clone()).or_default();
    }
    (task_ids, checkpoint_ids_by_task)
}

fn eva_assignment_start(html: &str, marker: &str, first_marker: usize) -> Option<usize> {
    let bytes = html.as_bytes();
    let mut marker_start = first_marker;
    loop {
        let mut cursor = marker_start + marker.len();
        while cursor < bytes.len() && bytes[cursor].is_ascii_whitespace() {
            cursor += 1;
        }
        if bytes.get(cursor) == Some(&b'=') {
            cursor += 1;
            while cursor < bytes.len() && bytes[cursor].is_ascii_whitespace() {
                cursor += 1;
            }
            if matches!(
                bytes.get(cursor),
                Some(&b'{') | Some(&b'[') | Some(&b'n') | Some(&b'u')
            ) {
                return Some(cursor);
            }
        }
        let next = html[cursor.min(html.len())..].find(marker)?;
        marker_start = cursor + next;
    }
}

fn balanced_json_object(raw: &str) -> Option<&str> {
    let bytes = raw.as_bytes();
    let start = bytes.iter().position(|byte| *byte == b'{')?;
    let mut depth = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    for index in start..bytes.len() {
        let byte = bytes[index];
        if in_string {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                in_string = false;
            }
            continue;
        }
        match byte {
            b'"' => in_string = true,
            b'{' => depth += 1,
            b'}' => {
                depth = depth.checked_sub(1)?;
                if depth == 0 {
                    return Some(&raw[start..=index]);
                }
            }
            _ => {}
        }
    }
    None
}

fn find_tab_containers<'a>(value: &'a Value) -> Vec<(&'a Value, &'a str)> {
    let mut containers = Vec::new();
    collect_tab_containers(value, &mut containers);
    containers
}

fn collect_tab_containers<'a>(value: &'a Value, out: &mut Vec<(&'a Value, &'a str)>) {
    match value {
        Value::Object(object) => {
            let direct = object
                .get("activatedTabPanelId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|id| !id.is_empty());
            let from_props = object
                .get("props")
                .and_then(Value::as_object)
                .and_then(|props| props.get("activatedTabPanelId"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|id| !id.is_empty());
            if let Some(active_id) = direct.or(from_props) {
                out.push((value, active_id));
            }
            for (key, child) in object {
                // Skip descending into `props` when `props.activatedTabPanelId` was already
                // attached to this parent EvaTabs container node.
                if key == "props" && from_props.is_some() {
                    continue;
                }
                collect_tab_containers(child, out);
            }
        }
        Value::Array(items) => {
            for child in items {
                collect_tab_containers(child, out);
            }
        }
        _ => {}
    }
}

fn collect_tab_panels<'a>(tab_container: &'a Value) -> Vec<&'a Value> {
    let mut panels = Vec::new();
    let Some(object) = tab_container.as_object() else {
        return panels;
    };
    if let Some(children) = object.get("children").and_then(Value::as_array) {
        panels.extend(children.iter().filter(|child| child.is_object()));
    }
    if let Some(slots) = object.get("slots").and_then(Value::as_array) {
        for slot in slots.iter().filter_map(Value::as_object) {
            if let Some(children) = slot.get("children").and_then(Value::as_array) {
                panels.extend(children.iter().filter(|child| child.is_object()));
            }
        }
    }
    panels
}

fn node_has_task_list(value: &Value) -> bool {
    let mut values = Vec::new();
    let mut scopes = HashMap::new();
    collect_task_list_data(value, &mut values, &mut scopes) && !values.is_empty()
}

fn select_tab_panel<'a>(
    root: &'a Value,
    tab_container: &'a Value,
    active_panel_id: &str,
    today: NaiveDate,
) -> Option<&'a Value> {
    let panels = collect_tab_panels(tab_container);
    if panels.len() >= 2 {
        if let Some(panel) = select_panel_for_date(root, &panels, today) {
            return Some(panel);
        }
    }
    // Preserve legacy behavior: fall back to the statically configured activatedTabPanelId.
    find_active_panel(tab_container, active_panel_id)
        .or_else(|| find_active_panel(root, active_panel_id))
}

fn select_panel_for_date<'a>(
    root: &Value,
    panels: &[&'a Value],
    today: NaiveDate,
) -> Option<&'a Value> {
    // 1. Explicit calendar date or date range on tab headers (or task names if image-only tabs).
    for use_task_names in [false, true] {
        let mut matched: Option<&'a Value> = None;
        let mut match_count = 0usize;
        for panel in panels {
            let texts = panel_candidate_texts(panel, use_task_names);
            if texts
                .iter()
                .any(|text| text_matches_explicit_date(text, today))
            {
                matched = Some(*panel);
                match_count += 1;
            }
        }
        if match_count == 1 {
            return matched;
        }
    }

    // 2. Relative day labels (e.g. DAY1-2, DAY3, DAY4, DAY5 or 第3天) paired with
    //    the event date range declared in the page text (e.g. 12月02日-12月06日).
    for use_task_names in [false, true] {
        let panel_day_ranges = panels
            .iter()
            .map(|panel| {
                panel_candidate_texts(panel, use_task_names)
                    .into_iter()
                    .find_map(parse_day_range_from_text)
            })
            .collect::<Vec<_>>();
        let labeled_count = panel_day_ranges.iter().filter(|item| item.is_some()).count();
        if labeled_count < 2 {
            continue;
        }
        let max_panel_day = panel_day_ranges
            .iter()
            .filter_map(|item| item.map(|(_, end)| end))
            .max()
            .unwrap_or(0);
        let Some((activity_start, activity_end)) =
            find_activity_date_range(root, today, max_panel_day)
        else {
            continue;
        };
        if today < activity_start || today > activity_end {
            continue;
        }
        let day_index = (today - activity_start).num_days() as u32 + 1;
        let mut matched: Option<&'a Value> = None;
        let mut match_count = 0usize;
        for (panel, range) in panels.iter().zip(panel_day_ranges.iter()) {
            if let Some((start_day, end_day)) = range {
                if (*start_day..=*end_day).contains(&day_index) {
                    matched = Some(*panel);
                    match_count += 1;
                }
            }
        }
        if match_count == 1 {
            return matched;
        }
    }

    None
}

fn panel_candidate_texts<'a>(panel: &'a Value, use_task_names: bool) -> Vec<&'a str> {
    let mut texts = Vec::new();
    if !use_task_names {
        if let Some(object) = panel.as_object() {
            for key in ["title", "label", "name"] {
                if let Some(text) = object.get(key).and_then(Value::as_str) {
                    push_unique_text(&mut texts, text);
                }
            }
            if let Some(props) = object.get("props").and_then(Value::as_object) {
                for key in ["title", "label", "name"] {
                    if let Some(text) = props.get(key).and_then(Value::as_str) {
                        push_unique_text(&mut texts, text);
                    }
                }
                if let Some(tab_item) = props.get("tabItem").and_then(Value::as_object) {
                    for sub_key in ["tabItemProps", "activatedTabItemProps"] {
                        if let Some(text) = tab_item
                            .get(sub_key)
                            .and_then(Value::as_object)
                            .and_then(|item| item.get("textContent"))
                            .and_then(Value::as_object)
                            .and_then(|content| content.get("content"))
                            .and_then(Value::as_str)
                        {
                            push_unique_text(&mut texts, text);
                        }
                    }
                    for key in ["title", "text", "label", "name", "content"] {
                        if let Some(text) = tab_item.get(key).and_then(Value::as_str) {
                            push_unique_text(&mut texts, text);
                        }
                    }
                }
            }
        }
    } else {
        collect_panel_task_names(panel, &mut texts);
    }
    texts
}

fn push_unique_text<'a>(texts: &mut Vec<&'a str>, raw: &'a str) {
    let trimmed = raw.trim();
    if !trimmed.is_empty() && !texts.contains(&trimmed) {
        texts.push(trimmed);
    }
}

fn collect_panel_task_names<'a>(value: &'a Value, out: &mut Vec<&'a str>) {
    match value {
        Value::Object(object) => {
            if let Some(tasks) = object.get("tasklist").and_then(Value::as_array) {
                for task in tasks.iter().filter_map(Value::as_object) {
                    for key in ["taskName", "task_name", "name", "title"] {
                        if let Some(text) = task.get(key).and_then(Value::as_str) {
                            push_unique_text(out, text);
                        }
                    }
                }
            }
            for child in object.values() {
                collect_panel_task_names(child, out);
            }
        }
        Value::Array(items) => {
            for child in items {
                collect_panel_task_names(child, out);
            }
        }
        _ => {}
    }
}

fn find_activity_date_range(
    root: &Value,
    today: NaiveDate,
    max_panel_day: u32,
) -> Option<(NaiveDate, NaiveDate)> {
    let mut texts = Vec::new();
    collect_page_prose_texts(root, &mut texts);

    let mut best: Option<(i32, (NaiveDate, NaiveDate))> = None;
    for text in texts {
        let has_hint = ["活动", "时间", "日期", "直播", "期间", "掉宝", "赛程", "开放"]
            .iter()
            .any(|keyword| text.contains(keyword));
        for (start, end) in parse_explicit_date_ranges(text, today) {
            if today < start || today > end {
                continue;
            }
            let span_days = (end - start).num_days() as u32 + 1;
            let mut score = 0;
            if has_hint {
                score += 100;
            }
            if max_panel_day > 0 && span_days == max_panel_day {
                score += 50;
            } else if max_panel_day > 0 && span_days >= max_panel_day {
                score += 20;
            }
            if best.is_none_or(|(best_score, _)| score > best_score) {
                best = Some((score, (start, end)));
            }
        }
    }
    best.map(|(_, range)| range)
}

fn collect_page_prose_texts<'a>(value: &'a Value, out: &mut Vec<&'a str>) {
    match value {
        Value::Object(object) => {
            for (key, child) in object {
                if matches!(
                    key.as_str(),
                    "version"
                        | "uuid"
                        | "id"
                        | "style"
                        | "background"
                        | "backgroundColor"
                        | "color"
                        | "src"
                        | "url"
                        | "href"
                        | "image"
                        | "img"
                        | "icon"
                        | "taskId"
                        | "task_id"
                        | "awardsid"
                        | "award_id"
                        | "awardId"
                        | "ztasksid"
                        | "sid"
                        | "activatedTabPanelId"
                ) {
                    continue;
                }
                collect_page_prose_texts(child, out);
            }
        }
        Value::Array(items) => {
            for child in items {
                collect_page_prose_texts(child, out);
            }
        }
        Value::String(text) => {
            let trimmed = text.trim();
            if trimmed.is_empty()
                || trimmed.len() > 600
                || trimmed.starts_with("http://")
                || trimmed.starts_with("https://")
                || trimmed.starts_with("//")
                || trimmed.starts_with("rgb(")
                || trimmed.starts_with("rgba(")
                || trimmed.starts_with('#')
            {
                return;
            }
            out.push(trimmed);
        }
        _ => {}
    }
}

fn parse_day_range_from_text(text: &str) -> Option<(u32, u32)> {
    parse_ascii_day_range(text).or_else(|| parse_chinese_day_range(text))
}

fn parse_ascii_day_range(text: &str) -> Option<(u32, u32)> {
    let bytes = text.as_bytes();
    for (idx, _) in text.char_indices() {
        let rest = &text[idx..];
        if rest.len() < 4 || !rest.as_bytes()[..3].eq_ignore_ascii_case(b"day") {
            continue;
        }
        if idx > 0 && bytes[idx - 1].is_ascii_alphabetic() {
            continue;
        }
        let mut cursor = idx + 3;
        while cursor < bytes.len()
            && (bytes[cursor].is_ascii_whitespace()
                || matches!(bytes[cursor], b'.' | b'_'))
        {
            cursor += 1;
        }
        let Some((start, after_start)) = parse_u32_at(text, cursor) else {
            continue;
        };
        if !(1..=60).contains(&start) {
            continue;
        }
        let mut end = start;
        let sep_cursor = skip_whitespace(text, after_start);
        if let Some(after_sep) = consume_day_range_separator(text, sep_cursor) {
            let mut end_cursor = skip_whitespace(text, after_sep);
            if text[end_cursor..].len() >= 3
                && text[end_cursor..].as_bytes()[..3].eq_ignore_ascii_case(b"day")
            {
                end_cursor += 3;
                while end_cursor < bytes.len()
                    && (bytes[end_cursor].is_ascii_whitespace()
                        || matches!(bytes[end_cursor], b'.' | b'_'))
                {
                    end_cursor += 1;
                }
            }
            if let Some((parsed_end, _)) = parse_u32_at(text, end_cursor) {
                if (start..=60).contains(&parsed_end) {
                    end = parsed_end;
                }
            }
        }
        return Some((start, end));
    }
    None
}

fn parse_chinese_day_range(text: &str) -> Option<(u32, u32)> {
    for (idx, ch) in text.char_indices() {
        if ch != '第' {
            continue;
        }
        let cursor = skip_whitespace(text, idx + ch.len_utf8());
        let Some((start, after_start)) = parse_u32_at(text, cursor) else {
            continue;
        };
        if !(1..=60).contains(&start) {
            continue;
        }
        let mut next = skip_whitespace(text, after_start);
        let mut start_has_unit = false;
        if let Some(unit) = text[next..].chars().next().filter(|c| matches!(c, '天' | '日')) {
            start_has_unit = true;
            next += unit.len_utf8();
        }
        let sep_cursor = skip_whitespace(text, next);
        if let Some(after_sep) = consume_day_range_separator(text, sep_cursor) {
            let mut end_cursor = skip_whitespace(text, after_sep);
            if text[end_cursor..].starts_with('第') {
                end_cursor = skip_whitespace(text, end_cursor + '第'.len_utf8());
            }
            if let Some((end, after_end)) = parse_u32_at(text, end_cursor) {
                if (start..=60).contains(&end) {
                    let unit_cursor = skip_whitespace(text, after_end);
                    let end_has_unit = text[unit_cursor..]
                        .chars()
                        .next()
                        .is_some_and(|c| matches!(c, '天' | '日'));
                    if end_has_unit || start_has_unit {
                        return Some((start, end));
                    }
                }
            }
        }
        if start_has_unit {
            return Some((start, start));
        }
    }
    None
}

fn consume_day_range_separator(text: &str, idx: usize) -> Option<usize> {
    let ch = text[idx..].chars().next()?;
    if matches!(
        ch,
        '-' | '–' | '—' | '－' | '~' | '～' | '/' | '&' | '、' | '至' | '到'
    ) {
        Some(idx + ch.len_utf8())
    } else {
        None
    }
}

fn consume_date_range_separator(text: &str, idx: usize) -> Option<usize> {
    let ch = text[idx..].chars().next()?;
    if matches!(ch, '-' | '–' | '—' | '－' | '~' | '～' | '至' | '到') {
        Some(idx + ch.len_utf8())
    } else {
        None
    }
}

fn skip_whitespace(text: &str, mut idx: usize) -> usize {
    while let Some(ch) = text[idx..].chars().next() {
        if ch.is_whitespace() {
            idx += ch.len_utf8();
        } else {
            break;
        }
    }
    idx
}

fn parse_u32_at(text: &str, idx: usize) -> Option<(u32, usize)> {
    let bytes = text.as_bytes();
    let mut end = idx;
    while end < bytes.len() && bytes[end].is_ascii_digit() {
        end += 1;
    }
    if end == idx {
        return None;
    }
    let value = text[idx..end].parse::<u32>().ok()?;
    Some((value, end))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ParsedDateStyle {
    Chinese { has_day_unit: bool },
    Numeric(char),
}

#[derive(Clone, Copy, Debug)]
struct PartialDate {
    year: Option<i32>,
    month: u32,
    day: u32,
    end_idx: usize,
    style: ParsedDateStyle,
}

fn prev_char(text: &str, idx: usize) -> Option<char> {
    text[..idx].chars().next_back()
}

fn next_char(text: &str, idx: usize) -> Option<char> {
    text[idx..].chars().next()
}

fn parse_partial_date_at(
    text: &str,
    idx: usize,
    allow_dash_md: bool,
) -> Option<PartialDate> {
    if let Some(prev) = prev_char(text, idx) {
        if prev.is_ascii_digit() || matches!(prev, '.' | '/') || (allow_dash_md && prev == '-') {
            return None;
        }
    }
    let (n1, after_n1) = parse_u32_at(text, idx)?;
    let sep = next_char(text, after_n1)?;

    // Chinese date: [YYYY年]M月D[日|号]
    if sep == '年' && (2000..=2100).contains(&n1) {
        let after_year = after_n1 + sep.len_utf8();
        let (month, after_month) = parse_u32_at(text, after_year)?;
        if !(1..=12).contains(&month) || next_char(text, after_month) != Some('月') {
            return None;
        }
        let after_month_unit = after_month + '月'.len_utf8();
        let (day, after_day) = parse_u32_at(text, after_month_unit)?;
        if !(1..=31).contains(&day) {
            return None;
        }
        let (end_idx, has_day_unit) = match next_char(text, after_day) {
            Some(c @ ('日' | '号')) => (after_day + c.len_utf8(), true),
            _ => (after_day, false),
        };
        return Some(PartialDate {
            year: Some(n1 as i32),
            month,
            day,
            end_idx,
            style: ParsedDateStyle::Chinese { has_day_unit },
        });
    }
    if sep == '月' && (1..=12).contains(&n1) {
        let after_month_unit = after_n1 + sep.len_utf8();
        let (day, after_day) = parse_u32_at(text, after_month_unit)?;
        if !(1..=31).contains(&day) {
            return None;
        }
        let (end_idx, has_day_unit) = match next_char(text, after_day) {
            Some(c @ ('日' | '号')) => (after_day + c.len_utf8(), true),
            _ => (after_day, false),
        };
        return Some(PartialDate {
            year: None,
            month: n1,
            day,
            end_idx,
            style: ParsedDateStyle::Chinese { has_day_unit },
        });
    }

    // Numeric date: YYYY<sep>M<sep>D or M<sep>D
    if matches!(sep, '.' | '/' | '-') {
        let after_sep1 = after_n1 + sep.len_utf8();
        if (2000..=2100).contains(&n1) {
            let (month, after_month) = parse_u32_at(text, after_sep1)?;
            if !(1..=12).contains(&month) || next_char(text, after_month) != Some(sep) {
                return None;
            }
            let (day, after_day) = parse_u32_at(text, after_month + sep.len_utf8())?;
            if !(1..=31).contains(&day) {
                return None;
            }
            if next_char(text, after_day).is_some_and(|c| c.is_ascii_digit() || c == sep) {
                return None;
            }
            return Some(PartialDate {
                year: Some(n1 as i32),
                month,
                day,
                end_idx: after_day,
                style: ParsedDateStyle::Numeric(sep),
            });
        }
        if (sep != '-' || allow_dash_md) && (1..=12).contains(&n1) {
            let (day, after_day) = parse_u32_at(text, after_sep1)?;
            if !(1..=31).contains(&day) {
                return None;
            }
            if next_char(text, after_day)
                .is_some_and(|c| c.is_ascii_digit() || matches!(c, '.' | '/'))
            {
                return None;
            }
            if sep == '-' && next_char(text, after_day) == Some('-') {
                return None;
            }
            return Some(PartialDate {
                year: None,
                month: n1,
                day,
                end_idx: after_day,
                style: ParsedDateStyle::Numeric(sep),
            });
        }
    }

    None
}

fn resolve_date_range(
    start: PartialDate,
    end: PartialDate,
    today: NaiveDate,
) -> Option<(NaiveDate, NaiveDate)> {
    let candidate_years: Vec<i32> = match start.year {
        Some(year) => vec![year],
        None => vec![today.year(), today.year() - 1, today.year() + 1],
    };
    let mut fallback: Option<(i64, (NaiveDate, NaiveDate))> = None;
    for start_year in candidate_years {
        let Some(start_date) = NaiveDate::from_ymd_opt(start_year, start.month, start.day) else {
            continue;
        };
        let end_year = end.year.unwrap_or_else(|| {
            if (end.month, end.day) < (start.month, start.day) {
                start_year + 1
            } else {
                start_year
            }
        });
        let Some(end_date) = NaiveDate::from_ymd_opt(end_year, end.month, end.day) else {
            continue;
        };
        let span = (end_date - start_date).num_days();
        if !(0..=60).contains(&span) {
            continue;
        }
        if start_date <= today && today <= end_date {
            return Some((start_date, end_date));
        }
        let distance = if today < start_date {
            (start_date - today).num_days()
        } else {
            (today - end_date).num_days()
        };
        if fallback.is_none_or(|(best_dist, _)| distance < best_dist) {
            fallback = Some((distance, (start_date, end_date)));
        }
    }
    fallback.map(|(_, range)| range)
}

fn resolve_single_date(date: PartialDate, today: NaiveDate) -> Option<NaiveDate> {
    if let Some(year) = date.year {
        return NaiveDate::from_ymd_opt(year, date.month, date.day);
    }
    [today.year(), today.year() - 1, today.year() + 1]
        .into_iter()
        .filter_map(|year| NaiveDate::from_ymd_opt(year, date.month, date.day))
        .min_by_key(|candidate| (*candidate - today).num_days().abs())
}

fn parse_explicit_date_ranges(text: &str, today: NaiveDate) -> Vec<(NaiveDate, NaiveDate)> {
    let mut ranges = Vec::new();
    let mut min_idx = 0usize;
    for (idx, _) in text.char_indices() {
        if idx < min_idx {
            continue;
        }
        let Some(start) = parse_partial_date_at(text, idx, false) else {
            continue;
        };
        let sep_cursor = skip_whitespace(text, start.end_idx);
        let Some(after_sep) = consume_date_range_separator(text, sep_cursor) else {
            continue;
        };
        let end_cursor = skip_whitespace(text, after_sep);
        let end = if let Some(parsed_end) = parse_partial_date_at(text, end_cursor, false) {
            if matches!(
                (start.style, parsed_end.style),
                (
                    ParsedDateStyle::Chinese {
                        has_day_unit: false
                    },
                    ParsedDateStyle::Chinese {
                        has_day_unit: false
                    }
                )
            ) {
                continue;
            }
            parsed_end
        } else if let Some((end_day, after_day)) = parse_u32_at(text, end_cursor) {
            if !(1..=31).contains(&end_day)
                || next_char(text, after_day)
                    .is_some_and(|c| c.is_ascii_digit() || matches!(c, '.' | '/' | '月' | '年'))
            {
                continue;
            }
            match start.style {
                ParsedDateStyle::Chinese { .. } => {
                    let Some(unit) = next_char(text, after_day).filter(|c| matches!(c, '日' | '号'))
                    else {
                        continue;
                    };
                    PartialDate {
                        year: start.year,
                        month: start.month,
                        day: end_day,
                        end_idx: after_day + unit.len_utf8(),
                        style: ParsedDateStyle::Chinese { has_day_unit: true },
                    }
                }
                ParsedDateStyle::Numeric(sep) => PartialDate {
                    year: start.year,
                    month: start.month,
                    day: end_day,
                    end_idx: after_day,
                    style: ParsedDateStyle::Numeric(sep),
                },
            }
        } else {
            continue;
        };

        if let Some(resolved) = resolve_date_range(start, end, today) {
            ranges.push(resolved);
            min_idx = end.end_idx;
        }
    }
    ranges
}

fn text_matches_explicit_date(text: &str, today: NaiveDate) -> bool {
    let ranges = parse_explicit_date_ranges(text, today);
    if !ranges.is_empty() {
        return ranges
            .into_iter()
            .any(|(start, end)| start <= today && today <= end);
    }
    for (idx, _) in text.char_indices() {
        let Some(date) = parse_partial_date_at(text, idx, true) else {
            continue;
        };
        if matches!(
            date.style,
            ParsedDateStyle::Chinese {
                has_day_unit: false
            }
        ) {
            continue;
        }
        if resolve_single_date(date, today) == Some(today) {
            return true;
        }
    }
    false
}

fn find_active_panel<'a>(value: &'a Value, active_panel_id: &str) -> Option<&'a Value> {
    match value {
        Value::Object(object) => {
            let props = object.get("props").and_then(Value::as_object);
            let is_panel = object.get("id").and_then(Value::as_str) == Some(active_panel_id)
                || props.and_then(|props| props.get("id").and_then(Value::as_str))
                    == Some(active_panel_id);
            if is_panel {
                return Some(value);
            }
            object
                .values()
                .find_map(|child| find_active_panel(child, active_panel_id))
        }
        Value::Array(items) => items
            .iter()
            .find_map(|child| find_active_panel(child, active_panel_id)),
        _ => None,
    }
}

fn collect_task_list_data(
    value: &Value,
    values: &mut Vec<String>,
    checkpoint_ids_by_task: &mut HashMap<String, TaskScope>,
) -> bool {
    match value {
        Value::Object(object) => {
            let mut found = false;
            if object.get("tasklist").and_then(Value::as_array).is_some() {
                collect_task_list_entries(object.get("tasklist"), values, checkpoint_ids_by_task);
                found = true;
            }
            let props_tasklist = object
                .get("props")
                .and_then(Value::as_object)
                .and_then(|props| props.get("tasklist"));
            if props_tasklist.and_then(Value::as_array).is_some() {
                collect_task_list_entries(props_tasklist, values, checkpoint_ids_by_task);
                found = true;
            }
            for child in object.values() {
                found |= collect_task_list_data(child, values, checkpoint_ids_by_task);
            }
            found
        }
        Value::Array(items) => {
            let mut found = false;
            for child in items {
                found |= collect_task_list_data(child, values, checkpoint_ids_by_task);
            }
            found
        }
        _ => false,
    }
}

fn collect_task_list_entries(
    raw_tasks: Option<&Value>,
    values: &mut Vec<String>,
    checkpoint_ids_by_task: &mut HashMap<String, TaskScope>,
) {
    let Some(tasks) = raw_tasks.and_then(Value::as_array) else {
        return;
    };
    for task in tasks.iter().filter_map(Value::as_object) {
        let Some(task_id) = task
            .get("taskId")
            .or_else(|| task.get("task_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|id| !id.is_empty())
        else {
            continue;
        };
        values.push(task_id.to_string());
        let scope = checkpoint_ids_by_task
            .entry(task_id.to_string())
            .or_default();
        scope.rewardable = task_allows_rewards(task);
        if scope.rewardable {
            collect_checkpoint_ids(task, scope);
        }
    }
}

fn task_allows_rewards(task: &Map<String, Value>) -> bool {
    for key in [
        "rewardable",
        "hasReward",
        "has_reward",
        "canReceive",
        "can_receive",
    ] {
        if let Some(value) = task.get(key).and_then(Value::as_bool) {
            return value;
        }
    }
    !["taskDes", "task_desc", "description", "desc"]
        .iter()
        .map(|key| string_value(task.get(*key)))
        .any(|value| description_declares_no_reward(&value))
}

fn description_declares_no_reward(value: &str) -> bool {
    let normalized = value
        .chars()
        .filter(|character| !character.is_whitespace())
        .collect::<String>()
        .to_lowercase();
    normalized.contains("无其他奖励")
        || normalized.contains("nootherreward")
        || normalized.contains("noreward")
        || normalized.contains("仅用于每日观赛计时")
        || normalized.contains("仅用于观赛计时")
        || normalized.contains("仅用于计时")
}

fn collect_checkpoint_ids(task: &Map<String, Value>, scope: &mut TaskScope) {
    let Some(checkpoints) = task.get("checkpoints").and_then(Value::as_array) else {
        return;
    };
    for checkpoint in checkpoints.iter().filter_map(Value::as_object) {
        let reward_id = ["awardsid", "award_id", "awardId", "reward_id", "rewardId"]
            .iter()
            .find_map(|key| {
                checkpoint
                    .get(*key)
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|id| !id.is_empty())
                    .map(str::to_string)
            });
        for key in [
            "ztasksid",
            "sid",
            "task_id",
            "taskId",
            "id",
            "checkpoint_id",
            "checkpointId",
        ] {
            let Some(id) = checkpoint
                .get(key)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|id| !id.is_empty())
            else {
                continue;
            };
            scope.checkpoint_ids.insert(id.to_string());
            if let Some(reward_id) = reward_id.as_ref() {
                scope
                    .reward_ids_by_checkpoint
                    .insert(id.to_string(), reward_id.clone());
            }
        }
    }
}

fn image_key(value: &str) -> String {
    value
        .rsplit('/')
        .next()
        .unwrap_or(value)
        .split('.')
        .next()
        .unwrap_or_default()
        .into()
}
fn md5_hex(value: &[u8]) -> String {
    let mut digest = Md5::new();
    digest.update(value);
    hex::encode(digest.finalize())
}
fn endpoint_path(value: &str) -> String {
    url::Url::parse(value)
        .map(|url| format!("{}{}", url.host_str().unwrap_or_default(), url.path()))
        .unwrap_or_else(|_| value.into())
}
fn encode_wbi(value: &str) -> String {
    const QUERY_COMPONENT: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
        .remove(b'-')
        .remove(b'_')
        .remove(b'.')
        .remove(b'~');
    percent_encoding::utf8_percent_encode(value, QUERY_COMPONENT).to_string()
}
fn encode_query_values(values: &BTreeMap<String, String>) -> String {
    values
        .iter()
        .map(|(key, value)| format!("{}={}", encode_wbi(key), encode_wbi(value)))
        .collect::<Vec<_>>()
        .join("&")
}
fn wbi_signing_query(values: &BTreeMap<String, String>) -> String {
    values
        .iter()
        .map(|(key, value)| {
            format!(
                "{}={}",
                encode_wbi(key),
                encode_wbi(
                    &value
                        .chars()
                        .filter(|ch| !matches!(ch, '!' | '\'' | '(' | ')' | '*'))
                        .collect::<String>()
                )
            )
        })
        .collect::<Vec<_>>()
        .join("&")
}
fn payload_code(value: &Value) -> String {
    string_value(value.get("code"))
}
fn payload_message(value: &Value) -> String {
    string_value(value.get("message"))
}
fn ensure_code(value: &Value, operation: &str) -> anyhow::Result<()> {
    let code = payload_code(value);
    if code != "0" {
        bail!(
            "{operation} failed: code={code} message={}",
            payload_message(value)
        );
    }
    Ok(())
}
fn is_rate_limited(value: &Value) -> bool {
    let code = payload_code(value);
    let message = payload_message(value);
    matches!(code.as_str(), "-702" | "-509") || message.contains('频')
}
fn is_wbi_signature_error(value: &Value) -> bool {
    let code = payload_code(value);
    let message = payload_message(value).to_lowercase();
    code == "-403"
        || message.contains("w_rid")
        || message.contains("wbi")
        || message.contains("signature")
        || message.contains("签名")
}

pub fn is_authentication_error(error: &anyhow::Error) -> bool {
    let message = error.to_string().to_ascii_lowercase();
    message.contains("not logged in") || message.contains("code=-101") || message.contains("未登录")
}
fn strict_i64(value: Option<&Value>) -> Option<i64> {
    match value? {
        Value::Number(number) => number.as_i64().or_else(|| {
            number
                .as_f64()
                .filter(|v| v.fract() == 0.0)
                .map(|v| v as i64)
        }),
        Value::String(value) => value.trim().parse().ok(),
        _ => None,
    }
}
fn string_value(value: Option<&Value>) -> String {
    match value {
        Some(Value::String(v)) => v.clone(),
        Some(Value::Number(v)) => v.to_string(),
        Some(Value::Bool(v)) => v.to_string(),
        _ => String::new(),
    }
}
fn find_room_base_info(raw: Option<&Value>, requested: u64) -> Option<LiveRoomInfo> {
    let mut candidates = Vec::new();
    match raw {
        Some(Value::Object(map)) => {
            if let Some(direct) = map.get(&requested.to_string()) {
                candidates.push(direct);
            }
            candidates.extend(map.values());
        }
        Some(Value::Array(items)) => candidates.extend(items),
        _ => {}
    }
    candidates
        .into_iter()
        .filter_map(Value::as_object)
        .find_map(|item| {
            let room_id = strict_i64(item.get("room_id").or_else(|| item.get("short_id")))? as u64;
            let short_id = strict_i64(item.get("short_id")).unwrap_or_default() as u64;
            if room_id != requested && short_id != requested {
                return None;
            }
            Some(LiveRoomInfo {
                room_id,
                ruid: strict_i64(item.get("uid").or_else(|| item.get("ruid"))).unwrap_or_default()
                    as u64,
                parent_area_id: strict_i64(item.get("parent_area_id")).unwrap_or_default() as u64,
                area_id: strict_i64(item.get("area_id")).unwrap_or_default() as u64,
                live_status: strict_i64(item.get("live_status")).unwrap_or_default() as i32,
            })
        })
}
fn validate_claimable_reward(info: &RewardInfo) -> anyhow::Result<()> {
    let mut missing = Vec::new();
    for (name, value) in [
        ("task_id", &info.task_id),
        ("activity_id", &info.activity_id),
        ("activity_name", &info.activity_name),
        ("reward_name", &info.reward_name),
    ] {
        if value.trim().is_empty() {
            missing.push(name);
        }
    }
    if missing.is_empty() {
        Ok(())
    } else {
        missing.sort();
        bail!(
            "reward {} is missing required fields: {}",
            info.task_id,
            missing.join(", ")
        )
    }
}

pub fn uid_from_nav(payload: &Value) -> anyhow::Result<String> {
    let uid = payload
        .get("data")
        .and_then(|data| data.get("mid").or_else(|| data.get("uid")))
        .map(|value| string_value(Some(value)))
        .unwrap_or_default();
    if uid.chars().all(|character| character.is_ascii_digit()) && !uid.is_empty() {
        Ok(uid)
    } else {
        bail!("账号接口没有返回有效用户 ID")
    }
}

pub fn display_name_from_nav(payload: &Value) -> Option<String> {
    payload
        .get("data")
        .and_then(|data| data.get("uname").or_else(|| data.get("name")))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(ToOwned::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        extract::{Query, State},
        http::StatusCode,
        response::IntoResponse,
        routing::{get, post},
        Json, Router,
    };
    use reqwest::Client;
    use serde_json::json;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    async fn test_server(router: Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        format!("http://{address}")
    }

    fn test_cookies() -> HashMap<String, String> {
        HashMap::from([
            ("SESSDATA".into(), "session".into()),
            ("bili_jct".into(), "csrf".into()),
            ("DedeUserID".into(), "1".into()),
        ])
    }

    fn install_wbi(client: &BiliClient) {
        let mut wbi = client.wbi.lock().unwrap();
        wbi.img_key = "a".repeat(32);
        wbi.sub_key = "b".repeat(32);
        wbi.generation = 1;
    }

    #[test]
    fn wbi_query_encoding_matches_go_vector() {
        let values = BTreeMap::from([
            (
                String::from("ua"),
                String::from("Mozilla/5.0 (Windows NT 10.0)"),
            ),
            (String::from("room_id"), String::from("23612045")),
        ]);
        assert_eq!(
            encode_query_values(&values),
            "room_id=23612045&ua=Mozilla%2F5.0%20%28Windows%20NT%2010.0%29"
        );
        assert_eq!(
            wbi_signing_query(&values),
            "room_id=23612045&ua=Mozilla%2F5.0%20Windows%20NT%2010.0"
        );
        assert_eq!(encode_wbi("!*'()~"), "%21%2A%27%28%29~");
    }

    #[test]
    fn task_id_normalization_preserves_discovery_order() {
        assert_eq!(
            normalized_task_ids(&[" second ".into(), "first".into(), "second".into()]),
            vec!["second", "first"]
        );
    }

    fn eva_html(payload: Value) -> String {
        format!("window.__BILIACT_EVAPAGEDATA__ = {payload}")
    }

    #[test]
    fn layer_tree_tasklist_is_discovered_without_tab_panel() {
        let html = eva_html(json!({
            "activatedLayerId": null,
            "layerTree": [{
                "slots": [{
                    "children": [{
                        "props": {
                            "tasklist": [
                                {
                                    "taskId": "6ERAcwloghvp4i00",
                                    "taskName": "观看直播60分钟",
                                    "checkpoints": [{
                                        "awardsid": "5ERAnwloghve5k00",
                                        "ztasksid": "6ERAcwloghvp4i00"
                                    }]
                                },
                                {
                                    "taskId": "6ERAcwloghvolb00",
                                    "taskName": "观看直播120分钟",
                                    "checkpoints": [{
                                        "awardsid": "5ERAnwloghvw4400",
                                        "ztasksid": "6ERAcwloghvolb00"
                                    }]
                                }
                            ]
                        }
                    }]
                }]
            }]
        }));
        let (ids, checkpoints) = extract_task_scope_from_page(&html).unwrap();
        assert_eq!(ids, vec!["6ERAcwloghvp4i00", "6ERAcwloghvolb00"]);
        assert!(checkpoints["6ERAcwloghvp4i00"]
            .checkpoint_ids
            .contains("6ERAcwloghvp4i00"));
        assert_eq!(
            checkpoints["6ERAcwloghvp4i00"]
                .reward_ids_by_checkpoint
                .get("6ERAcwloghvp4i00")
                .map(String::as_str),
            Some("5ERAnwloghve5k00")
        );
        assert!(checkpoints["6ERAcwloghvolb00"]
            .checkpoint_ids
            .contains("6ERAcwloghvolb00"));
        assert_eq!(
            checkpoints["6ERAcwloghvolb00"]
                .reward_ids_by_checkpoint
                .get("6ERAcwloghvolb00")
                .map(String::as_str),
            Some("5ERAnwloghvw4400")
        );
    }

    #[test]
    fn no_reward_task_is_kept_as_progress_only() {
        let html = eva_html(json!({
            "layerTree": [{
                "props": {
                    "tasklist": [{
                        "taskId": "timer-task",
                        "taskDes": "仅记录累计时长，无其他奖励",
                        "checkpoints": [{
                            "awardsid": "reward-id",
                            "ztasksid": "timer-task"
                        }]
                    }]
                }
            }]
        }));
        let (ids, scopes) = extract_task_scope_from_page(&html).unwrap();
        assert_eq!(ids, vec!["timer-task"]);
        assert!(!scopes["timer-task"].rewardable);
        assert!(scopes["timer-task"].checkpoint_ids.is_empty());
        assert!(scopes["timer-task"].reward_ids_by_checkpoint.is_empty());
    }

    #[test]
    fn tab_panel_scope_still_ignores_other_tabs() {
        let html = eva_html(json!({
            "activatedTabPanelId": "today",
            "children": [
                {"id": "today", "props": {"tasklist": [{"taskId": "today-task"}]}},
                {"id": "yesterday", "props": {"tasklist": [{"taskId": "old-task"}]}}
            ]
        }));
        let (ids, _) = extract_task_scope_from_page(&html).unwrap();
        assert_eq!(ids, vec!["today-task"]);
    }

    #[test]
    fn multi_day_eva_tabs_selects_panel_for_current_date_when_activated_tab_is_stale() {
        let html = eva_html(json!({
            "layerTree": [{
                "slots": [{
                    "children": [
                        {
                            "name": "EvaText",
                            "version": "1.0.27",
                            "props": {
                                "content": "本次活动时间为12月02日-12月06日 直播时间内"
                            }
                        },
                        {
                            "name": "EraTasklistPc",
                            "props": {
                                "tasklist": [{
                                    "taskId": "timer-outside",
                                    "taskName": "计时器",
                                    "taskDes": "计时器仅用于每日观赛计时  每日00：00刷新"
                                }]
                            }
                        },
                        {
                            "name": "EvaTabs",
                            "props": {
                                "activatedTabPanelId": "panel-day12"
                            },
                            "slots": [{
                                "children": [
                                    {
                                        "name": "EvaTabs.Panel",
                                        "props": {
                                            "id": "panel-day12",
                                            "tabItem": {
                                                "tabItemProps": { "textContent": { "content": "DAY1-2" } },
                                                "activatedTabItemProps": { "textContent": { "content": "DAY1-2" } }
                                            }
                                        },
                                        "slots": [{
                                            "children": [{
                                                "props": {
                                                    "tasklist": [
                                                        { "taskId": "day12-a", "taskName": "DAY1-2观看直播" },
                                                        { "taskId": "day12-b", "taskName": "DAY1-2观看直播" }
                                                    ]
                                                }
                                            }]
                                        }]
                                    },
                                    {
                                        "name": "EvaTabs.Panel",
                                        "props": {
                                            "id": "panel-day3",
                                            "tabItem": {
                                                "tabItemProps": { "textContent": { "content": "DAY3" } },
                                                "activatedTabItemProps": { "textContent": { "content": "DAY3" } }
                                            }
                                        },
                                        "slots": [{
                                            "children": [{
                                                "props": {
                                                    "tasklist": [{
                                                        "taskId": "day3-task",
                                                        "taskName": "DAY3观看直播",
                                                        "checkpoints": [{
                                                            "awardsid": "reward-day3",
                                                            "ztasksid": "cp-day3"
                                                        }]
                                                    }]
                                                }
                                            }]
                                        }]
                                    },
                                    {
                                        "name": "EvaTabs.Panel",
                                        "props": {
                                            "id": "panel-day4",
                                            "tabItem": {
                                                "tabItemProps": { "textContent": { "content": "DAY4" } }
                                            }
                                        },
                                        "slots": [{
                                            "children": [{
                                                "props": {
                                                    "tasklist": [
                                                        { "taskId": "day4-a", "taskName": "DAY4观看直播" },
                                                        { "taskId": "day4-b", "taskName": "DAY4观看直播" }
                                                    ]
                                                }
                                            }]
                                        }]
                                    },
                                    {
                                        "name": "EvaTabs.Panel",
                                        "props": {
                                            "id": "panel-day5",
                                            "tabItem": {
                                                "tabItemProps": { "textContent": { "content": "DAY5" } }
                                            }
                                        },
                                        "slots": [{
                                            "children": [{
                                                "props": {
                                                    "tasklist": [{ "taskId": "day5-a", "taskName": "DAY5观看直播" }]
                                                }
                                            }]
                                        }]
                                    }
                                ]
                            }]
                        }
                    ]
                }]
            }]
        }));

        let d = |y, m, day| NaiveDate::from_ymd_opt(y, m, day).unwrap();
        assert_eq!(
            extract_task_scope_from_page_on(&html, d(2026, 12, 2))
                .unwrap()
                .0,
            vec!["day12-a", "day12-b"]
        );
        assert_eq!(
            extract_task_scope_from_page_on(&html, d(2026, 12, 3))
                .unwrap()
                .0,
            vec!["day12-a", "day12-b"]
        );
        let (day3_ids, day3_scopes) =
            extract_task_scope_from_page_on(&html, d(2026, 12, 4)).unwrap();
        assert_eq!(day3_ids, vec!["day3-task"]);
        assert!(day3_scopes["day3-task"].rewardable);
        assert!(day3_scopes["day3-task"].checkpoint_ids.contains("cp-day3"));
        assert_eq!(
            day3_scopes["day3-task"]
                .reward_ids_by_checkpoint
                .get("cp-day3")
                .map(String::as_str),
            Some("reward-day3")
        );
        assert_eq!(
            extract_task_scope_from_page_on(&html, d(2026, 12, 5))
                .unwrap()
                .0,
            vec!["day4-a", "day4-b"]
        );
        assert_eq!(
            extract_task_scope_from_page_on(&html, d(2026, 12, 6))
                .unwrap()
                .0,
            vec!["day5-a"]
        );
        // Before/after the activity range, fall back to activatedTabPanelId.
        assert_eq!(
            extract_task_scope_from_page_on(&html, d(2026, 12, 1))
                .unwrap()
                .0,
            vec!["day12-a", "day12-b"]
        );
        assert_eq!(
            extract_task_scope_from_page_on(&html, d(2026, 12, 7))
                .unwrap()
                .0,
            vec!["day12-a", "day12-b"]
        );
    }

    #[test]
    fn explicit_date_tabs_select_today_panel_without_activity_range() {
        let html = eva_html(json!({
            "props": { "activatedTabPanelId": "p1" },
            "slots": [{
                "children": [
                    {
                        "props": {
                            "id": "p1",
                            "tabItem": { "tabItemProps": { "textContent": { "content": "12月2日-12月3日" } } },
                            "tasklist": [{ "taskId": "t-1202" }]
                        }
                    },
                    {
                        "props": {
                            "id": "p2",
                            "tabItem": { "tabItemProps": { "textContent": { "content": "12月4日" } } },
                            "tasklist": [{ "taskId": "t-1204" }]
                        }
                    },
                    {
                        "props": {
                            "id": "p3",
                            "tabItem": { "tabItemProps": { "textContent": { "content": "12.05" } } },
                            "tasklist": [{ "taskId": "t-1205" }]
                        }
                    },
                    {
                        "props": {
                            "id": "p4",
                            "tabItem": { "tabItemProps": { "textContent": { "content": "12/06" } } },
                            "tasklist": [{ "taskId": "t-1206" }]
                        }
                    }
                ]
            }]
        }));
        let d = |y, m, day| NaiveDate::from_ymd_opt(y, m, day).unwrap();
        assert_eq!(
            extract_task_scope_from_page_on(&html, d(2026, 12, 3))
                .unwrap()
                .0,
            vec!["t-1202"]
        );
        assert_eq!(
            extract_task_scope_from_page_on(&html, d(2026, 12, 4))
                .unwrap()
                .0,
            vec!["t-1204"]
        );
        assert_eq!(
            extract_task_scope_from_page_on(&html, d(2026, 12, 5))
                .unwrap()
                .0,
            vec!["t-1205"]
        );
        assert_eq!(
            extract_task_scope_from_page_on(&html, d(2026, 12, 6))
                .unwrap()
                .0,
            vec!["t-1206"]
        );
    }

    #[test]
    fn cross_year_activity_date_range_and_image_only_tabs_resolve_today() {
        let html = eva_html(json!({
            "layerTree": [{
                "slots": [{
                    "children": [
                        { "props": { "content": "活动时间：12月30日-1月2日" } },
                        {
                            "props": { "activatedTabPanelId": "p1" },
                            "slots": [{
                                "children": [
                                    {
                                        "props": {
                                            "id": "p1",
                                            "tasklist": [{ "taskId": "d1", "taskName": "DAY1观看直播" }]
                                        }
                                    },
                                    {
                                        "props": {
                                            "id": "p2",
                                            "tasklist": [{ "taskId": "d2", "taskName": "DAY2观看直播" }]
                                        }
                                    },
                                    {
                                        "props": {
                                            "id": "p3",
                                            "tasklist": [{ "taskId": "d3", "taskName": "DAY3观看直播" }]
                                        }
                                    },
                                    {
                                        "props": {
                                            "id": "p4",
                                            "tasklist": [{ "taskId": "d4", "taskName": "DAY4观看直播" }]
                                        }
                                    }
                                ]
                            }]
                        }
                    ]
                }]
            }]
        }));
        let d = |y, m, day| NaiveDate::from_ymd_opt(y, m, day).unwrap();
        assert_eq!(
            extract_task_scope_from_page_on(&html, d(2026, 12, 31))
                .unwrap()
                .0,
            vec!["d2"]
        );
        assert_eq!(
            extract_task_scope_from_page_on(&html, d(2027, 1, 1))
                .unwrap()
                .0,
            vec!["d3"]
        );
        assert_eq!(
            extract_task_scope_from_page_on(&html, d(2027, 1, 2))
                .unwrap()
                .0,
            vec!["d4"]
        );
    }

    #[test]
    fn timer_only_description_is_kept_as_progress_only() {
        let html = eva_html(json!({
            "layerTree": [{
                "props": {
                    "tasklist": [{
                        "taskId": "daily-timer",
                        "taskName": "计时器",
                        "taskDes": "计时器仅用于每日观赛计时  每日00：00刷新",
                        "checkpoints": [{
                            "awardsid": "1",
                            "ztasksid": "daily-timer-cp"
                        }]
                    }]
                }
            }]
        }));
        let (ids, scopes) = extract_task_scope_from_page(&html).unwrap();
        assert_eq!(ids, vec!["daily-timer"]);
        assert!(!scopes["daily-timer"].rewardable);
        assert!(scopes["daily-timer"].checkpoint_ids.is_empty());
    }

    #[test]
    fn decorative_tabs_without_tasklist_do_not_shadow_drop_tabs() {
        let html = eva_html(json!({
            "layerTree": [{
                "slots": [{
                    "children": [
                        {
                            "name": "EvaTabs",
                            "props": { "activatedTabPanelId": "schedule-1" },
                            "slots": [{
                                "children": [{ "props": { "id": "schedule-1", "content": "赛程" } }]
                            }]
                        },
                        {
                            "name": "EvaTabs",
                            "props": { "activatedTabPanelId": "drops-1" },
                            "slots": [{
                                "children": [{
                                    "props": {
                                        "id": "drops-1",
                                        "tasklist": [{ "taskId": "real-drop" }]
                                    }
                                }]
                            }]
                        }
                    ]
                }]
            }]
        }));
        let (ids, _) = extract_task_scope_from_page(&html).unwrap();
        assert_eq!(ids, vec!["real-drop"]);
    }

    #[test]
    fn x25kn_hmac_chain_matches_go_vector() {
        let signature = build_x25kn_signature(
            &X25knSignaturePayload {
                platform: "web",
                parent_id: 1,
                area_id: 2,
                seq_id: 3,
                room_id: 4,
                buvid: "buvid".into(),
                uuid: "uuid",
                ets: 5,
                time: 60,
                ts: 6,
            },
            "fixed-test-secret",
            &[2, 5],
        )
        .unwrap();
        assert_eq!(signature, "faf0d72efe229e16365f100183b32d3da96d58b9e2ea9767efb681f2d012803504a1de6975a1c8f067ddf079071835c0");
    }

    #[test]
    fn missing_live_buvid_is_literal_null() {
        let client = BiliClient::for_test(Client::new(), HashMap::new(), "http://localhost");
        assert_eq!(client.live_trace_buvid(), "null");
    }

    #[test]
    fn malformed_secret_rules_are_rejected() {
        for value in [json!(["bad"]), json!([6]), json!(null), json!("not-array")] {
            assert!(strict_secret_rules(Some(&value)).is_err());
        }
    }

    #[test]
    fn mismatched_room_is_rejected() {
        assert!(find_room_base_info(Some(&json!({"999":{"room_id":999}})), 23612045).is_none());
    }

    #[tokio::test]
    async fn concurrent_wbi_refresh_uses_one_nav_request() {
        let calls = Arc::new(AtomicUsize::new(0));
        let server_calls = calls.clone();
        let router = Router::new().route(
            "/nav",
            get(move || {
                let calls = server_calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Json(json!({"code":0,"data":{"isLogin":true,"wbi_img":{
                        "img_url":format!("https://i.test/{}.png", "a".repeat(32)),
                        "sub_url":format!("https://i.test/{}.png", "b".repeat(32))
                    }}}))
                }
            }),
        );
        let base = test_server(router).await;
        let client = Arc::new(BiliClient::for_test(Client::new(), test_cookies(), &base));
        let cancel = CancellationToken::new();
        let mut tasks = Vec::new();
        for _ in 0..50 {
            let client = client.clone();
            let cancel = cancel.clone();
            tasks.push(tokio::spawn(
                async move { client.ensure_wbi(&cancel).await },
            ));
        }
        for task in tasks {
            task.await.unwrap().unwrap();
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn received_http_errors_are_not_retried_and_reward_post_is_sent_once() {
        #[derive(Clone)]
        struct Counts {
            get: Arc<AtomicUsize>,
            post: Arc<AtomicUsize>,
        }
        async fn rejected_get(State(counts): State<Counts>) -> impl IntoResponse {
            counts.get.fetch_add(1, Ordering::SeqCst);
            (StatusCode::SERVICE_UNAVAILABLE, "do not retry status")
        }
        async fn rejected_post(State(counts): State<Counts>) -> impl IntoResponse {
            counts.post.fetch_add(1, Ordering::SeqCst);
            (StatusCode::SERVICE_UNAVAILABLE, "no retry")
        }
        let counts = Counts {
            get: Arc::new(AtomicUsize::new(0)),
            post: Arc::new(AtomicUsize::new(0)),
        };
        let router = Router::new()
            .route("/nav", get(rejected_get))
            .route("/receive", post(rejected_post))
            .with_state(counts.clone());
        let base = test_server(router).await;
        let client = BiliClient::for_test(Client::new(), test_cookies(), &base);
        let cancel = CancellationToken::new();
        let nav_error = client
            .request_json(
                &cancel,
                Method::GET,
                format!("{base}/nav"),
                &BTreeMap::new(),
                None,
                None,
                &BTreeMap::new(),
            )
            .await
            .unwrap_err();
        assert!(nav_error.to_string().contains("HTTP 503"));
        let error = client
            .request_json(
                &cancel,
                Method::POST,
                format!("{base}/receive"),
                &BTreeMap::new(),
                None,
                Some(BTreeMap::new()),
                &BTreeMap::new(),
            )
            .await
            .unwrap_err();
        assert!(error.to_string().contains("HTTP 503"));
        assert_eq!(counts.get.load(Ordering::SeqCst), 1);
        assert_eq!(counts.post.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn signed_post_wbi_failure_is_never_replayed() {
        let calls = Arc::new(AtomicUsize::new(0));
        let server_calls = calls.clone();
        let router = Router::new().route(
            "/receive",
            post(move || {
                let calls = server_calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Json(json!({"code":-403,"message":"invalid w_rid"}))
                }
            }),
        );
        let base = test_server(router).await;
        let client = BiliClient::for_test(Client::new(), test_cookies(), &base);
        install_wbi(&client);
        let payload = client
            .signed_request(
                &CancellationToken::new(),
                Method::POST,
                &format!("{base}/receive"),
                &BTreeMap::new(),
                None,
                Some(BTreeMap::new()),
                &BTreeMap::new(),
            )
            .await
            .unwrap();
        assert_eq!(payload_code(&payload), "-403");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let wbi = client.wbi.lock().unwrap();
        assert!(wbi.img_key.is_empty() && wbi.sub_key.is_empty());
    }

    #[test]
    fn stale_wbi_generation_cannot_clear_new_keys() {
        let client = BiliClient::for_test(Client::new(), test_cookies(), "http://localhost");
        {
            let mut wbi = client.wbi.lock().unwrap();
            wbi.img_key = "old-img".into();
            wbi.sub_key = "old-sub".into();
            wbi.generation = 4;
        }
        let (_, old_generation) = client.sign_wbi(&BTreeMap::new()).unwrap();
        {
            let mut wbi = client.wbi.lock().unwrap();
            wbi.img_key = "new-img".into();
            wbi.sub_key = "new-sub".into();
            wbi.generation = 5;
        }
        client.clear_wbi_if_generation(old_generation);
        let wbi = client.wbi.lock().unwrap();
        assert_eq!(
            (&wbi.img_key, &wbi.sub_key),
            (&"new-img".to_string(), &"new-sub".to_string())
        );
    }

    #[tokio::test]
    async fn trace_requests_use_null_buvid_and_advance_missing_timestamp() {
        #[derive(Clone, Default)]
        struct TraceCapture(Arc<std::sync::Mutex<Vec<HashMap<String, String>>>>);
        async fn enter(
            State(capture): State<TraceCapture>,
            Query(query): Query<HashMap<String, String>>,
        ) -> Json<Value> {
            capture.0.lock().unwrap().push(query);
            Json(
                json!({"code":0,"data":{"heartbeat_interval":60,"timestamp":100,"secret_key":"secret","secret_rule":[2]}}),
            )
        }
        async fn heartbeat(
            State(capture): State<TraceCapture>,
            Query(query): Query<HashMap<String, String>>,
        ) -> Json<Value> {
            capture.0.lock().unwrap().push(query);
            Json(json!({"code":0,"data":{"heartbeat_interval":55}}))
        }
        let capture = TraceCapture::default();
        let router = Router::new()
            .route("/E", post(enter))
            .route("/X", post(heartbeat))
            .with_state(capture.clone());
        let base = test_server(router).await;
        let client = BiliClient::for_test(Client::new(), test_cookies(), &base);
        install_wbi(&client);
        let room = LiveRoomInfo {
            room_id: 4,
            ruid: 9,
            parent_area_id: 1,
            area_id: 2,
            live_status: 1,
        };
        let cancel = CancellationToken::new();
        let state = client.trace_enter(&cancel, &room, "uuid").await.unwrap();
        let next = client.trace_heartbeat(&cancel, &state).await.unwrap();
        assert_eq!((next.seq, next.timestamp), (1, 160));
        assert_eq!(next.heartbeat_interval, Duration::from_secs(55));
        let captured = capture.0.lock().unwrap();
        assert_eq!(captured.len(), 2);
        for request in captured.iter() {
            assert_eq!(
                serde_json::from_str::<Vec<String>>(&request["device"]).unwrap(),
                vec!["null", "uuid"]
            );
        }
        assert_eq!(captured[1]["trackid"], "-999998");
    }

    #[tokio::test]
    async fn heartbeat_rejects_explicit_empty_secret_rule() {
        let router = Router::new().route(
            "/X",
            post(|| async { Json(json!({"code":0,"data":{"timestamp":200,"secret_rule":[]}})) }),
        );
        let base = test_server(router).await;
        let client = BiliClient::for_test(Client::new(), test_cookies(), &base);
        install_wbi(&client);
        let state = TraceState {
            room: LiveRoomInfo {
                room_id: 4,
                ruid: 9,
                parent_area_id: 1,
                area_id: 2,
                live_status: 1,
            },
            page_uuid: "uuid".into(),
            seq: 0,
            timestamp: 100,
            heartbeat_interval: Duration::from_secs(60),
            secret_key: "secret".into(),
            secret_rule: vec![2],
        };
        assert!(client
            .trace_heartbeat(&CancellationToken::new(), &state)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn zero_local_interval_uses_safe_sixty_second_fallback() {
        let captured_time = Arc::new(std::sync::Mutex::new(String::new()));
        let server_time = captured_time.clone();
        let router = Router::new().route(
            "/X",
            post(move |Query(query): Query<HashMap<String, String>>| {
                let time = server_time.clone();
                async move {
                    *time.lock().unwrap() = query.get("time").cloned().unwrap_or_default();
                    Json(json!({"code":0,"data":{}}))
                }
            }),
        );
        let base = test_server(router).await;
        let client = BiliClient::for_test(Client::new(), test_cookies(), &base);
        install_wbi(&client);
        let state = TraceState {
            room: LiveRoomInfo {
                room_id: 4,
                ruid: 9,
                parent_area_id: 1,
                area_id: 2,
                live_status: 1,
            },
            page_uuid: "uuid".into(),
            seq: 0,
            timestamp: 100,
            heartbeat_interval: Duration::ZERO,
            secret_key: "secret".into(),
            secret_rule: vec![2],
        };
        let next = client
            .trace_heartbeat(&CancellationToken::new(), &state)
            .await
            .unwrap();
        assert_eq!(&*captured_time.lock().unwrap(), "60");
        assert_eq!(next.timestamp, 160);
    }

    #[test]
    fn reward_validation_rejects_missing_fields_and_task_mismatch() {
        let info = RewardInfo {
            task_id: "cp".into(),
            task_name: "watch".into(),
            status: 0,
            message: String::new(),
            activity_id: String::new(),
            activity_name: String::new(),
            reward_name: String::new(),
        };
        assert!(validate_claimable_reward(&info).is_err());
        let payload = json!({"data":{"mid":496836187}});
        assert_eq!(uid_from_nav(&payload).unwrap(), "496836187");
    }
}
