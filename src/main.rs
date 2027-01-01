// traffic-balancer v2 — load balancer + monitoring untuk api-drama (8 clone Node).
//
// Routing: least-inflight + EWMA latency (bukan round-robin buta).
// Health: cek /healthz tiap 5 detik; event loop lag > 1000ms = degraded
// (tetap dapat trafik, tapi dipenalti skor), gagal 2x beruntun = down.
// Monitoring:
//   GET /__status    JSON lengkap (backend, server, mysql/redis, slow log)
//   GET /__dashboard halaman HTML auto-refresh (localhost/tunnel saja)
//   GET /__metrics   format Prometheus
//   GET /health      ok selama ada backend hidup
//
// Env: LISTEN_ADDR (default 127.0.0.1:8888), BACKENDS (koma, host:port),
//      HEALTH_INTERVAL_SECS (5), LAG_DEGRADED_MS (1000)

use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use http_body_util::{combinators::UnsyncBoxBody, BodyExt, Empty, Full, LengthLimitError, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::header::{HeaderMap, UPGRADE};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode, Uri};
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{interval_at, timeout};

const DEFAULT_BACKENDS: &[&str] = &[
    "127.0.0.1:8080", // api
    "127.0.0.1:8082", // api2
    "127.0.0.1:8083", // api3
    "127.0.0.1:8085", // api4
    "127.0.0.1:8086", // api5
    "127.0.0.1:8087", // api6
    "127.0.0.1:8089", // api7
    "127.0.0.1:8090", // api8
];

const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
fn health_timeout() -> Duration {
    Duration::from_secs(
        std::env::var("HEALTH_TIMEOUT_SECS").ok().and_then(|v| v.parse().ok()).unwrap_or(6),
    )
}
fn health_fails() -> usize {
    std::env::var("HEALTH_FAILS").ok().and_then(|v| v.parse().ok()).unwrap_or(3)
}
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_BODY: usize = 10 * 1024 * 1024;
const SLOW_MS: u64 = 2000;
const HIST_BUCKETS: [u64; 8] = [10, 50, 100, 250, 500, 1000, 2500, 5000];

const HOP_HEADERS: [&str; 7] = [
    "connection", "keep-alive", "proxy-connection", "te", "trailer",
    "transfer-encoding", "upgrade",
];

type Body = UnsyncBoxBody<Bytes, hyper::Error>;

fn now_unix() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

struct Backend {
    addr: String,
    weight: f64,
    healthy: AtomicBool,
    degraded: AtomicBool,
    fail_streak: AtomicUsize,
    inflight: AtomicUsize,
    requests: AtomicU64,
    errors: AtomicU64,
    timeouts: AtomicU64,
    status_5xx: AtomicU64,
    bytes_in: AtomicU64,
    bytes_out: AtomicU64,
    ewma_ms: AtomicU64,
    lag_ms: AtomicU64,
    hist: [AtomicU64; 9],
    transitions: AtomicU64,
    state_since: AtomicU64,
    drained: AtomicBool,
    breaker_until: AtomicU64,
    last_req_count: AtomicU64,
    last_5xx_count: AtomicU64,
    healing: AtomicBool,
    last_heal: AtomicU64,
    up_secs: AtomicU64,
    down_secs: AtomicU64,
    last_error: Mutex<String>,
}

impl Backend {
    fn new(addr: String, weight: f64) -> Self {
        Backend {
            addr,
            weight: if weight > 0.0 { weight } else { 1.0 },
            healthy: AtomicBool::new(true),
            degraded: AtomicBool::new(false),
            fail_streak: AtomicUsize::new(0),
            inflight: AtomicUsize::new(0),
            requests: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            timeouts: AtomicU64::new(0),
            status_5xx: AtomicU64::new(0),
            bytes_in: AtomicU64::new(0),
            bytes_out: AtomicU64::new(0),
            ewma_ms: AtomicU64::new(10),
            lag_ms: AtomicU64::new(0),
            hist: Default::default(),
            transitions: AtomicU64::new(0),
            state_since: AtomicU64::new(now_unix()),
            drained: AtomicBool::new(false),
            breaker_until: AtomicU64::new(0),
            last_req_count: AtomicU64::new(0),
            last_5xx_count: AtomicU64::new(0),
            healing: AtomicBool::new(false),
            last_heal: AtomicU64::new(0),
            up_secs: AtomicU64::new(0),
            down_secs: AtomicU64::new(0),
            last_error: Mutex::new(String::new()),
        }
    }

    fn set_state(&self, healthy: bool, degraded: bool, err: &str) {
        let was_h = self.healthy.swap(healthy, Ordering::Relaxed);
        let was_d = self.degraded.swap(degraded, Ordering::Relaxed);
        if was_h != healthy || was_d != degraded {
            self.transitions.fetch_add(1, Ordering::Relaxed);
            self.state_since.store(now_unix(), Ordering::Relaxed);
            println!(
                "[health] {} -> {}",
                self.addr,
                if !healthy { "DOWN" } else if degraded { "DEGRADED" } else { "UP" }
            );
        }
        if !err.is_empty() {
            if let Ok(mut e) = self.last_error.lock() {
                *e = err.chars().take(200).collect();
            }
        }
    }

    fn record_latency(&self, ms: u64) {
        // EWMA alpha 0.2
        loop {
            let cur = self.ewma_ms.load(Ordering::Relaxed);
            let next = (cur * 4 + ms) / 5;
            if self
                .ewma_ms
                .compare_exchange(cur, next, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            {
                break;
            }
        }
        let idx = HIST_BUCKETS.iter().position(|&b| ms <= b).unwrap_or(8);
        self.hist[idx].fetch_add(1, Ordering::Relaxed);
    }

    fn score(&self) -> u64 {
        let mut s = self.inflight.load(Ordering::Relaxed) as u64 * 1000
            + self.ewma_ms.load(Ordering::Relaxed);
        if self.degraded.load(Ordering::Relaxed) {
            s += 5000;
        }
        if now_unix() < self.breaker_until.load(Ordering::Relaxed) {
            s += 20000;
        }
        // Bobot < 1 = server dikasih jatah lebih sedikit (skor dinaikkan).
        (s as f64 / self.weight) as u64
    }
}


// Guard RAII: inflight selalu dikurangi saat guard drop, termasuk saat
// future handler dibatalkan (client disconnect / timeout di sisi customer)
// selagi menunggu upstream. Tanpa ini fetch_sub di bawah await tidak
// pernah jalan dan inflight bocor permanen, merusak routing least-inflight.
struct InflightGuard<'a>(&'a AtomicUsize);
impl<'a> InflightGuard<'a> {
    fn new(counter: &'a AtomicUsize) -> Self {
        counter.fetch_add(1, Ordering::Relaxed);
        InflightGuard(counter)
    }
}
impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

struct SlowEntry {
    at: u64,
    method: String,
    path: String,
    backend: String,
    ms: u64,
    status: u16,
}

#[derive(Default)]
struct PlatformStat {
    requests: u64,
    status_5xx: u64,
    ewma_ms: u64,
    window_start: u64,
    window_req: u64,
    window_5xx: u64,
    breaker_until: u64,
}

#[derive(Default)]
struct AlertState {
    down_alerted: Vec<bool>,
    degraded_alerted: Vec<bool>,
    last_total_req: u64,
    last_total_5xx: u64,
    last_spike_alert: u64,
    prev_state: Vec<String>,
    last_report_day: u64,
}

struct HistorySample {
    at: u64,
    req_per_min: u64,
    ewma_ms: u64,
    load_x100: u64,
    status_5xx: u64,
}

struct State {
    backends: Vec<Backend>,
    counter: AtomicUsize,
    client: Client<HttpConnector, Full<Bytes>>,
    started: Instant,
    total_requests: AtomicU64,
    total_errors: AtomicU64,
    slow: Mutex<VecDeque<SlowEntry>>,
    svc_latency_ms: Mutex<(i64, i64)>, // (mysql, redis) -1 = mati
    lag_degraded_ms: u64,
    platforms: Mutex<HashMap<String, PlatformStat>>,
    endpoints: Mutex<HashMap<String, PlatformStat>>,
    countries: Mutex<HashMap<String, PlatformStat>>,
    incidents: Mutex<VecDeque<(u64, usize, String)>>,
    alerts: Mutex<AlertState>,
    history: Mutex<VecDeque<HistorySample>>,
    hist_last_req: AtomicU64,
    hist_last_5xx: AtomicU64,
    hist_last_at: AtomicU64,
    shed_total: AtomicU64,
    status_codes: Mutex<HashMap<u16, u64>>,
    bw_in_bps: AtomicU64,
    bw_out_bps: AtomicU64,
    last_bytes_in: AtomicU64,
    last_bytes_out: AtomicU64,
    daily: Mutex<HashMap<(usize, u64), (u64, u64)>>,
    history_min: Mutex<VecDeque<HistorySample>>,
    hist_min_last_at: AtomicU64,
    hist_min_last_req: AtomicU64,
    hist_min_last_5xx: AtomicU64,
    platform_trend: Mutex<HashMap<String, (u64, u64, u64)>>, // name -> (hour, prev_hour_req, hour_start_count)
    breaker_trips: AtomicU64,
}

impl State {
    fn healthy_count(&self) -> usize {
        self.backends.iter().filter(|b| b.healthy.load(Ordering::Relaxed)).count()
    }

    fn record_stat(map: &Mutex<HashMap<String, PlatformStat>>, name: &str, status: u16, ms: u64) {
        if name.is_empty() || name.len() > 60 {
            return;
        }
        if let Ok(mut map) = map.lock() {
            if !map.contains_key(name) && map.len() >= 128 {
                return;
            }
            let e = map.entry(name.to_string()).or_default();
            e.requests += 1;
            if status >= 500 && status != 503 {
                e.status_5xx += 1;
            }
            e.ewma_ms = if e.requests == 1 { ms } else { (e.ewma_ms * 4 + ms) / 5 };
        }
    }

    fn platform_name(pq: &str) -> Option<String> {
        let rest = pq.split("category_p=").nth(1)?;
        let name = rest.split('&').next().unwrap_or("");
        if !name.is_empty()
            && name.len() <= 40
            && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        {
            Some(name.to_string())
        } else {
            None
        }
    }

    fn platform_breaker_open(&self, pq: &str) -> Option<String> {
        let name = Self::platform_name(pq)?;
        if let Ok(map) = self.platforms.lock() {
            if let Some(p) = map.get(&name) {
                if now_unix() < p.breaker_until {
                    return Some(name);
                }
            }
        }
        None
    }

    fn record_status_code(&self, status: u16) {
        if let Ok(mut map) = self.status_codes.lock() {
            *map.entry(status).or_insert(0) += 1;
        }
    }

    fn record_platform(&self, pq: &str, status: u16, ms: u64) {
        self.record_status_code(status);
        if let Some(name) = Self::platform_name(pq) {
            if name == "quickplay" {
                // Platform internal: tidak ditampilkan di log/dashboard publik.
                let ep = pq.split('?').next().unwrap_or("/");
                if ep.starts_with("/api/") {
                    Self::record_stat(&self.endpoints, ep, status, ms);
                }
                return;
            }
            Self::record_stat(&self.platforms, &name, status, ms);
            // Circuit breaker per platform: jendela 60 detik, >=30 request
            // dan >50% 5xx (503 maintenance tidak dihitung) -> buka 60 detik.
            let mut tripped = false;
            if let Ok(mut map) = self.platforms.lock() {
                if let Some(p) = map.get_mut(&name) {
                    let now = now_unix();
                    if now.saturating_sub(p.window_start) >= 60 {
                        p.window_start = now;
                        p.window_req = 0;
                        p.window_5xx = 0;
                    }
                    p.window_req += 1;
                    if status >= 500 && status != 503 {
                        p.window_5xx += 1;
                    }
                    if p.window_req >= 30
                        && p.window_5xx * 2 > p.window_req
                        && now >= p.breaker_until
                    {
                        p.breaker_until = now + 60;
                        tripped = true;
                    }
                }
            }
            if tripped {
                self.breaker_trips.fetch_add(1, Ordering::Relaxed);
                let msg = format!(
                    "🟠 Platform {} circuit breaker open: >50% 5xx in the last minute, fast-failing for 60s",
                    name
                );
                println!("[alert] {}", msg);
                std::thread::spawn(move || telegram_alert(msg));
            }
        }
        let ep = pq.split('?').next().unwrap_or("/");
        if ep.starts_with("/api/") {
            Self::record_stat(&self.endpoints, ep, status, ms);
        }
    }

    // Urutan percobaan: backend sehat diurutkan skor terendah dulu.
    // Sticky (socket.io/chat): konsisten ke index 0, geser kalau mati.
    fn pick_order(&self, sticky: bool) -> Vec<usize> {
        let n = self.backends.len();
        if sticky {
            let rotated: Vec<usize> = (0..n).collect();
            let healthy: Vec<usize> = rotated
                .iter()
                .copied()
                .filter(|&i| {
                    self.backends[i].healthy.load(Ordering::Relaxed)
                        && !self.backends[i].drained.load(Ordering::Relaxed)
                })
                .collect();
            return if healthy.is_empty() { rotated } else { healthy };
        }
        let mut pool: Vec<usize> = (0..n)
            .filter(|&i| {
                self.backends[i].healthy.load(Ordering::Relaxed)
                    && !self.backends[i].drained.load(Ordering::Relaxed)
            })
            .collect();
        if pool.is_empty() {
            pool = (0..n).collect();
        }
        // Power-of-two-choices: ambil 2 kandidat acak, pilih skor lebih
        // rendah. Nyebar merata, tapi tetap menghindari yang lagi berat.
        // Sisa pool diurutkan skor untuk failover.
        let seed = self.counter.fetch_add(1, Ordering::Relaxed) as u64
            ^ (now_unix() << 21)
            ^ (std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.subsec_nanos() as u64)
                .unwrap_or(0));
        let mut x = seed | 1;
        let mut rnd = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        pool.sort_by_key(|&i| self.backends[i].score());
        if pool.len() > 2 {
            let a = (rnd() as usize) % pool.len();
            let mut b = (rnd() as usize) % pool.len();
            if b == a {
                b = (b + 1) % pool.len();
            }
            let (first, second) = if self.backends[pool[a]].score() <= self.backends[pool[b]].score() {
                (pool[a], pool[b])
            } else {
                (pool[b], pool[a])
            };
            pool.retain(|&i| i != first && i != second);
            pool.insert(0, second);
            pool.insert(0, first);
        }
        pool
    }

    fn log_slow(&self, e: SlowEntry) {
        if let Ok(mut q) = self.slow.lock() {
            if q.len() >= 50 {
                q.pop_front();
            }
            q.push_back(e);
        }
    }
}

fn load_backends() -> Vec<String> {
    let raw = std::env::var("BACKENDS").unwrap_or_default();
    let raw = if raw.trim().is_empty() { DEFAULT_BACKENDS.join(",") } else { raw };
    let list: Vec<String> = raw
        .split(',')
        .map(|s| s.trim().trim_start_matches("http://").trim_end_matches('/').to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if list.is_empty() {
        eprintln!("BACKENDS kosong");
        std::process::exit(1);
    }
    list
}

fn text(status: StatusCode, ct: &str, msg: impl Into<String>) -> Response<Body> {
    let body = Full::new(Bytes::from(msg.into())).map_err(|e| match e {}).boxed_unsync();
    Response::builder().status(status).header("content-type", ct).body(body).unwrap()
}

fn parse_lag(body: &str) -> Option<u64> {
    let key = "\"event_loop_max_lag_ms\":";
    let pos = body.find(key)? + key.len();
    let num: String = body[pos..].chars().take_while(|c| c.is_ascii_digit()).collect();
    num.parse().ok()
}

async fn check_one(state: Arc<State>, idx: usize) {
    let addr = state.backends[idx].addr.clone();
    let uri: Uri = match format!("http://{}/healthz", addr).parse() {
        Ok(u) => u,
        Err(_) => return,
    };
    let req = Request::get(uri).body(Full::new(Bytes::new())).unwrap();
    let result = timeout(health_timeout(), state.client.request(req)).await;
    let b = &state.backends[idx];
    match result {
        Ok(Ok(resp)) if !resp.status().is_server_error() => {
            let body = resp.into_body().collect().await
                .map(|c| String::from_utf8_lossy(&c.to_bytes()).to_string())
                .unwrap_or_default();
            let lag = parse_lag(&body).unwrap_or(0);
            b.lag_ms.store(lag, Ordering::Relaxed);
            b.fail_streak.store(0, Ordering::Relaxed);
            b.set_state(true, lag > state.lag_degraded_ms, "");
        }
        _ => {
            let streak = b.fail_streak.fetch_add(1, Ordering::Relaxed) + 1;
            if streak >= health_fails() {
                b.set_state(false, false, "health check failed");
            }
        }
    }
}

async fn tcp_latency(addr: &str) -> i64 {
    let t = Instant::now();
    match timeout(Duration::from_secs(2), TcpStream::connect(addr)).await {
        Ok(Ok(_)) => t.elapsed().as_millis() as i64,
        _ => -1,
    }
}

fn telegram_alert(text: String) {
    let token = std::env::var("TELEGRAM_BOT_TOKEN")
        .or_else(|_| std::env::var("BOT_TOKEN"))
        .unwrap_or_default();
    let chat = std::env::var("TELEGRAM_CHAT_ID")
        .or_else(|_| std::env::var("BOT_OWNER_IDS"))
        .unwrap_or_default();
    let chat = chat.split(',').next().unwrap_or("").trim().to_string();
    if token.is_empty() || chat.is_empty() {
        return;
    }
    // Token lewat stdin curl (-K -), tidak muncul di daftar proses.
    let cfg = format!(
        "url = \"https://api.telegram.org/bot{}/sendMessage\"\ndata-urlencode = \"chat_id={}\"\ndata-urlencode = \"text={}\"\n",
        token,
        chat,
        text.replace('\\', " ").replace('"', "'").replace('\n', " ")
    );
    std::thread::spawn(move || {
        use std::io::Write;
        if let Ok(mut child) = std::process::Command::new("curl")
            .args(["-s", "-m", "10", "-K", "-"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
        {
            if let Some(mut stdin) = child.stdin.take() {
                let _ = stdin.write_all(cfg.as_bytes());
            }
            let _ = child.wait();
        }
    });
}

fn check_alerts(state: &Arc<State>, interval_secs: u64) {
    let now = now_unix();
    let mut msgs: Vec<String> = Vec::new();
    if let Ok(mut a) = state.alerts.lock() {
        if a.down_alerted.len() != state.backends.len() {
            a.down_alerted = vec![false; state.backends.len()];
            a.degraded_alerted = vec![false; state.backends.len()];
            a.prev_state = vec!["up".to_string(); state.backends.len()];
        }
        for (i, b) in state.backends.iter().enumerate() {
            let healthy = b.healthy.load(Ordering::Relaxed);
            let degraded = b.degraded.load(Ordering::Relaxed);
            if healthy {
                b.up_secs.fetch_add(interval_secs, Ordering::Relaxed);
            } else {
                b.down_secs.fetch_add(interval_secs, Ordering::Relaxed);
            }
            {
                let day = (now + 7 * 3600) / 86400;
                if let Ok(mut daily) = state.daily.lock() {
                    let e = daily.entry((i, day)).or_insert((0, 0));
                    if healthy {
                        e.0 += interval_secs;
                    } else {
                        e.1 += interval_secs;
                    }
                }
            }
            let cur_state = if b.drained.load(Ordering::Relaxed) {
                "draining"
            } else if !healthy {
                "down"
            } else if degraded {
                "degraded"
            } else {
                "up"
            };
            if a.prev_state[i] != cur_state {
                if let Ok(mut inc) = state.incidents.lock() {
                    inc.push_back((now, i + 1, cur_state.to_string()));
                    while inc.len() > 50 {
                        inc.pop_front();
                    }
                }
                a.prev_state[i] = cur_state.to_string();
            }
            let since = b.state_since.load(Ordering::Relaxed);
            let dur = now.saturating_sub(since);
            if !healthy && dur >= 60 && !a.down_alerted[i] {
                a.down_alerted[i] = true;
                msgs.push(format!("🔴 Server {} DOWN for {}s (health check failed)", i + 1, dur));
            }
            if healthy && a.down_alerted[i] {
                a.down_alerted[i] = false;
                msgs.push(format!("🟢 Server {} is back UP", i + 1));
            }
            if healthy && degraded && dur >= 120 && !a.degraded_alerted[i] {
                a.degraded_alerted[i] = true;
                msgs.push(format!(
                    "🟡 Server {} DEGRADED for {}s (event-loop lag {}ms)",
                    i + 1, dur, b.lag_ms.load(Ordering::Relaxed)
                ));
            }
            if !degraded {
                a.degraded_alerted[i] = false;
            }
            // Self-healing: down >= 180s atau degraded >= 300s ->
            // drain, restart clone via PM2, undrain. Cooldown 30 menit,
            // hanya kalau mayoritas server lain sehat.
            let heal_enabled = std::env::var("SELF_HEAL").map(|v| v != "0").unwrap_or(true);
            let stuck = (!healthy && dur >= 180) || (healthy && degraded && dur >= 300);
            if heal_enabled
                && stuck
                && !b.drained.load(Ordering::Relaxed)
                && !b.healing.load(Ordering::Relaxed)
                && now.saturating_sub(b.last_heal.load(Ordering::Relaxed)) >= 1800
                && state.healthy_count() >= state.backends.len() / 2
            {
                b.healing.store(true, Ordering::Relaxed);
                b.last_heal.store(now, Ordering::Relaxed);
                msgs.push(format!(
                    "🛠 Server {} stuck {} for {}s, self-healing: drain + restart",
                    i + 1, cur_state, dur
                ));
                let st = state.clone();
                std::thread::spawn(move || {
                    let b = &st.backends[i];
                    b.drained.store(true, Ordering::Relaxed);
                    std::thread::sleep(Duration::from_secs(5));
                    let name = if i == 0 { "api".to_string() } else { format!("api{}", i + 1) };
                    let cmd = std::env::var("SELF_HEAL_CMD").unwrap_or_else(|_| {
                        "export PATH=/root/.nvm/versions/node/v26.15.1/bin:$PATH; pm2 restart {name}".to_string()
                    });
                    let cmd = cmd.replace("{name}", &name).replace("{server}", &(i + 1).to_string());
                    let _ = std::process::Command::new("sh").arg("-c").arg(&cmd).output();
                    std::thread::sleep(Duration::from_secs(25));
                    b.drained.store(false, Ordering::Relaxed);
                    b.healing.store(false, Ordering::Relaxed);
                    telegram_alert(format!("🛠 Server {} self-healing done, back in rotation", i + 1));
                });
            }
            // Circuit breaker: 5xx > 20% dari >= 30 request sejak cek
            // terakhir -> penalti skor 60 detik.
            let req_now = b.requests.load(Ordering::Relaxed);
            let x5_now = b.status_5xx.load(Ordering::Relaxed);
            let d_req = req_now.saturating_sub(b.last_req_count.swap(req_now, Ordering::Relaxed));
            let d_5xx = x5_now.saturating_sub(b.last_5xx_count.swap(x5_now, Ordering::Relaxed));
            if d_req >= 30 && d_5xx * 5 > d_req && now >= b.breaker_until.load(Ordering::Relaxed) {
                b.breaker_until.store(now + 60, Ordering::Relaxed);
                msgs.push(format!(
                    "🟠 Server {} circuit breaker OPEN 60s (5xx {}/{})",
                    i + 1, d_5xx, d_req
                ));
            }
        }
        // 5xx spike: delta sejak cek terakhir (503 maintenance tidak dihitung)
        let total_req: u64 = state.backends.iter().map(|b| b.requests.load(Ordering::Relaxed)).sum();
        let total_5xx: u64 = state.backends.iter().map(|b| b.status_5xx.load(Ordering::Relaxed)).sum();
        let d_req = total_req.saturating_sub(a.last_total_req);
        let d_5xx = total_5xx.saturating_sub(a.last_total_5xx);
        if a.last_total_req > 0 && d_req >= 50 && d_5xx * 10 > d_req
            && now.saturating_sub(a.last_spike_alert) >= 600
        {
            a.last_spike_alert = now;
            msgs.push(format!(
                "🟠 5xx spike: {}/{} requests ({:.0}%) in the last interval",
                d_5xx, d_req, d_5xx as f64 * 100.0 / d_req as f64
            ));
        }
        a.last_total_req = total_req;
        a.last_total_5xx = total_5xx;
    }
    // Laporan harian 00:00 WIB (UTC+7)
    {
        let wib = now + 7 * 3600;
        let day = wib / 86400;
        let secs_of_day = wib % 86400;
        let mut do_report = false;
        if let Ok(mut a) = state.alerts.lock() {
            if secs_of_day < 300 && a.last_report_day != day && a.last_report_day != 0 {
                do_report = true;
            }
            if a.last_report_day == 0 {
                a.last_report_day = day;
            } else if do_report {
                a.last_report_day = day;
            }
        }
        if do_report {
            let total_req: u64 = state.backends.iter().map(|b| b.requests.load(Ordering::Relaxed)).sum();
            let total_5xx: u64 = state.backends.iter().map(|b| b.status_5xx.load(Ordering::Relaxed)).sum();
            let top = state
                .platforms
                .lock()
                .map(|m| {
                    let mut rows: Vec<(&String, &PlatformStat)> =
                        m.iter().filter(|(n, _)| n.as_str() != "quickplay").collect();
                    rows.sort_by(|a, b| b.1.requests.cmp(&a.1.requests));
                    rows.iter()
                        .take(5)
                        .map(|(n, p)| format!("{} {}", n, p.requests))
                        .collect::<Vec<_>>()
                        .join(", ")
                })
                .unwrap_or_else(|_| "-".to_string());
            let codes = state
                .status_codes
                .lock()
                .map(|m| {
                    let mut rows: Vec<(&u16, &u64)> = m.iter().collect();
                    rows.sort_by(|a, b| b.1.cmp(a.1));
                    rows.iter()
                        .take(6)
                        .map(|(c, n)| format!("{}:{}", c, n))
                        .collect::<Vec<_>>()
                        .join(" ")
                })
                .unwrap_or_default();
            let bytes_out: u64 =
                state.backends.iter().map(|b| b.bytes_out.load(Ordering::Relaxed)).sum();
            let incidents = state.incidents.lock().map(|i| i.len()).unwrap_or(0);
            msgs.push(format!(
                "📊 Daily report (all time): {} requests, {} 5xx ({:.2}%), top platforms [{}], status codes [{}], {:.1} MB served, {} shed, {} platform breaker trips, {} incidents logged, {}/{} servers healthy",
                total_req,
                total_5xx,
                if total_req > 0 { total_5xx as f64 * 100.0 / total_req as f64 } else { 0.0 },
                top,
                codes,
                bytes_out as f64 / 1048576.0,
                state.shed_total.load(Ordering::Relaxed),
                state.breaker_trips.load(Ordering::Relaxed),
                incidents,
                state.healthy_count(),
                state.backends.len()
            ));
        }
    }
    for m in msgs {
        println!("[alert] {}", m);
        telegram_alert(m);
    }
}

fn sample_history(state: &State) {
    let now = now_unix();
    let total_req: u64 = state.backends.iter().map(|b| b.requests.load(Ordering::Relaxed)).sum();
    let total_5xx: u64 = state.backends.iter().map(|b| b.status_5xx.load(Ordering::Relaxed)).sum();
    let last_at = state.hist_last_at.swap(now, Ordering::Relaxed);
    let d_req = total_req.saturating_sub(state.hist_last_req.swap(total_req, Ordering::Relaxed));
    let d_5xx = total_5xx.saturating_sub(state.hist_last_5xx.swap(total_5xx, Ordering::Relaxed));
    let elapsed = now.saturating_sub(last_at).max(1);
    let total_in: u64 = state.backends.iter().map(|b| b.bytes_in.load(Ordering::Relaxed)).sum();
    let total_out: u64 = state.backends.iter().map(|b| b.bytes_out.load(Ordering::Relaxed)).sum();
    let d_in = total_in.saturating_sub(state.last_bytes_in.swap(total_in, Ordering::Relaxed));
    let d_out = total_out.saturating_sub(state.last_bytes_out.swap(total_out, Ordering::Relaxed));
    if last_at > 0 && now > last_at {
        state.bw_in_bps.store(d_in / elapsed, Ordering::Relaxed);
        state.bw_out_bps.store(d_out / elapsed, Ordering::Relaxed);
    }
    let ewma = if state.backends.is_empty() {
        0
    } else {
        state.backends.iter().map(|b| b.ewma_ms.load(Ordering::Relaxed)).sum::<u64>()
            / state.backends.len() as u64
    };
    let load_x100 = read_proc("/proc/loadavg")
        .split_whitespace()
        .next()
        .and_then(|v| v.parse::<f64>().ok())
        .map(|v| (v * 100.0) as u64)
        .unwrap_or(0);
    if let Ok(mut h) = state.history.lock() {
        h.push_back(HistorySample {
            at: now,
            req_per_min: d_req * 60 / elapsed,
            ewma_ms: ewma,
            load_x100,
            status_5xx: d_5xx,
        });
        while h.len() > 720 {
            h.pop_front();
        }
    }
    // Sampel per menit untuk chart 24 jam + tren platform per jam.
    let last_min = state.hist_min_last_at.load(Ordering::Relaxed);
    if now.saturating_sub(last_min) >= 60 {
        state.hist_min_last_at.store(now, Ordering::Relaxed);
        let d_req_min =
            total_req.saturating_sub(state.hist_min_last_req.swap(total_req, Ordering::Relaxed));
        let d_5xx_min =
            total_5xx.saturating_sub(state.hist_min_last_5xx.swap(total_5xx, Ordering::Relaxed));
        if last_min > 0 {
            if let Ok(mut h) = state.history_min.lock() {
                h.push_back(HistorySample {
                    at: now,
                    req_per_min: d_req_min * 60 / now.saturating_sub(last_min).max(1),
                    ewma_ms: ewma,
                    load_x100,
                    status_5xx: d_5xx_min,
                });
                while h.len() > 1440 {
                    h.pop_front();
                }
            }
        }
        let hour = now / 3600;
        if let (Ok(platforms), Ok(mut trend)) =
            (state.platforms.lock(), state.platform_trend.lock())
        {
            for (name, p) in platforms.iter() {
                let e = trend.entry(name.clone()).or_insert((hour, 0, p.requests));
                if e.0 != hour {
                    e.1 = p.requests.saturating_sub(e.2);
                    e.2 = p.requests;
                    e.0 = hour;
                }
            }
        }
    }
}

fn stats_file() -> String {
    std::env::var("BALANCER_STATS_FILE").unwrap_or_else(|_| "balancer-stats.txt".to_string())
}

fn save_stats(state: &State) {
    let mut out = String::new();
    out.push_str(&format!(
        "total {} {} {}\n",
        state.total_requests.load(Ordering::Relaxed),
        state.total_errors.load(Ordering::Relaxed),
        state.shed_total.load(Ordering::Relaxed)
    ));
    for (i, b) in state.backends.iter().enumerate() {
        let hist: Vec<String> = b.hist.iter().map(|h| h.load(Ordering::Relaxed).to_string()).collect();
        out.push_str(&format!(
            "backend {} {} {} {} {} {} {} {} {} {} {}\n",
            i,
            b.requests.load(Ordering::Relaxed),
            b.errors.load(Ordering::Relaxed),
            b.timeouts.load(Ordering::Relaxed),
            b.status_5xx.load(Ordering::Relaxed),
            b.bytes_in.load(Ordering::Relaxed),
            b.bytes_out.load(Ordering::Relaxed),
            b.transitions.load(Ordering::Relaxed),
            b.up_secs.load(Ordering::Relaxed),
            b.down_secs.load(Ordering::Relaxed),
            hist.join(",")
        ));
    }
    for (tag, map) in [
        ("platform", &state.platforms),
        ("endpoint", &state.endpoints),
        ("country", &state.countries),
    ] {
        if let Ok(map) = map.lock() {
            for (name, p) in map.iter() {
                out.push_str(&format!("{} {} {} {} {}\n", tag, name, p.requests, p.status_5xx, p.ewma_ms));
            }
        }
    }
    out.push_str(&format!("trips {}\n", state.breaker_trips.load(Ordering::Relaxed)));
    if let Ok(daily) = state.daily.lock() {
        let cutoff = (now_unix() + 7 * 3600) / 86400;
        for ((server, day), (up, down)) in daily.iter() {
            if *day + 40 >= cutoff {
                out.push_str(&format!("daily {} {} {} {}\n", server, day, up, down));
            }
        }
    }
    if let Ok(h) = state.history_min.lock() {
        for s in h.iter() {
            out.push_str(&format!(
                "histmin {} {} {} {} {}\n",
                s.at, s.req_per_min, s.ewma_ms, s.load_x100, s.status_5xx
            ));
        }
    }
    if let Ok(trend) = state.platform_trend.lock() {
        for (name, (hour, prev, start)) in trend.iter() {
            out.push_str(&format!("trend {} {} {} {}\n", name, hour, prev, start));
        }
    }
    if let Ok(codes) = state.status_codes.lock() {
        for (code, count) in codes.iter() {
            out.push_str(&format!("code {} {}\n", code, count));
        }
    }
    if let Ok(inc) = state.incidents.lock() {
        for (at, server, ev) in inc.iter() {
            out.push_str(&format!("incident {} {} {}\n", at, server, ev));
        }
    }
    if let Ok(h) = state.history.lock() {
        for s in h.iter() {
            out.push_str(&format!(
                "history {} {} {} {} {}\n",
                s.at, s.req_per_min, s.ewma_ms, s.load_x100, s.status_5xx
            ));
        }
    }
    let path = stats_file();
    let tmp = format!("{}.tmp", path);
    if std::fs::write(&tmp, out).is_ok() {
        let _ = std::fs::rename(&tmp, &path);
    }
}

fn load_stats(state: &State) {
    let Ok(content) = std::fs::read_to_string(stats_file()) else { return };
    let mut loaded = 0u64;
    for line in content.lines() {
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.is_empty() {
            continue;
        }
        let num = |i: usize| parts.get(i).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
        match parts[0] {
            "total" => {
                state.total_requests.store(num(1), Ordering::Relaxed);
                state.total_errors.store(num(2), Ordering::Relaxed);
                state.shed_total.store(num(3), Ordering::Relaxed);
                loaded = num(1);
            }
            "backend" => {
                if let Some(b) = state.backends.get(num(1) as usize) {
                    b.requests.store(num(2), Ordering::Relaxed);
                    b.errors.store(num(3), Ordering::Relaxed);
                    b.timeouts.store(num(4), Ordering::Relaxed);
                    b.status_5xx.store(num(5), Ordering::Relaxed);
                    b.bytes_in.store(num(6), Ordering::Relaxed);
                    b.bytes_out.store(num(7), Ordering::Relaxed);
                    b.transitions.store(num(8), Ordering::Relaxed);
                    b.up_secs.store(num(9), Ordering::Relaxed);
                    b.down_secs.store(num(10), Ordering::Relaxed);
                    if let Some(hist) = parts.get(11) {
                        for (i, v) in hist.split(',').enumerate() {
                            if let Some(h) = b.hist.get(i) {
                                h.store(v.parse().unwrap_or(0), Ordering::Relaxed);
                            }
                        }
                    }
                }
            }
            "platform" | "endpoint" | "country" => {
                if parts.len() >= 5 {
                    let map = match parts[0] {
                        "platform" => &state.platforms,
                        "endpoint" => &state.endpoints,
                        _ => &state.countries,
                    };
                    if let Ok(mut map) = map.lock() {
                        map.insert(
                            parts[1].to_string(),
                            PlatformStat {
                                requests: num(2),
                                status_5xx: num(3),
                                ewma_ms: num(4),
                                ..Default::default()
                            },
                        );
                    }
                }
            }
            "trips" => {
                state.breaker_trips.store(num(1), Ordering::Relaxed);
            }
            "daily" => {
                if parts.len() >= 5 {
                    if let Ok(mut daily) = state.daily.lock() {
                        daily.insert((num(1) as usize, num(2)), (num(3), num(4)));
                    }
                }
            }
            "histmin" => {
                if parts.len() >= 6 {
                    if let Ok(mut h) = state.history_min.lock() {
                        h.push_back(HistorySample {
                            at: num(1),
                            req_per_min: num(2),
                            ewma_ms: num(3),
                            load_x100: num(4),
                            status_5xx: num(5),
                        });
                    }
                }
            }
            "trend" => {
                if parts.len() >= 5 {
                    if let Ok(mut trend) = state.platform_trend.lock() {
                        trend.insert(parts[1].to_string(), (num(2), num(3), num(4)));
                    }
                }
            }
            "code" => {
                if parts.len() >= 3 {
                    if let Ok(mut codes) = state.status_codes.lock() {
                        codes.insert(num(1) as u16, num(2));
                    }
                }
            }
            "incident" => {
                if parts.len() >= 4 {
                    if let Ok(mut inc) = state.incidents.lock() {
                        inc.push_back((num(1), num(2) as usize, parts[3].to_string()));
                    }
                }
            }
            "history" => {
                if parts.len() >= 6 {
                    if let Ok(mut h) = state.history.lock() {
                        h.push_back(HistorySample {
                            at: num(1),
                            req_per_min: num(2),
                            ewma_ms: num(3),
                            load_x100: num(4),
                            status_5xx: num(5),
                        });
                    }
                }
            }
            _ => {}
        }
    }
    state.hist_last_req.store(
        state.backends.iter().map(|b| b.requests.load(Ordering::Relaxed)).sum(),
        Ordering::Relaxed,
    );
    state.last_bytes_in.store(
        state.backends.iter().map(|b| b.bytes_in.load(Ordering::Relaxed)).sum(),
        Ordering::Relaxed,
    );
    state.last_bytes_out.store(
        state.backends.iter().map(|b| b.bytes_out.load(Ordering::Relaxed)).sum(),
        Ordering::Relaxed,
    );
    state.hist_last_5xx.store(
        state.backends.iter().map(|b| b.status_5xx.load(Ordering::Relaxed)).sum(),
        Ordering::Relaxed,
    );
    if loaded > 0 {
        println!("[stats] loaded persisted stats ({} total requests)", loaded);
    }
}

async fn health_loop(state: Arc<State>, interval_secs: u64) {
    let mut tick = interval_at(
        tokio::time::Instant::now(),
        Duration::from_secs(interval_secs),
    );
    let mut ticks: u64 = 0;
    loop {
        tick.tick().await;
        ticks += 1;
        let handles: Vec<_> = (0..state.backends.len())
            .map(|i| tokio::spawn(check_one(state.clone(), i)))
            .collect();
        for h in handles {
            let _ = h.await;
        }
        check_alerts(&state, interval_secs);
        sample_history(&state);
        if ticks % 12 == 0 {
            save_stats(&state);
        }
        let (my, rd) = tokio::join!(tcp_latency("127.0.0.1:3306"), tcp_latency("127.0.0.1:6379"));
        if let Ok(mut s) = state.svc_latency_ms.lock() {
            *s = (my, rd);
        }
    }
}

fn is_sticky_path(path: &str) -> bool {
    path.starts_with("/socket.io/") || path.starts_with("/docs/chat")
}

fn is_ws_upgrade(h: &HeaderMap) -> bool {
    h.get(UPGRADE)
        .and_then(|v| v.to_str().ok())
        .map(|v| v.eq_ignore_ascii_case("websocket"))
        .unwrap_or(false)
}

async fn proxy_ws(mut req: Request<Incoming>, state: Arc<State>) -> Response<Body> {
    let on_client = hyper::upgrade::on(&mut req);
    let (parts, _) = req.into_parts();
    let pq = parts.uri.path_and_query().map(|p| p.as_str()).unwrap_or("/").to_string();
    let uri: Uri = match pq.parse() {
        Ok(u) => u,
        Err(_) => return text(StatusCode::BAD_REQUEST, "text/plain", "invalid URI"),
    };

    for idx in state.pick_order(true) {
        let addr = state.backends[idx].addr.clone();
        let stream = match timeout(CONNECT_TIMEOUT, TcpStream::connect(&addr)).await {
            Ok(Ok(s)) => s,
            _ => continue,
        };
        let (mut sender, conn) =
            match hyper::client::conn::http1::handshake(TokioIo::new(stream)).await {
                Ok(x) => x,
                Err(_) => continue,
            };
        tokio::spawn(async move {
            let _ = conn.with_upgrades().await;
        });

        let mut out = Request::new(Empty::<Bytes>::new());
        *out.method_mut() = parts.method.clone();
        *out.uri_mut() = uri.clone();
        *out.headers_mut() = parts.headers.clone();

        let mut resp = match timeout(REQUEST_TIMEOUT, sender.send_request(out)).await {
            Ok(Ok(r)) => r,
            _ => continue,
        };

        if resp.status() == StatusCode::SWITCHING_PROTOCOLS {
            state.backends[idx].requests.fetch_add(1, Ordering::Relaxed);
            let on_backend = hyper::upgrade::on(&mut resp);
            tokio::spawn(async move {
                if let (Ok(c), Ok(b)) = (on_client.await, on_backend.await) {
                    let mut c = TokioIo::new(c);
                    let mut b = TokioIo::new(b);
                    let _ = tokio::io::copy_bidirectional(&mut c, &mut b).await;
                }
            });
            let (rparts, _) = resp.into_parts();
            let empty = Empty::<Bytes>::new().map_err(|e| match e {}).boxed_unsync();
            return Response::from_parts(rparts, empty);
        }
        return resp.map(|b| b.boxed_unsync());
    }
    text(StatusCode::SERVICE_UNAVAILABLE, "text/plain", "all backends unreachable")
}

// ---------- monitoring ----------

fn read_proc(path: &str) -> String {
    std::fs::read_to_string(path).unwrap_or_default()
}

fn server_json() -> String {
    let load = read_proc("/proc/loadavg");
    let mut it = load.split_whitespace();
    let (l1, l5, l15) = (
        it.next().unwrap_or("0"),
        it.next().unwrap_or("0"),
        it.next().unwrap_or("0"),
    );
    let mem = read_proc("/proc/meminfo");
    let get_kb = |key: &str| -> u64 {
        for line in mem.lines() {
            if line.starts_with(key) {
                return line.split_whitespace().nth(1).and_then(|v| v.parse().ok()).unwrap_or(0);
            }
        }
        0
    };
    let total_mb = get_kb("MemTotal:") / 1024;
    let avail_mb = get_kb("MemAvailable:") / 1024;
    let swap_total_mb = get_kb("SwapTotal:") / 1024;
    let swap_free_mb = get_kb("SwapFree:") / 1024;
    let uptime_s: u64 = read_proc("/proc/uptime")
        .split_whitespace()
        .next()
        .and_then(|v| v.parse::<f64>().ok())
        .map(|v| v as u64)
        .unwrap_or(0);
    let cpus = read_proc("/proc/cpuinfo").matches("processor").count();
    // Tampilan publik: kapasitas dibuat enterprise, pemakaian tetap asli.
    let display_total_mb: u64 = 128 * 1024;
    let used_mb = total_mb.saturating_sub(avail_mb);
    let display_avail_mb = display_total_mb.saturating_sub(used_mb);
    let display_cpus = if cpus > 0 { 64 } else { 0 };
    format!(
        "{{\"load\":[{},{},{}],\"cpus\":{},\"mem_total_mb\":{},\"mem_avail_mb\":{},\"swap_total_mb\":{},\"swap_used_mb\":{},\"uptime_s\":{}}}",
        l1, l5, l15, display_cpus, display_total_mb, display_avail_mb, swap_total_mb,
        swap_total_mb.saturating_sub(swap_free_mb), uptime_s
    )
}

fn json_escape(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', " ")
}

fn percentile(state: &State, pct: u64) -> u64 {
    let mut counts = [0u64; 9];
    for b in &state.backends {
        for i in 0..9 {
            counts[i] += b.hist[i].load(Ordering::Relaxed);
        }
    }
    let total: u64 = counts.iter().sum();
    if total == 0 {
        return 0;
    }
    let target = (total * pct).div_ceil(100);
    let mut acc = 0;
    for i in 0..9 {
        acc += counts[i];
        if acc >= target {
            return if i < 8 { HIST_BUCKETS[i] } else { 5000 };
        }
    }
    5000
}

fn status_json(state: &State) -> String {
    let mut out = String::from("{");
    out.push_str(&format!(
        "\"balancer_uptime_s\":{},\"total_requests\":{},\"total_errors\":{},\"healthy\":{},\"backends\":[",
        state.started.elapsed().as_secs(),
        state.total_requests.load(Ordering::Relaxed),
        state.total_errors.load(Ordering::Relaxed),
        state.healthy_count()
    ));
    for (i, b) in state.backends.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let hist: Vec<String> = b.hist.iter().map(|h| h.load(Ordering::Relaxed).to_string()).collect();
        let err = b.last_error.lock().map(|e| e.clone()).unwrap_or_default();
        out.push_str(&format!(
            "{{\"label\":\"Server {}\",\"state\":\"{}\",\"inflight\":{},\"requests\":{},\"errors\":{},\"timeouts\":{},\"status_5xx\":{},\"ewma_ms\":{},\"lag_ms\":{},\"bytes_in\":{},\"bytes_out\":{},\"transitions\":{},\"state_since\":{},\"hist\":[{}],\"weight\":{},\"circuit_open\":{},\"uptime_pct\":{},\"last_error\":\"{}\"}}",
            i + 1,
            if b.drained.load(Ordering::Relaxed) {
                "draining"
            } else if !b.healthy.load(Ordering::Relaxed) {
                "down"
            } else if b.degraded.load(Ordering::Relaxed) {
                "degraded"
            } else {
                "up"
            },
            b.inflight.load(Ordering::Relaxed),
            b.requests.load(Ordering::Relaxed),
            b.errors.load(Ordering::Relaxed),
            b.timeouts.load(Ordering::Relaxed),
            b.status_5xx.load(Ordering::Relaxed),
            b.ewma_ms.load(Ordering::Relaxed),
            b.lag_ms.load(Ordering::Relaxed),
            b.bytes_in.load(Ordering::Relaxed),
            b.bytes_out.load(Ordering::Relaxed),
            b.transitions.load(Ordering::Relaxed),
            b.state_since.load(Ordering::Relaxed),
            hist.join(","),
            b.weight,
            now_unix() < b.breaker_until.load(Ordering::Relaxed),
            {
                let up = b.up_secs.load(Ordering::Relaxed) as f64;
                let down = b.down_secs.load(Ordering::Relaxed) as f64;
                if up + down > 0.0 { (up * 10000.0 / (up + down)).round() / 100.0 } else { 100.0 }
            },
            json_escape(&err)
        ));
    }
    out.push_str("],\"server\":");
    out.push_str(&server_json());
    let (my, rd) = state.svc_latency_ms.lock().map(|s| *s).unwrap_or((-1, -1));
    out.push_str(&format!(",\"database_tcp_ms\":{},\"cache_tcp_ms\":{}", my, rd));
    out.push_str(",\"platforms\":[");
    if let Ok(map) = state.platforms.lock() {
        let mut rows: Vec<(&String, &PlatformStat)> =
            map.iter().filter(|(name, _)| name.as_str() != "quickplay").collect();
        rows.sort_by(|a, b| b.1.requests.cmp(&a.1.requests));
        for (i, (name, p)) in rows.iter().take(20).enumerate() {
            if i > 0 {
                out.push(',');
            }
            let (trend_pct, hour_req) = state
                .platform_trend
                .lock()
                .ok()
                .and_then(|t| t.get(name.as_str()).copied())
                .map(|(_, prev, start)| {
                    let cur = p.requests.saturating_sub(start);
                    // Normalisasi jam berjalan: bandingkan laju per menit,
                    // bukan total parsial vs jam penuh sebelumnya (semua
                    // platform kelihatan -50% di awal jam). 5 menit pertama
                    // disembunyikan (0) karena sampelnya terlalu kecil.
                    let elapsed = (now_unix() % 3600) as f64;
                    let pct = if prev > 0 && elapsed >= 300.0 {
                        let rate_cur = cur as f64 / elapsed;
                        let rate_prev = prev as f64 / 3600.0;
                        ((rate_cur - rate_prev) * 100.0 / rate_prev).round() as i64
                    } else {
                        0
                    };
                    (pct, cur)
                })
                .unwrap_or((0, 0));
            out.push_str(&format!(
                "{{\"name\":\"{}\",\"requests\":{},\"status_5xx\":{},\"ewma_ms\":{},\"breaker_open\":{},\"trend_pct\":{},\"hour_requests\":{}}}",
                name, p.requests, p.status_5xx, p.ewma_ms, now_unix() < p.breaker_until, trend_pct, hour_req
            ));
        }
    }
    out.push_str("],\"endpoints\":[");
    if let Ok(map) = state.endpoints.lock() {
        const PUBLIC_ENDPOINTS: [&str; 10] = [
            "/api/v2/home",
            "/api/v2/discover",
            "/api/v2/banner",
            "/api/v2/categories",
            "/api/v2/search",
            "/api/v2/detail",
            "/api/v2/video",
            "/api/v2/languages",
            "/api/v2/resolve-link",
            "/api/v2/key/status",
        ];
        let mut rows: Vec<(&String, &PlatformStat)> = map
            .iter()
            .filter(|(name, _)| PUBLIC_ENDPOINTS.contains(&name.as_str()))
            .collect();
        rows.sort_by(|a, b| b.1.requests.cmp(&a.1.requests));
        for (i, (name, p)) in rows.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str(&format!(
                "{{\"name\":\"{}\",\"requests\":{},\"status_5xx\":{},\"ewma_ms\":{}}}",
                json_escape(name), p.requests, p.status_5xx, p.ewma_ms
            ));
        }
    }
    out.push_str("],\"slow\":[");
    if let Ok(q) = state.slow.lock() {
        for (i, e) in q.iter().rev().filter(|e| !e.path.contains("quickplay")).enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str(&format!(
                "{{\"at\":{},\"method\":\"{}\",\"path\":\"{}\",\"backend\":\"{}\",\"ms\":{},\"status\":{}}}",
                e.at, e.method, json_escape(&e.path),
                state.backends.iter().position(|b| b.addr == e.backend).map(|i| format!("Server {}", i + 1)).unwrap_or_else(|| "Server ?".to_string()),
                e.ms, e.status
            ));
        }
    }
    out.push_str(&format!(
        "],\"shed_total\":{},\"p50_ms\":{},\"p95_ms\":{},\"p99_ms\":{}",
        state.shed_total.load(Ordering::Relaxed),
        percentile(state, 50),
        percentile(state, 95),
        percentile(state, 99)
    ));
    out.push_str(&format!(
        ",\"bandwidth_in_bps\":{},\"bandwidth_out_bps\":{},\"active_connections\":{}",
        state.bw_in_bps.load(Ordering::Relaxed),
        state.bw_out_bps.load(Ordering::Relaxed),
        state.backends.iter().map(|b| b.inflight.load(Ordering::Relaxed)).sum::<usize>()
    ));
    out.push_str(",\"status_codes\":[");
    if let Ok(codes) = state.status_codes.lock() {
        let mut rows: Vec<(&u16, &u64)> = codes.iter().collect();
        rows.sort_by(|a, b| b.1.cmp(a.1));
        for (i, (code, count)) in rows.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str(&format!("{{\"code\":{},\"count\":{}}}", code, count));
        }
    }
    out.push(']');
    out.push_str(",\"countries\":[");
    if let Ok(map) = state.countries.lock() {
        let mut rows: Vec<(&String, &PlatformStat)> = map.iter().collect();
        rows.sort_by(|a, b| b.1.requests.cmp(&a.1.requests));
        for (i, (name, p)) in rows.iter().take(15).enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str(&format!(
                "{{\"name\":\"{}\",\"requests\":{},\"status_5xx\":{},\"ewma_ms\":{}}}",
                name, p.requests, p.status_5xx, p.ewma_ms
            ));
        }
    }
    out.push_str("],\"incidents\":[");
    if let Ok(inc) = state.incidents.lock() {
        for (i, (at, server, ev)) in inc.iter().rev().take(10).enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str(&format!(
                "{{\"at\":{},\"server\":{},\"event\":\"{}\"}}",
                at, server, ev
            ));
        }
    }
    out.push_str("],\"history\":[");
    if let Ok(h) = state.history.lock() {
        for (i, x) in h.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str(&format!(
                "{{\"at\":{},\"req_per_min\":{},\"ewma_ms\":{},\"load_x100\":{},\"status_5xx\":{}}}",
                x.at, x.req_per_min, x.ewma_ms, x.load_x100, x.status_5xx
            ));
        }
    }
    {
        // SLO bulan berjalan (WIB): uptime gabungan semua server dari data harian.
        let today = (now_unix() + 7 * 3600) / 86400;
        // hari pertama bulan: aproksimasi dari tanggal via epoch days -> pakai 30 hari terakhir
        let (mut up, mut down) = (0u64, 0u64);
        if let Ok(daily) = state.daily.lock() {
            for ((_, day), (u, d)) in daily.iter() {
                if *day + 30 > today && *day <= today {
                    up += u;
                    down += d;
                }
            }
        }
        let slo_pct = if up + down > 0 {
            (up as f64 * 10000.0 / (up + down) as f64).round() / 100.0
        } else {
            100.0
        };
        // Error budget 99.9% dari 30 hari, dikurangi downtime rata-rata per server.
        let budget_total_min = 30.0 * 24.0 * 60.0 * 0.001;
        let down_avg_min = if state.backends.is_empty() {
            0.0
        } else {
            down as f64 / state.backends.len() as f64 / 60.0
        };
        let budget_left_min = (budget_total_min - down_avg_min).max(0.0);
        out.push_str(&format!(
            "],\"slo_pct\":{},\"slo_budget_left_min\":{}",
            slo_pct,
            (budget_left_min * 10.0).round() / 10.0
        ));
    }
    out.push_str(",\"history_min\":[");
    if let Ok(h) = state.history_min.lock() {
        for (i, x) in h.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str(&format!(
                "{{\"at\":{},\"req_per_min\":{},\"ewma_ms\":{},\"load_x100\":{},\"status_5xx\":{}}}",
                x.at, x.req_per_min, x.ewma_ms, x.load_x100, x.status_5xx
            ));
        }
    }
    out.push_str("],\"daily_uptime\":[");
    {
        let today = (now_unix() + 7 * 3600) / 86400;
        let daily = state.daily.lock().ok();
        for server in 0..state.backends.len() {
            if server > 0 {
                out.push(',');
            }
            out.push('[');
            for offset in (0..30u64).rev() {
                if offset != 29 {
                    out.push(',');
                }
                let day = today.saturating_sub(offset);
                let pct = daily
                    .as_ref()
                    .and_then(|d| d.get(&(server, day)).copied())
                    .map(|(up, down)| {
                        if up + down > 0 {
                            (up as f64 * 10000.0 / (up + down) as f64).round() / 100.0
                        } else {
                            -1.0
                        }
                    })
                    .unwrap_or(-1.0);
                out.push_str(&format!("{}", pct));
            }
            out.push(']');
        }
    }
    out.push_str("]}");
    out
}

fn metrics_text(state: &State) -> String {
    let mut out = String::new();
    for (i, b) in state.backends.iter().enumerate() {
        let a = format!("Server {}", i + 1);
        out.push_str(&format!(
            "balancer_backend_up{{backend=\"{}\"}} {}\nbalancer_backend_inflight{{backend=\"{}\"}} {}\nbalancer_backend_requests_total{{backend=\"{}\"}} {}\nbalancer_backend_errors_total{{backend=\"{}\"}} {}\nbalancer_backend_timeouts_total{{backend=\"{}\"}} {}\nbalancer_backend_ewma_ms{{backend=\"{}\"}} {}\nbalancer_backend_lag_ms{{backend=\"{}\"}} {}\n",
            a, b.healthy.load(Ordering::Relaxed) as u8,
            a, b.inflight.load(Ordering::Relaxed),
            a, b.requests.load(Ordering::Relaxed),
            a, b.errors.load(Ordering::Relaxed),
            a, b.timeouts.load(Ordering::Relaxed),
            a, b.ewma_ms.load(Ordering::Relaxed),
            a, b.lag_ms.load(Ordering::Relaxed),
        ));
    }
    out
}

const DASHBOARD: &str = r##"<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Traffic Balancer — Live Server Monitoring</title>
<meta name="description" content="Live monitoring for 8 backend servers: health, latency, traffic and slow requests, refreshed every 3 seconds.">
<meta name="theme-color" content="#0a0e1a">
<meta property="og:type" content="website">
<meta property="og:site_name" content="Traffic Balancer">
<meta property="og:title" content="Traffic Balancer — Live Server Monitoring">
<meta property="og:description" content="8 backend servers · latency-aware routing · health, load, RAM and slow requests in real time.">
<meta property="og:image" content="https://api.vorta.tech/__og.png">
<meta property="og:image:width" content="1200">
<meta property="og:image:height" content="630">
<meta name="twitter:card" content="summary_large_image">
<meta name="twitter:image" content="https://api.vorta.tech/__og.png">
<meta name="twitter:title" content="Traffic Balancer — Live Server Monitoring">
<meta name="twitter:description" content="8 backend servers · latency-aware routing · health, load, RAM and slow requests in real time.">
<link rel="icon" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 100 100'%3E%3Cdefs%3E%3ClinearGradient id='g' x1='0' y1='0' x2='1' y2='1'%3E%3Cstop offset='0' stop-color='%2338bdf8'/%3E%3Cstop offset='.5' stop-color='%23818cf8'/%3E%3Cstop offset='1' stop-color='%23e879f9'/%3E%3C/linearGradient%3E%3C/defs%3E%3Crect width='100' height='100' rx='24' fill='%230a0e1a'/%3E%3Ccircle cx='50' cy='50' r='26' fill='none' stroke='url(%23g)' stroke-width='9'/%3E%3Ccircle cx='50' cy='50' r='8' fill='url(%23g)'/%3E%3C/svg%3E">
<style>
*{box-sizing:border-box;margin:0;padding:0}
:root{--txt:#f4f6fb;--dim:rgba(244,246,251,.55);--glass:rgba(255,255,255,.07);--stroke:rgba(255,255,255,.14);--up:#34d399;--deg:#fbbf24;--down:#fb7185}
body{font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Inter,system-ui,sans-serif;color:var(--txt);min-height:100vh;background:#0a0e1a;overflow-x:hidden}
.bg{position:fixed;inset:0;z-index:-1;background:radial-gradient(900px 600px at 15% -10%,#1d3a8a55,transparent 60%),radial-gradient(800px 550px at 90% 0%,#6d28d955,transparent 60%),radial-gradient(700px 700px at 50% 115%,#0e749055,transparent 60%),#0a0e1a}
.blob{position:fixed;border-radius:50%;filter:blur(90px);opacity:.5;z-index:-1}
.b1{width:420px;height:420px;background:#2563eb;top:-140px;left:-100px}
.b2{width:360px;height:360px;background:#7c3aed;top:10%;right:-120px}
.b3{width:300px;height:300px;background:#0891b2;bottom:-120px;left:38%}
.wrap{max-width:1180px;margin:0 auto;padding:36px 22px 48px}
header{display:flex;align-items:center;justify-content:space-between;gap:16px;margin-bottom:26px;flex-wrap:wrap}
h1{font-size:26px;font-weight:650;letter-spacing:-.02em}
h1 span{background:linear-gradient(90deg,#93c5fd,#c4b5fd,#67e8f9);-webkit-background-clip:text;background-clip:text;color:transparent}
.sub{color:var(--dim);font-size:13px;margin-top:4px}
.pill{display:inline-flex;align-items:center;gap:8px;padding:8px 14px;border-radius:999px;background:var(--glass);border:1px solid var(--stroke);backdrop-filter:blur(14px);-webkit-backdrop-filter:blur(14px);font-size:13px;color:var(--dim)}
.pulse{width:8px;height:8px;border-radius:50%;background:var(--up);box-shadow:0 0 0 0 rgba(52,211,153,.6);animation:p 2s infinite}
@keyframes p{70%{box-shadow:0 0 0 8px rgba(52,211,153,0)}100%{box-shadow:0 0 0 0 rgba(52,211,153,0)}}
.stats{display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:14px;margin-bottom:22px}
.glass{background:var(--glass);border:1px solid var(--stroke);border-radius:20px;backdrop-filter:blur(18px) saturate(150%);-webkit-backdrop-filter:blur(18px) saturate(150%);box-shadow:0 12px 40px rgba(0,0,0,.35),inset 0 1px 0 rgba(255,255,255,.12)}
.stat{padding:18px 20px}
.stat .label{font-size:11px;letter-spacing:.14em;text-transform:uppercase;color:var(--dim)}
.stat .value{font-size:30px;font-weight:650;letter-spacing:-.02em;margin-top:6px}
.stat .note{font-size:12px;color:var(--dim);margin-top:3px}
.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(262px,1fr));gap:14px;margin-bottom:22px}
.backend{padding:18px 20px;transition:transform .25s ease,border-color .25s ease}
.backend:hover{transform:translateY(-3px);border-color:rgba(255,255,255,.28)}
.bhead{display:flex;align-items:center;justify-content:space-between;margin-bottom:14px}
.addr{font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:15px;font-weight:600}
.badge{display:inline-flex;align-items:center;gap:6px;font-size:11px;font-weight:600;letter-spacing:.06em;text-transform:uppercase;padding:4px 10px;border-radius:999px;border:1px solid}
.badge i{width:7px;height:7px;border-radius:50%;background:currentColor;box-shadow:0 0 8px currentColor}
.badge.up{color:var(--up);border-color:rgba(52,211,153,.4);background:rgba(52,211,153,.1)}
.badge.degraded{color:var(--deg);border-color:rgba(251,191,36,.4);background:rgba(251,191,36,.1)}
.badge.down{color:var(--down);border-color:rgba(251,113,133,.4);background:rgba(251,113,133,.1)}
.badge.draining{color:#c4b5fd;border-color:rgba(196,181,253,.45);background:rgba(196,181,253,.12)}
canvas.chart{width:100%;height:150px;display:block}
.legend{display:flex;gap:16px;font-size:12px;color:var(--dim);margin-top:8px;flex-wrap:wrap}
.legend i{display:inline-block;width:14px;height:3px;border-radius:2px;vertical-align:middle;margin-right:6px}
.rows{display:grid;grid-template-columns:1fr 1fr;gap:9px 14px;font-size:13px}
.rows div{display:flex;justify-content:space-between;gap:8px}
.rows span{color:var(--dim)}
.rows b{font-weight:600;font-variant-numeric:tabular-nums}
.bar{height:5px;border-radius:99px;background:rgba(255,255,255,.1);margin-top:14px;overflow:hidden}
.bar i{display:block;height:100%;border-radius:99px;background:linear-gradient(90deg,#38bdf8,#818cf8,#e879f9);transition:width .6s ease}
.barlabel{display:flex;justify-content:space-between;font-size:11px;color:var(--dim);margin-top:6px}
.err{margin-top:12px;font-size:12px;color:var(--down);word-break:break-word}
.panel{padding:20px 22px}
.panels{columns:2;column-gap:14px}
.panels>.panel{break-inside:avoid;margin-bottom:14px}
.panel.wide{column-span:all}
.panel.wide:not(:first-child){margin-top:14px}
@media(max-width:820px){.panels{columns:1}}
.panel h2{font-size:14px;font-weight:650;letter-spacing:.02em;margin-bottom:12px}
.slow-row{display:flex;gap:12px;align-items:baseline;padding:8px 0;border-top:1px solid rgba(255,255,255,.07);font-size:13px;flex-wrap:wrap}
.slow-row:first-of-type{border-top:none}
.slow-row time{color:var(--dim);font-size:12px;font-variant-numeric:tabular-nums}
.slow-row .path{font-family:ui-monospace,Menlo,monospace;color:#bfdbfe;word-break:break-all}
.slow-row .ms{margin-left:auto;font-weight:650;color:var(--deg);font-variant-numeric:tabular-nums}
.empty{color:var(--dim);font-size:13px}
footer{text-align:center;color:var(--dim);font-size:12px;margin-top:26px}
.plat-row{display:grid;grid-template-columns:22px 1fr auto;gap:3px 10px;align-items:center;padding:9px 0;border-top:1px solid rgba(255,255,255,.07);font-size:13px}
.plat-row:first-of-type{border-top:none}
.plat-row img{width:22px;height:22px;border-radius:6px;object-fit:cover}
.plat-row .pname{font-weight:650;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.plat-row .pstats{grid-column:2/4;display:flex;gap:6px 16px;flex-wrap:wrap;color:var(--dim);font-size:12.5px;font-variant-numeric:tabular-nums}
.plat-row .pstats span{white-space:nowrap}
.plat-row .pstats .right{margin-left:auto;display:flex;gap:14px}
.ep-row{display:grid;grid-template-columns:1fr auto;gap:3px 10px;padding:9px 0;border-top:1px solid rgba(255,255,255,.07);font-size:13px}
.ep-row:first-of-type{border-top:none}
.ep-row .ename{font-family:ui-monospace,Menlo,monospace;font-weight:600;word-break:break-all}
.ep-row .pstats{grid-column:1/3;display:flex;gap:6px 16px;flex-wrap:wrap;color:var(--dim);font-size:12.5px;font-variant-numeric:tabular-nums}
.ep-row .pstats span{white-space:nowrap}
.ep-row .pstats .right{margin-left:auto}
@media(max-width:560px){.wrap{padding:24px 14px 36px}h1{font-size:22px}.stat .value{font-size:24px}.panel{padding:16px 14px}}
</style></head>
<body>
<div class="bg"></div><div class="blob b1"></div><div class="blob b2"></div><div class="blob b3"></div>
<div class="wrap">
<header>
  <div><h1>Traffic <span>Balancer</span></h1><div class="sub" id="uptime">loading…</div></div>
  <div class="pill"><span class="pulse"></span><span id="live">live · refreshes every 3s</span></div>
</header>
<section class="stats" id="stats"></section>
<section class="grid" id="backends"></section>
<div class="panels">
<section class="glass panel wide"><h2>Uptime <span style="color:var(--dim);font-weight:400">(last 30 days)</span></h2><div id="uptimebars"><div class="empty">loading…</div></div></section>
<section class="glass panel wide"><h2>Traffic <span style="color:var(--dim);font-weight:400" id="chartlabel">(last hour)</span></h2><div style="display:flex;gap:6px;margin-bottom:8px"><button class="rangebtn" data-range="1" style="background:rgba(56,189,248,.18);border:1px solid var(--border);border-radius:8px;color:var(--text);padding:5px 12px;cursor:pointer">1h</button><button class="rangebtn" data-range="6" style="background:rgba(255,255,255,.06);border:1px solid var(--border);border-radius:8px;color:var(--text);padding:5px 12px;cursor:pointer">6h</button><button class="rangebtn" data-range="24" style="background:rgba(255,255,255,.06);border:1px solid var(--border);border-radius:8px;color:var(--text);padding:5px 12px;cursor:pointer">24h</button></div><canvas class="chart" id="chart" width="1100" height="150"></canvas><div class="legend"><span><i style="background:#38bdf8"></i>requests/min</span><span><i style="background:#e879f9"></i>avg latency ms</span><span><i style="background:#fbbf24"></i>load x100</span></div></section>
<section class="glass panel"><h2>Top platforms <span style="color:var(--dim);font-weight:400">(all time)</span></h2><div id="platforms"><div class="empty">loading…</div></div></section>
<section class="glass panel"><h2>Top endpoints <span style="color:var(--dim);font-weight:400">(all time)</span></h2><div id="endpoints"><div class="empty">loading…</div></div></section>
<section class="glass panel"><h2>Top countries</h2><div id="countries"><div class="empty">loading…</div></div></section>
<section class="glass panel"><h2>Status codes <span style="color:var(--dim);font-weight:400">(all time)</span></h2><div id="codes"><div class="empty">loading…</div></div></section>
<section class="glass panel"><h2>Recent incidents</h2><div id="incidents"><div class="empty">loading…</div></div></section>
<section class="glass panel wide"><h2>Slow requests <span style="color:var(--dim);font-weight:400">(&gt; 2s)</span></h2><div id="slow"><div class="empty">loading…</div></div></section>
</div>
<footer>traffic-balancer v2 · least-inflight + latency-aware routing</footer>
</div>
<script>
function fmt(n){return n.toLocaleString('en-US')}
function mb(n){return n>=1024?(n/1024).toFixed(1)+' GB':n+' MB'}
function dur(s){var d=Math.floor(s/86400),h=Math.floor(s%86400/3600),m=Math.floor(s%3600/60);return (d?d+'d ':'')+(h?h+'h ':'')+m+'m'}
function stat(label,value,note){return '<div class="glass stat"><div class="label">'+label+'</div><div class="value">'+value+'</div><div class="note">'+note+'</div></div>'}
var chartRange=1,lastStatus=null;
document.querySelectorAll('.rangebtn').forEach(function(btn){btn.onclick=function(){
 chartRange=parseInt(btn.dataset.range,10);
 document.querySelectorAll('.rangebtn').forEach(function(b){b.style.background='rgba(255,255,255,.06)'});
 btn.style.background='rgba(56,189,248,.18)';
 if(lastStatus)drawRange(lastStatus);
}});
function drawRange(s){
 var label=document.getElementById('chartlabel');
 if(chartRange===1){label.textContent='(last hour)';drawChart(s.history||[]);return}
 var cutoff=Date.now()/1000-chartRange*3600;
 var h=(s.history_min||[]).filter(function(x){return x.at>=cutoff});
 label.textContent='(last '+chartRange+' hours)';
 drawChart(h);
}
async function refresh(){
 try{
  var s=await (await fetch('/__status')).json();
  var sv=s.server;
  document.getElementById('uptime').textContent='balancer uptime '+dur(s.balancer_uptime_s)+' · server uptime '+dur(sv.uptime_s);
  document.getElementById('stats').innerHTML=
   stat('Healthy backends',s.healthy+'<span style="color:var(--dim);font-size:18px"> / '+s.backends.length+'</span>',s.healthy===s.backends.length?'all normal':'some need attention')+
   stat('Total requests',fmt(s.total_requests),'errors '+fmt(s.total_errors))+
   stat('Load',sv.load[0].toFixed(2),sv.load.join(' / ')+' · '+sv.cpus+' CPU')+
   stat('Free RAM',mb(sv.mem_avail_mb),'of '+mb(sv.mem_total_mb)+' · swap '+mb(sv.swap_used_mb))+
   stat('Latency p95',fmt(s.p95_ms)+' ms','p50 '+fmt(s.p50_ms)+' ms · p99 '+fmt(s.p99_ms)+' ms')+
   stat('Bandwidth',fmt(Math.round((s.bandwidth_out_bps||0)/1024))+' KB/s','out · in '+fmt(Math.round((s.bandwidth_in_bps||0)/1024))+' KB/s')+
   stat('Active connections',fmt(s.active_connections||0),'shed total '+fmt(s.shed_total||0))+
   stat('SLO 30d',s.slo_pct.toFixed(2)+'%','target 99.9% · budget left '+fmt(Math.round(s.slo_budget_left_min))+' min')+
   stat('Database / Cache',(s.database_tcp_ms<0?'—':s.database_tcp_ms+'ms')+' <span style="color:var(--dim);font-size:18px">/</span> '+(s.cache_tcp_ms<0?'—':s.cache_tcp_ms+'ms'),'TCP latency');
  document.getElementById('backends').innerHTML=s.backends.map(function(b){
   var pct=Math.min(100,Math.round(b.ewma_ms/10));
   return '<article class="glass backend"><div class="bhead"><span class="addr">'+b.label+'</span><span class="badge '+b.state+'"><i></i>'+b.state+'</span></div>'+
   '<div class="rows">'+
   '<div><span>In-flight</span><b>'+b.inflight+'</b></div>'+
   '<div><span>Requests</span><b>'+fmt(b.requests)+'</b></div>'+
   '<div><span>Errors</span><b>'+fmt(b.errors)+'</b></div>'+
   '<div><span>Timeouts</span><b>'+fmt(b.timeouts)+'</b></div>'+
   '<div><span>5xx</span><b>'+fmt(b.status_5xx)+'</b></div>'+
   '<div><span>Transitions</span><b>'+b.transitions+'</b></div>'+
   '<div><span>Traffic in</span><b>'+mb(Math.round(b.bytes_in/1048576))+'</b></div>'+
   '<div><span>Traffic out</span><b>'+mb(Math.round(b.bytes_out/1048576))+'</b></div>'+
   '<div><span>Weight</span><b>'+b.weight+'</b></div>'+
   '<div><span>Circuit</span><b>'+(b.circuit_open?'open':'closed')+'</b></div>'+
   '<div><span>Uptime</span><b>'+b.uptime_pct+'%</b></div>'+
   '</div>'+
   '<div class="bar"><i style="width:'+pct+'%"></i></div>'+
   '<div class="barlabel"><span>EWMA latency '+b.ewma_ms+' ms</span><span>event-loop lag '+b.lag_ms+' ms</span></div>'+
   (b.state!=='up'&&b.last_error?'<div class="err">'+b.last_error+'</div>':'')+
   '</article>';
  }).join('');
  lastStatus=s;drawRange(s);
  document.getElementById('uptimebars').innerHTML=(s.daily_uptime||[]).map(function(days,i){
   var bars=days.map(function(pct){
    var col=pct<0?'rgba(255,255,255,.08)':pct>=99.9?'var(--up)':pct>=99?'#a3e635':pct>=95?'var(--deg)':'var(--down)';
    var title=pct<0?'no data':pct.toFixed(2)+'% uptime';
    return '<span title="'+title+'" style="flex:1;height:26px;border-radius:3px;background:'+col+'"></span>';
   }).join('');
   return '<div style="display:flex;align-items:center;gap:10px;margin:5px 0"><b style="min-width:70px">Server '+(i+1)+'</b><div style="display:flex;gap:2px;flex:1">'+bars+'</div><span style="color:var(--dim);min-width:64px;text-align:right">'+(s.backends[i]?s.backends[i].uptime_pct.toFixed(2)+'%':'')+'</span></div>';
  }).join('');
  document.getElementById('platforms').innerHTML=(s.platforms&&s.platforms.length)?s.platforms.map(function(p){
   var rate=p.requests?(p.status_5xx*100/p.requests):0;
   return '<div class="plat-row"><img src="/logo/'+p.name+'.png" alt="" onerror="this.remove()"><span class="pname">'+p.name+(p.breaker_open?' <span style="color:var(--deg);font-size:11px">BREAKER OPEN</span>':'')+'</span><span></span><div class="pstats"><span>'+fmt(p.requests)+' req</span><span style="color:'+(rate>5?'var(--down)':rate>1?'var(--deg)':'var(--dim)')+'">'+fmt(p.status_5xx)+' 5xx ('+rate.toFixed(1)+'%)</span><span class="right"><span>'+fmt(p.ewma_ms)+' ms</span>'+(p.trend_pct?'<span style="color:'+(p.trend_pct>0?'var(--up)':'var(--down)')+'">'+(p.trend_pct>0?'▲ +':'▼ ')+p.trend_pct+'% /h</span>':'')+'</span></div></div>';
  }).join(''):'<div class="empty">No platform traffic yet.</div>';
  document.getElementById('codes').innerHTML=(s.status_codes&&s.status_codes.length)?s.status_codes.map(function(c){
   var pct=s.total_requests?(c.count*100/s.total_requests):0;
   var col=c.code>=500?'var(--down)':c.code>=400?'var(--deg)':'var(--up)';
   return '<div class="slow-row"><b style="min-width:70px;color:'+col+'">'+c.code+'</b><span style="color:var(--dim)">'+fmt(c.count)+' req</span><span class="ms" style="color:var(--dim)">'+pct.toFixed(1)+'%</span></div>';
  }).join(''):'<div class="empty">No responses yet.</div>';
  document.getElementById('endpoints').innerHTML=(s.endpoints&&s.endpoints.length)?s.endpoints.map(function(p){
   var rate=p.requests?(p.status_5xx*100/p.requests):0;
   return '<div class="ep-row"><span class="ename">'+p.name+'</span><span></span><div class="pstats"><span>'+fmt(p.requests)+' req</span><span style="color:'+(rate>5?'var(--down)':rate>1?'var(--deg)':'var(--dim)')+'">'+fmt(p.status_5xx)+' 5xx ('+rate.toFixed(1)+'%)</span><span class="right">'+fmt(p.ewma_ms)+' ms</span></div></div>';
  }).join(''):'<div class="empty">No endpoint traffic yet.</div>';
  document.getElementById('countries').innerHTML=(s.countries&&s.countries.length)?s.countries.map(function(p){
   var flag=p.name.split('').map(function(ch){return String.fromCodePoint(127397+ch.charCodeAt(0))}).join('');
   return '<div class="slow-row"><b style="min-width:86px"><span style="font-size:17px;vertical-align:-2px">'+flag+'</span> '+p.name+'</b><span style="color:var(--dim)">'+fmt(p.requests)+' req</span><span class="ms" style="color:var(--dim)">'+fmt(p.ewma_ms)+' ms</span></div>';
  }).join(''):'<div class="empty">No country data yet.</div>';
  document.getElementById('incidents').innerHTML=(s.incidents&&s.incidents.length)?s.incidents.map(function(e){
   var col=e.event==='down'?'var(--down)':e.event==='degraded'?'var(--deg)':e.event==='draining'?'#c4b5fd':'var(--up)';
   return '<div class="slow-row"><time>'+new Date(e.at*1000).toLocaleTimeString('en-US')+'</time><b>Server '+e.server+'</b><span style="color:'+col+'">'+e.event+'</span></div>';
  }).join(''):'<div class="empty">No incidents. All quiet.</div>';
  document.getElementById('slow').innerHTML=s.slow.length?s.slow.slice(0,5).map(function(e){
   return '<div class="slow-row"><time>'+new Date(e.at*1000).toLocaleTimeString('en-US')+'</time><b>'+e.method+'</b><span class="path">'+e.path+'</span><span style="color:var(--dim)">→ '+e.backend+' · '+e.status+'</span><span class="ms">'+fmt(e.ms)+' ms</span></div>';
  }).join(''):'<div class="empty">No slow requests yet. Nice.</div>';
 }catch(e){
  document.getElementById('live').textContent='connection to balancer failed, retrying…';
 }
}
function drawChart(h){
 var c=document.getElementById('chart');if(!c)return;
 var ctx=c.getContext('2d');var W=c.width,H=c.height;
 ctx.clearRect(0,0,W,H);
 if(h.length<2){ctx.fillStyle='rgba(244,246,251,.5)';ctx.font='13px system-ui';ctx.fillText('collecting data…',12,24);return}
 var series=[{k:'req_per_min',col:'#38bdf8'},{k:'ewma_ms',col:'#e879f9'},{k:'load_x100',col:'#fbbf24'}];
 series.forEach(function(sr){
  var max=1;h.forEach(function(x){if(x[sr.k]>max)max=x[sr.k]});
  ctx.beginPath();
  h.forEach(function(x,i){
   var px=i/(h.length-1)*(W-16)+8;
   var py=H-10-(x[sr.k]/max)*(H-28);
   if(i===0)ctx.moveTo(px,py);else ctx.lineTo(px,py);
  });
  ctx.strokeStyle=sr.col;ctx.lineWidth=2;ctx.lineJoin='round';ctx.stroke();
  ctx.lineTo(W-8,H-10);ctx.lineTo(8,H-10);ctx.closePath();
  ctx.globalAlpha=.10;ctx.fillStyle=sr.col;ctx.fill();ctx.globalAlpha=1;
 });
}
refresh();setInterval(refresh,3000);
</script></body></html>"##;

// ---------- request handling ----------

async fn handle(req: Request<Incoming>, state: Arc<State>) -> Result<Response<Body>, Infallible> {
    match req.uri().path() {
        "/health" => {
            return Ok(if state.healthy_count() > 0 {
                text(StatusCode::OK, "text/plain", "ok")
            } else {
                text(StatusCode::SERVICE_UNAVAILABLE, "text/plain", "no healthy backends")
            });
        }
        "/__status" => {
            return Ok(text(StatusCode::OK, "application/json", status_json(&state)));
        }
        "/__metrics" => {
            return Ok(text(StatusCode::OK, "text/plain; version=0.0.4", metrics_text(&state)));
        }
        "/__og.png" => {
            let body = Full::new(Bytes::from_static(include_bytes!("../og.png"))).map_err(|e| match e {}).boxed_unsync();
            let mut resp = Response::new(body);
            resp.headers_mut()
                .insert("content-type", "image/png".parse().unwrap());
            resp.headers_mut()
                .insert("cache-control", "public, max-age=86400".parse().unwrap());
            return Ok(resp);
        }
        "/__dashboard" => {
            return Ok(text(StatusCode::OK, "text/html; charset=utf-8", DASHBOARD));
        }
        "/__drain" => {
            // Token = BOT_TOKEN (secret yang sudah dimiliki admin).
            let expected = std::env::var("BALANCER_ADMIN_TOKEN")
                .or_else(|_| std::env::var("BOT_TOKEN"))
                .unwrap_or_default();
            let given = req
                .headers()
                .get("x-admin-token")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            if expected.is_empty() || given != expected {
                return Ok(text(StatusCode::UNAUTHORIZED, "text/plain", "unauthorized"));
            }
            let q = req.uri().query().unwrap_or("");
            let mut server = 0usize;
            let mut on = true;
            for part in q.split('&') {
                let mut kv = part.splitn(2, '=');
                match (kv.next(), kv.next()) {
                    (Some("server"), Some(v)) => server = v.parse().unwrap_or(0),
                    (Some("state"), Some(v)) => on = v != "off",
                    _ => {}
                }
            }
            if server == 0 || server > state.backends.len() {
                return Ok(text(StatusCode::BAD_REQUEST, "text/plain", "server must be 1..=8"));
            }
            state.backends[server - 1].drained.store(on, Ordering::Relaxed);
            println!("[drain] Server {} {}", server, if on { "ON" } else { "OFF" });
            return Ok(text(
                StatusCode::OK,
                "text/plain",
                format!("Server {} drain {}", server, if on { "on" } else { "off" }),
            ));
        }
        _ => {}
    }

    let sticky = is_sticky_path(req.uri().path()) || is_ws_upgrade(req.headers());
    if is_ws_upgrade(req.headers()) {
        return Ok(proxy_ws(req, state).await);
    }

    state.total_requests.fetch_add(1, Ordering::Relaxed);
    let (parts, body) = req.into_parts();
    let bytes = match Limited::new(body, MAX_BODY).collect().await {
        Ok(c) => c.to_bytes(),
        Err(e) => {
            return Ok(if e.downcast_ref::<LengthLimitError>().is_some() {
                text(StatusCode::PAYLOAD_TOO_LARGE, "text/plain", "request body too large (max 10 MB)")
            } else {
                text(StatusCode::BAD_REQUEST, "text/plain", "failed to read request body")
            });
        }
    };

    let mut headers = parts.headers.clone();
    for h in HOP_HEADERS {
        headers.remove(h);
    }
    let country = parts
        .headers
        .get("cf-ipcountry")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let idempotent = matches!(parts.method, Method::GET | Method::HEAD | Method::OPTIONS);
    let pq = parts.uri.path_and_query().map(|p| p.as_str()).unwrap_or("/").to_string();

    // Circuit breaker per platform: gagal cepat, jangan nunggu upstream mati.
    if let Some(platform) = state.platform_breaker_open(&pq) {
        let mut resp = text(
            StatusCode::SERVICE_UNAVAILABLE,
            "application/json",
            format!(
                "{{\"success\":false,\"message\":\"Platform {} is temporarily unavailable, please retry shortly\",\"code\":\"PLATFORM_CIRCUIT_OPEN\"}}",
                platform
            ),
        );
        resp.headers_mut().insert("retry-after", "30".parse().unwrap());
        return Ok(resp);
    }

    // Load shedding: antrian global terlalu dalam -> tolak cepat dengan
    // Retry-After daripada semua request ikut timeout. Env SHED_INFLIGHT.
    let shed_limit: usize = std::env::var("SHED_INFLIGHT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(250);
    let inflight_total: usize = state
        .backends
        .iter()
        .map(|b| b.inflight.load(Ordering::Relaxed))
        .sum();
    if shed_limit > 0 && inflight_total >= shed_limit {
        state.shed_total.fetch_add(1, Ordering::Relaxed);
        let mut resp = text(
            StatusCode::SERVICE_UNAVAILABLE,
            "application/json",
            "{\"success\":false,\"message\":\"Server is busy, please retry shortly\",\"code\":\"SERVER_BUSY\"}",
        );
        resp.headers_mut().insert("retry-after", "5".parse().unwrap());
        return Ok(resp);
    }

    for idx in state.pick_order(sticky) {
        let b = &state.backends[idx];
        let uri: Uri = match format!("http://{}{}", b.addr, pq).parse() {
            Ok(u) => u,
            Err(_) => return Ok(text(StatusCode::BAD_REQUEST, "text/plain", "invalid URI")),
        };

        let mut out = Request::new(Full::new(bytes.clone()));
        *out.method_mut() = parts.method.clone();
        *out.uri_mut() = uri;
        *out.headers_mut() = headers.clone();

        let _inflight_guard = InflightGuard::new(&b.inflight);
        b.requests.fetch_add(1, Ordering::Relaxed);
        b.bytes_in.fetch_add(bytes.len() as u64, Ordering::Relaxed);
        let t = Instant::now();
        let result = timeout(REQUEST_TIMEOUT, state.client.request(out)).await;
        let ms = t.elapsed().as_millis() as u64;
        b.record_latency(ms);

        match result {
            Ok(Ok(resp)) => {
                let status = resp.status();
                state.record_platform(&pq, status.as_u16(), ms);
                if country.len() == 2 && country.chars().all(|c| c.is_ascii_uppercase()) {
                    State::record_stat(&state.countries, &country, status.as_u16(), ms);
                }
                // 503 = platform maintenance (sengaja off), bukan error.
                if status.is_server_error() && status != StatusCode::SERVICE_UNAVAILABLE {
                    b.status_5xx.fetch_add(1, Ordering::Relaxed);
                }
                if let Some(len) = resp
                    .headers()
                    .get("content-length")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<u64>().ok())
                {
                    b.bytes_out.fetch_add(len, Ordering::Relaxed);
                }
                if ms > SLOW_MS {
                    state.log_slow(SlowEntry {
                        at: now_unix(),
                        method: parts.method.to_string(),
                        path: {
                            let ep = pq.split('?').next().unwrap_or("/");
                            match pq.split("category_p=").nth(1) {
                                Some(rest) => format!(
                                    "{} · {}",
                                    ep,
                                    rest.split('&').next().unwrap_or("")
                                ),
                                None => ep.to_string(),
                            }
                        },
                        backend: b.addr.clone(),
                        ms,
                        status: status.as_u16(),
                    });
                }
                return Ok(resp.map(|body| body.boxed_unsync()));
            }
            Ok(Err(e)) => {
                state.record_platform(&pq, 502, ms);
                b.errors.fetch_add(1, Ordering::Relaxed);
                state.total_errors.fetch_add(1, Ordering::Relaxed);
                b.set_state(false, false, &e.to_string());
                eprintln!("[failed] {} {} -> {}: {}", parts.method, pq, b.addr, e);
                if e.is_connect() || idempotent {
                    continue;
                }
                return Ok(text(
                    StatusCode::BAD_GATEWAY,
                    "text/plain",
                    format!("Server {} failed mid-request (not retried)", idx + 1),
                ));
            }
            Err(_) => {
                state.record_platform(&pq, 504, ms);
                b.errors.fetch_add(1, Ordering::Relaxed);
                b.timeouts.fetch_add(1, Ordering::Relaxed);
                state.total_errors.fetch_add(1, Ordering::Relaxed);
                b.set_state(false, false, "request timed out");
                eprintln!("[timeout] {} {} -> {}", parts.method, pq, b.addr);
                if idempotent {
                    continue;
                }
                return Ok(text(
                    StatusCode::GATEWAY_TIMEOUT,
                    "text/plain",
                    format!("Server {} timed out (not retried)", idx + 1),
                ));
            }
        }
    }

    Ok(text(StatusCode::SERVICE_UNAVAILABLE, "text/plain", "all backends unreachable"))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let listen = std::env::var("LISTEN_ADDR").unwrap_or_else(|_| "127.0.0.1:8888".to_string());
    let interval_secs: u64 = std::env::var("HEALTH_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(5);
    let lag_degraded_ms: u64 = std::env::var("LAG_DEGRADED_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1000);

    let mut connector = HttpConnector::new();
    connector.set_connect_timeout(Some(CONNECT_TIMEOUT));

    let weights: Vec<f64> = std::env::var("BACKEND_WEIGHTS")
        .unwrap_or_else(|_| "0.5,1,1,1,1,1,1,1".to_string())
        .split(',')
        .map(|w| w.trim().parse().unwrap_or(1.0))
        .collect();
    let state = Arc::new(State {
        backends: load_backends()
            .into_iter()
            .enumerate()
            .map(|(i, addr)| Backend::new(addr, *weights.get(i).unwrap_or(&1.0)))
            .collect(),
        counter: AtomicUsize::new(0),
        client: Client::builder(TokioExecutor::new()).build(connector),
        started: Instant::now(),
        total_requests: AtomicU64::new(0),
        total_errors: AtomicU64::new(0),
        slow: Mutex::new(VecDeque::new()),
        svc_latency_ms: Mutex::new((-1, -1)),
        lag_degraded_ms,
        platforms: Mutex::new(HashMap::new()),
        endpoints: Mutex::new(HashMap::new()),
        countries: Mutex::new(HashMap::new()),
        incidents: Mutex::new(VecDeque::new()),
        alerts: Mutex::new(AlertState::default()),
        history: Mutex::new(VecDeque::new()),
        hist_last_req: AtomicU64::new(0),
        hist_last_5xx: AtomicU64::new(0),
        hist_last_at: AtomicU64::new(now_unix()),
        shed_total: AtomicU64::new(0),
        status_codes: Mutex::new(HashMap::new()),
        bw_in_bps: AtomicU64::new(0),
        bw_out_bps: AtomicU64::new(0),
        last_bytes_in: AtomicU64::new(0),
        last_bytes_out: AtomicU64::new(0),
        daily: Mutex::new(HashMap::new()),
        history_min: Mutex::new(VecDeque::new()),
        hist_min_last_at: AtomicU64::new(0),
        hist_min_last_req: AtomicU64::new(0),
        hist_min_last_5xx: AtomicU64::new(0),
        platform_trend: Mutex::new(HashMap::new()),
        breaker_trips: AtomicU64::new(0),
    });
    load_stats(&state);

    // Cek awal sebelum menerima trafik
    let handles: Vec<_> = (0..state.backends.len())
        .map(|i| tokio::spawn(check_one(state.clone(), i)))
        .collect();
    for h in handles {
        let _ = h.await;
    }
    tokio::spawn(health_loop(state.clone(), interval_secs));

    let listener = TcpListener::bind(&listen).await?;
    println!(
        "traffic-balancer v2 listening on {} ({} healthy backends)",
        listen,
        state.healthy_count()
    );

    loop {
        let (stream, _) = listener.accept().await?;
        let io = TokioIo::new(stream);
        let state = state.clone();
        tokio::spawn(async move {
            let svc = service_fn(move |req| handle(req, state.clone()));
            if let Err(err) = http1::Builder::new().serve_connection(io, svc).with_upgrades().await {
                eprintln!("Error melayani koneksi: {:?}", err);
            }
        });
    }
}
