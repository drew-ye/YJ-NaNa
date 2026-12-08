use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde::{Deserialize, Serialize};
use serialport::{DataBits, Parity, SerialPort, StopBits};
use std::collections::HashMap;
use std::io::ErrorKind;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tauri::{AppHandle, Emitter, Manager, State};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket, TcpStream, UdpSocket};
use tokio::sync::{mpsc, watch};

struct AppState {
    session: Mutex<Option<Session>>,
}

struct Session {
    generation: u64,
    stop: watch::Sender<bool>,
    kind: SessionKind,
}

enum SessionKind {
    TcpClient {
        tx: mpsc::UnboundedSender<Vec<u8>>,
        peer: String,
    },
    TcpServer {
        clients: Arc<Mutex<HashMap<u64, ClientSlot>>>,
    },
    Udp {
        socket: Arc<UdpSocket>,
    },
    Serial {
        tx: mpsc::UnboundedSender<Vec<u8>>,
        peer: String,
    },
}

struct ClientSlot {
    peer: String,
    tx: mpsc::UnboundedSender<Vec<u8>>,
}

impl Drop for Session {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StartCfg {
    mode: String,
    remote_host: String,
    remote_port: u16,
    local_host: String,
    local_port: u16,
    serial_port: String,
    baud: u32,
    data_bits: u8,
    parity: String,
    stop_bits: u8,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SendCfg {
    text: String,
    mode: String,
    eol: String,
    #[serde(default = "default_encoding")]
    encoding: String,
    client_id: Option<u64>,
    udp_host: String,
    udp_port: u16,
}

fn default_encoding() -> String {
    "utf-8".into()
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct TraceEvent {
    dir: String,
    b64: String,
    text: String,
    peer: String,
    ts: u64,
    client_id: Option<u64>,
}

#[derive(Clone, Serialize)]
struct ClientEvent {
    action: String,
    id: Option<u64>,
    peer: String,
}

#[derive(Clone, Serialize)]
struct LinkEvent {
    up: bool,
    detail: String,
    generation: u64,
}

#[derive(Serialize)]
struct StartResult {
    detail: String,
    generation: u64,
}

#[derive(Serialize)]
struct ListedPort {
    name: String,
    detail: String,
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|err| err.into_inner())
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn next_generation() -> u64 {
    static GEN: AtomicU64 = AtomicU64::new(1);
    GEN.fetch_add(1, Ordering::Relaxed)
}

fn emit_trace(app: &AppHandle, dir: &str, bytes: &[u8], peer: &str, client_id: Option<u64>) {
    let _ = app.emit(
        "trace",
        TraceEvent {
            dir: dir.to_string(),
            b64: STANDARD.encode(bytes),
            text: String::new(),
            peer: peer.to_string(),
            ts: now_ms(),
            client_id,
        },
    );
}

fn emit_sys(app: &AppHandle, text: &str) {
    let _ = app.emit(
        "trace",
        TraceEvent {
            dir: "sys".into(),
            b64: String::new(),
            text: text.to_string(),
            peer: String::new(),
            ts: now_ms(),
            client_id: None,
        },
    );
}

fn emit_link(app: &AppHandle, up: bool, detail: &str, generation: u64) {
    let _ = app.emit(
        "link",
        LinkEvent {
            up,
            detail: detail.to_string(),
            generation,
        },
    );
}

fn emit_client_reset(app: &AppHandle) {
    let _ = app.emit(
        "clients",
        ClientEvent {
            action: "reset".into(),
            id: None,
            peer: String::new(),
        },
    );
}

fn close_session_if(app: &AppHandle, generation: u64, reason: &str) -> bool {
    let state = app.state::<AppState>();
    let mut guard = lock(&state.session);
    if guard.as_ref().map(|session| session.generation) != Some(generation) {
        return false;
    }
    guard.take();
    drop(guard);
    if !reason.is_empty() {
        emit_sys(app, reason);
    }
    emit_link(app, false, "未连接", generation);
    emit_client_reset(app);
    true
}

fn clean_host(value: &str) -> &str {
    let value = value.trim();
    value
        .strip_prefix('[')
        .and_then(|inner| inner.strip_suffix(']'))
        .unwrap_or(value)
}

fn parse_ip(value: &str) -> Result<IpAddr, String> {
    let value = clean_host(value);
    if value.is_empty() || value == "0.0.0.0" {
        return Ok(IpAddr::V4(Ipv4Addr::UNSPECIFIED));
    }
    if value == "::" {
        return Ok(IpAddr::V6(Ipv6Addr::UNSPECIFIED));
    }
    value
        .parse()
        .map_err(|_| format!("地址无效：{value}"))
}

fn parse_hex(input: &str) -> Result<Vec<u8>, String> {
    let mut hex = String::new();
    for raw in input.split(|c: char| c.is_whitespace() || matches!(c, ',' | ';' | ':' | '-')) {
        let token = raw.trim();
        if token.is_empty() {
            continue;
        }
        let token = token
            .strip_prefix("0x")
            .or_else(|| token.strip_prefix("0X"))
            .unwrap_or(token);
        if token.is_empty() || !token.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(format!("无法解析「{raw}」"));
        }
        if token.len() > 2 {
            if token.len() % 2 != 0 {
                return Err("十六进制位数应为偶数".into());
            }
            hex.push_str(token);
            continue;
        }
        if token.len() == 1 {
            hex.push('0');
        }
        hex.push_str(token);
    }
    if hex.is_empty() {
        return Ok(Vec::new());
    }
    (0..hex.len())
        .step_by(2)
        .map(|index| {
            u8::from_str_radix(&hex[index..index + 2], 16)
                .map_err(|_| "十六进制格式不正确".to_string())
        })
        .collect()
}

fn apply_eol(mut bytes: Vec<u8>, eol: &str) -> Vec<u8> {
    match eol {
        "lf" => bytes.extend_from_slice(b"\n"),
        "cr" => bytes.extend_from_slice(b"\r"),
        "crlf" => bytes.extend_from_slice(b"\r\n"),
        _ => {}
    }
    bytes
}

fn encode_text(text: &str, encoding: &str) -> Result<Vec<u8>, String> {
    if encoding != "gbk" {
        return Ok(text.as_bytes().to_vec());
    }
    let mut encoder = encoding_rs::GBK.new_encoder();
    let mut out = Vec::with_capacity(text.len() * 2);
    let (result, _) = encoder.encode_from_utf8_to_vec_without_replacement(text, &mut out, true);
    match result {
        encoding_rs::EncoderResult::InputEmpty => Ok(out),
        encoding_rs::EncoderResult::Unmappable(_) => Err("有字符无法用 GBK 表示".into()),
        encoding_rs::EncoderResult::OutputFull => Err("GBK 编码失败".into()),
    }
}

fn build_payload(cfg: &SendCfg) -> Result<Vec<u8>, String> {
    let bytes = match cfg.mode.as_str() {
        "hex" => parse_hex(&cfg.text)?,
        _ => encode_text(&cfg.text, &cfg.encoding)?,
    };
    let bytes = apply_eol(bytes, &cfg.eol);
    if bytes.is_empty() {
        return Err("没有可发送的数据".into());
    }
    Ok(bytes)
}

fn data_bits(value: u8) -> Result<DataBits, String> {
    match value {
        5 => Ok(DataBits::Five),
        6 => Ok(DataBits::Six),
        7 => Ok(DataBits::Seven),
        8 => Ok(DataBits::Eight),
        _ => Err("数据位只支持 5 到 8".into()),
    }
}

fn parity(value: &str) -> Result<Parity, String> {
    match value {
        "none" => Ok(Parity::None),
        "even" => Ok(Parity::Even),
        "odd" => Ok(Parity::Odd),
        _ => Err("校验只支持无、偶、奇".into()),
    }
}

fn stop_bits(value: u8) -> Result<StopBits, String> {
    match value {
        1 => Ok(StopBits::One),
        2 => Ok(StopBits::Two),
        _ => Err("停止位只支持 1 或 2".into()),
    }
}

fn parity_letter(value: &str) -> &'static str {
    match value {
        "even" => "E",
        "odd" => "O",
        _ => "N",
    }
}

fn socket_for(ip: IpAddr) -> Result<TcpSocket, String> {
    match ip {
        IpAddr::V4(_) => TcpSocket::new_v4().map_err(|err| err.to_string()),
        IpAddr::V6(_) => TcpSocket::new_v6().map_err(|err| err.to_string()),
    }
}

async fn connect_tcp_client(cfg: &StartCfg) -> Result<TcpStream, String> {
    let host = clean_host(&cfg.remote_host);
    if host.is_empty() {
        return Err("填写远端地址".into());
    }
    if cfg.remote_port == 0 {
        return Err("远端端口不能为 0".into());
    }
    let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host, cfg.remote_port))
        .await
        .map_err(|err| format!("解析失败：{err}"))?
        .collect();
    if addrs.is_empty() {
        return Err("没有解析到地址".into());
    }
    let local_ip = parse_ip(&cfg.local_host)?;
    if cfg.local_port == 0 && local_ip.is_unspecified() {
        return TcpStream::connect(addrs.as_slice())
            .await
            .map_err(|err| format!("连接失败：{err}"));
    }
    let remote = addrs
        .iter()
        .copied()
        .find(|addr| match local_ip {
            IpAddr::V4(_) => addr.is_ipv4(),
            IpAddr::V6(_) => addr.is_ipv6(),
        })
        .or_else(|| addrs.first().copied())
        .ok_or_else(|| "没有解析到地址".to_string())?;
    let bind_ip = if local_ip.is_unspecified() {
        if remote.is_ipv4() {
            IpAddr::V4(Ipv4Addr::UNSPECIFIED)
        } else {
            IpAddr::V6(Ipv6Addr::UNSPECIFIED)
        }
    } else if (local_ip.is_ipv4() && remote.is_ipv4()) || (local_ip.is_ipv6() && remote.is_ipv6()) {
        local_ip
    } else {
        return Err("本地地址和远端地址的协议不一致".into());
    };
    let socket = socket_for(bind_ip)?;
    let _ = socket.set_reuseaddr(true);
    socket
        .bind(SocketAddr::new(bind_ip, cfg.local_port))
        .map_err(|err| format!("绑定本地端口失败：{err}"))?;
    socket
        .connect(remote)
        .await
        .map_err(|err| format!("连接失败：{err}"))
}

fn spawn_tcp_client(
    app: AppHandle,
    generation: u64,
    stream: TcpStream,
    mut outbound: mpsc::UnboundedReceiver<Vec<u8>>,
    mut stop: watch::Receiver<bool>,
    peer: String,
) {
    tokio::spawn(async move {
        let (mut reader, mut writer) = stream.into_split();
        let mut buf = vec![0u8; 16384];
        loop {
            tokio::select! {
                changed = stop.changed() => {
                    if changed.is_err() || *stop.borrow() {
                        break;
                    }
                }
                incoming = outbound.recv() => {
                    match incoming {
                        Some(bytes) => {
                            if let Err(err) = writer.write_all(&bytes).await {
                                close_session_if(&app, generation, &format!("发送失败：{err}"));
                                break;
                            }
                        }
                        None => break,
                    }
                }
                result = reader.read(&mut buf) => {
                    match result {
                        Ok(0) => {
                            close_session_if(&app, generation, "对端已关闭连接");
                            break;
                        }
                        Ok(size) => emit_trace(&app, "rx", &buf[..size], &peer, None),
                        Err(err) => {
                            close_session_if(&app, generation, &format!("接收中断：{err}"));
                            break;
                        }
                    }
                }
            }
        }
    });
}

fn spawn_server_client(
    app: AppHandle,
    stream: TcpStream,
    id: u64,
    peer: String,
    mut outbound: mpsc::UnboundedReceiver<Vec<u8>>,
    mut stop: watch::Receiver<bool>,
    clients: Arc<Mutex<HashMap<u64, ClientSlot>>>,
) {
    tokio::spawn(async move {
        let (mut reader, mut writer) = stream.into_split();
        let mut buf = vec![0u8; 16384];
        loop {
            tokio::select! {
                changed = stop.changed() => {
                    if changed.is_err() || *stop.borrow() {
                        break;
                    }
                }
                incoming = outbound.recv() => {
                    match incoming {
                        Some(bytes) => {
                            if writer.write_all(&bytes).await.is_err() {
                                break;
                            }
                        }
                        None => break,
                    }
                }
                result = reader.read(&mut buf) => {
                    match result {
                        Ok(0) | Err(_) => break,
                        Ok(size) => emit_trace(&app, "rx", &buf[..size], &peer, Some(id)),
                    }
                }
            }
        }
        let stopped = *stop.borrow();
        lock(&clients).remove(&id);
        if !stopped {
            let _ = app.emit(
                "clients",
                ClientEvent {
                    action: "leave".into(),
                    id: Some(id),
                    peer: peer.clone(),
                },
            );
            emit_sys(&app, &format!("客户端已断开 {peer}"));
        }
    });
}

fn spawn_tcp_server(
    app: AppHandle,
    generation: u64,
    listener: TcpListener,
    mut stop: watch::Receiver<bool>,
    clients: Arc<Mutex<HashMap<u64, ClientSlot>>>,
) {
    tokio::spawn(async move {
        let next_id = AtomicU64::new(1);
        loop {
            tokio::select! {
                changed = stop.changed() => {
                    if changed.is_err() || *stop.borrow() {
                        break;
                    }
                }
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, peer_addr)) => {
                            let _ = stream.set_nodelay(true);
                            let id = next_id.fetch_add(1, Ordering::Relaxed);
                            let peer = peer_addr.to_string();
                            let (tx, rx) = mpsc::unbounded_channel();
                            lock(&clients).insert(id, ClientSlot { peer: peer.clone(), tx });
                            let _ = app.emit(
                                "clients",
                                ClientEvent {
                                    action: "join".into(),
                                    id: Some(id),
                                    peer: peer.clone(),
                                },
                            );
                            emit_sys(&app, &format!("客户端接入 {peer}"));
                            spawn_server_client(
                                app.clone(),
                                stream,
                                id,
                                peer,
                                rx,
                                stop.clone(),
                                clients.clone(),
                            );
                        }
                        Err(err) => {
                            if !*stop.borrow() {
                                close_session_if(&app, generation, &format!("监听中断：{err}"));
                            }
                            break;
                        }
                    }
                }
            }
        }
    });
}

fn spawn_udp(
    app: AppHandle,
    generation: u64,
    socket: Arc<UdpSocket>,
    mut stop: watch::Receiver<bool>,
) {
    tokio::spawn(async move {
        let mut buf = vec![0u8; 65535];
        loop {
            tokio::select! {
                changed = stop.changed() => {
                    if changed.is_err() || *stop.borrow() {
                        break;
                    }
                }
                result = socket.recv_from(&mut buf) => {
                    match result {
                        Ok((size, peer)) => emit_trace(&app, "rx", &buf[..size], &peer.to_string(), None),
                        Err(err) => {
                            if !*stop.borrow() {
                                close_session_if(&app, generation, &format!("接收中断：{err}"));
                            }
                            break;
                        }
                    }
                }
            }
        }
    });
}

fn spawn_serial(
    app: AppHandle,
    generation: u64,
    mut port: Box<dyn SerialPort>,
    mut outbound: mpsc::UnboundedReceiver<Vec<u8>>,
    stop: watch::Receiver<bool>,
    peer: String,
) {
    std::thread::spawn(move || {
        let mut buf = [0u8; 4096];
        loop {
            if *stop.borrow() {
                break;
            }
            let mut failed = false;
            while let Ok(bytes) = outbound.try_recv() {
                if let Err(err) = write_serial(&mut port, &bytes) {
                    close_session_if(&app, generation, &format!("发送失败：{err}"));
                    failed = true;
                    break;
                }
            }
            if failed || *stop.borrow() {
                break;
            }
            match port.read(&mut buf) {
                Ok(size) if size > 0 => emit_trace(&app, "rx", &buf[..size], &peer, None),
                Ok(_) => {}
                Err(err) if err.kind() == ErrorKind::TimedOut => {}
                Err(err) => {
                    if !*stop.borrow() {
                        close_session_if(&app, generation, &format!("串口读取中断：{err}"));
                    }
                    break;
                }
            }
        }
    });
}

fn write_serial(port: &mut Box<dyn SerialPort>, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    port.write_all(bytes)?;
    port.flush()
}

#[tauri::command]
fn list_local_addrs() -> Vec<String> {
    let mut ips = vec!["0.0.0.0".to_string(), "127.0.0.1".to_string()];
    if let Ok(list) = if_addrs::get_if_addrs() {
        for iface in list {
            let IpAddr::V4(ip) = iface.ip() else {
                continue;
            };
            if ip.is_loopback() || ip.is_unspecified() {
                continue;
            }
            let text = ip.to_string();
            if !ips.contains(&text) {
                ips.push(text);
            }
        }
    }
    ips
}

#[tauri::command]
fn list_serial_ports() -> Result<Vec<ListedPort>, String> {
    let ports = serialport::available_ports().map_err(|err| format!("读取串口失败：{err}"))?;
    Ok(ports
        .into_iter()
        .map(|port| {
            let detail = match port.port_type {
                serialport::SerialPortType::UsbPort(info) => {
                    let mut parts = Vec::new();
                    if let Some(name) = info.manufacturer {
                        parts.push(name);
                    }
                    if let Some(name) = info.product {
                        parts.push(name);
                    }
                    parts.join(" ")
                }
                serialport::SerialPortType::BluetoothPort => "蓝牙".into(),
                _ => String::new(),
            };
            ListedPort {
                name: port.port_name,
                detail,
            }
        })
        .collect())
}

#[tauri::command]
async fn start_session(
    app: AppHandle,
    state: State<'_, AppState>,
    cfg: StartCfg,
) -> Result<StartResult, String> {
    {
        let mut guard = lock(&state.session);
        guard.take();
    }
    emit_client_reset(&app);

    let generation = next_generation();
    let (stop_tx, stop_rx) = watch::channel(false);
    let (kind, detail, boot) = open_link(&cfg).await?;
    {
        let mut guard = lock(&state.session);
        *guard = Some(Session {
            generation,
            stop: stop_tx,
            kind,
        });
    }
    boot.start(app.clone(), generation, stop_rx);
    emit_sys(&app, &detail);
    emit_link(&app, true, &detail, generation);
    Ok(StartResult { detail, generation })
}

enum Boot {
    TcpClient {
        stream: TcpStream,
        outbound: mpsc::UnboundedReceiver<Vec<u8>>,
        peer: String,
    },
    TcpServer {
        listener: TcpListener,
        clients: Arc<Mutex<HashMap<u64, ClientSlot>>>,
    },
    Udp {
        socket: Arc<UdpSocket>,
    },
    Serial {
        port: Box<dyn SerialPort>,
        outbound: mpsc::UnboundedReceiver<Vec<u8>>,
        peer: String,
    },
}

impl Boot {
    fn start(self, app: AppHandle, generation: u64, stop_rx: watch::Receiver<bool>) {
        match self {
            Boot::TcpClient {
                stream,
                outbound,
                peer,
            } => spawn_tcp_client(app, generation, stream, outbound, stop_rx, peer),
            Boot::TcpServer { listener, clients } => {
                spawn_tcp_server(app, generation, listener, stop_rx, clients)
            }
            Boot::Udp { socket } => spawn_udp(app, generation, socket, stop_rx),
            Boot::Serial {
                port,
                outbound,
                peer,
            } => spawn_serial(app, generation, port, outbound, stop_rx, peer),
        }
    }
}

async fn open_link(cfg: &StartCfg) -> Result<(SessionKind, String, Boot), String> {
    match cfg.mode.as_str() {
        "tcp-client" => {
            let stream = connect_tcp_client(cfg).await?;
            let _ = stream.set_nodelay(true);
            let peer = stream.peer_addr().map(|addr| addr.to_string()).unwrap_or_else(|_| {
                format!("{}:{}", clean_host(&cfg.remote_host), cfg.remote_port)
            });
            let local = stream
                .local_addr()
                .map(|addr| format!("，本地 {addr}"))
                .unwrap_or_default();
            let (tx, outbound) = mpsc::unbounded_channel();
            let detail = format!("已连接 {peer}{local}");
            Ok((
                SessionKind::TcpClient {
                    tx,
                    peer: peer.clone(),
                },
                detail,
                Boot::TcpClient {
                    stream,
                    outbound,
                    peer,
                },
            ))
        }
        "tcp-server" => {
            if cfg.local_port == 0 {
                return Err("监听端口不能为 0".into());
            }
            let ip = parse_ip(&cfg.local_host)?;
            let socket = socket_for(ip)?;
            let _ = socket.set_reuseaddr(true);
            socket
                .bind(SocketAddr::new(ip, cfg.local_port))
                .map_err(|err| format!("监听失败：{err}"))?;
            let listener = socket
                .listen(128)
                .map_err(|err| format!("监听失败：{err}"))?;
            let bound = listener
                .local_addr()
                .map(|addr| addr.to_string())
                .unwrap_or_else(|_| format!("{ip}:{}", cfg.local_port));
            let clients = Arc::new(Mutex::new(HashMap::new()));
            Ok((
                SessionKind::TcpServer {
                    clients: clients.clone(),
                },
                format!("正在监听 {bound}"),
                Boot::TcpServer { listener, clients },
            ))
        }
        "udp" => {
            let ip = parse_ip(&cfg.local_host)?;
            let socket = UdpSocket::bind(SocketAddr::new(ip, cfg.local_port))
                .await
                .map_err(|err| format!("绑定失败：{err}"))?;
            let bound = socket
                .local_addr()
                .map(|addr| addr.to_string())
                .unwrap_or_else(|_| format!("{ip}:{}", cfg.local_port));
            let socket = Arc::new(socket);
            Ok((
                SessionKind::Udp {
                    socket: socket.clone(),
                },
                format!("已绑定 {bound}"),
                Boot::Udp { socket },
            ))
        }
        "serial" => {
            let name = cfg.serial_port.trim().to_string();
            if name.is_empty() {
                return Err("先选择串口".into());
            }
            if cfg.baud == 0 {
                return Err("波特率不能为 0".into());
            }
            let bits = data_bits(cfg.data_bits)?;
            let parity = parity(&cfg.parity)?;
            let stops = stop_bits(cfg.stop_bits)?;
            let phrase = format!(
                "{} {}{}{}",
                cfg.baud,
                cfg.data_bits,
                parity_letter(&cfg.parity),
                cfg.stop_bits
            );
            let port_name = name.clone();
            let baud = cfg.baud;
            let port = tokio::task::spawn_blocking(move || {
                serialport::new(&port_name, baud)
                    .data_bits(bits)
                    .parity(parity)
                    .stop_bits(stops)
                    .timeout(Duration::from_millis(60))
                    .open()
                    .map_err(|err| format!("打开串口失败：{err}"))
            })
            .await
            .map_err(|err| err.to_string())??;
            let (tx, outbound) = mpsc::unbounded_channel();
            let peer = format!("{name} {phrase}");
            Ok((
                SessionKind::Serial {
                    tx,
                    peer: peer.clone(),
                },
                format!("已打开 {name}  {phrase}"),
                Boot::Serial {
                    port,
                    outbound,
                    peer,
                },
            ))
        }
        _ => Err("未知协议".into()),
    }
}

#[tauri::command]
fn stop_session(app: AppHandle, state: State<'_, AppState>) {
    let mut guard = lock(&state.session);
    let Some(generation) = guard.as_ref().map(|session| session.generation) else {
        return;
    };
    guard.take();
    drop(guard);
    emit_sys(&app, "已断开");
    emit_link(&app, false, "未连接", generation);
    emit_client_reset(&app);
}

enum PendingSend {
    Logged {
        peer: String,
        client_id: Option<u64>,
    },
    Udp(Arc<UdpSocket>),
}

#[tauri::command]
async fn send_data(app: AppHandle, state: State<'_, AppState>, cfg: SendCfg) -> Result<(), String> {
    let bytes = build_payload(&cfg)?;
    let pending = {
        let guard = lock(&state.session);
        let session = guard.as_ref().ok_or("还没有连接")?;
        match &session.kind {
            SessionKind::TcpClient { tx, peer } => {
                tx.send(bytes.clone())
                    .map_err(|_| "连接已断开".to_string())?;
                PendingSend::Logged {
                    peer: peer.clone(),
                    client_id: None,
                }
            }
            SessionKind::Serial { tx, peer } => {
                tx.send(bytes.clone())
                    .map_err(|_| "串口已关闭".to_string())?;
                PendingSend::Logged {
                    peer: peer.clone(),
                    client_id: None,
                }
            }
            SessionKind::TcpServer { clients } => {
                let client_guard = lock(clients);
                let targets: Vec<(String, mpsc::UnboundedSender<Vec<u8>>)> =
                    if let Some(id) = cfg.client_id {
                        let slot = client_guard.get(&id).ok_or("这个客户端已经断开")?;
                        vec![(slot.peer.clone(), slot.tx.clone())]
                    } else if client_guard.is_empty() {
                        return Err("还没有客户端连入".into());
                    } else {
                        client_guard
                            .values()
                            .map(|slot| (slot.peer.clone(), slot.tx.clone()))
                            .collect()
                    };
                drop(client_guard);
                let label = if targets.len() == 1 {
                    targets[0].0.clone()
                } else {
                    format!("全部 {} 个客户端", targets.len())
                };
                let delivered = targets
                    .iter()
                    .filter(|(_, tx)| tx.send(bytes.clone()).is_ok())
                    .count();
                if delivered == 0 {
                    return Err("发送失败，客户端已断开".into());
                }
                PendingSend::Logged {
                    peer: label,
                    client_id: cfg.client_id,
                }
            }
            SessionKind::Udp { socket } => PendingSend::Udp(socket.clone()),
        }
    };

    let (peer, client_id) = match pending {
        PendingSend::Logged { peer, client_id } => (peer, client_id),
        PendingSend::Udp(socket) => {
            let host = clean_host(&cfg.udp_host);
            if host.is_empty() {
                return Err("填写远端地址".into());
            }
            if cfg.udp_port == 0 {
                return Err("远端端口不能为 0".into());
            }
            let remote = tokio::net::lookup_host((host, cfg.udp_port))
                .await
                .map_err(|err| format!("解析失败：{err}"))?
                .next()
                .ok_or_else(|| "没有解析到地址".to_string())?;
            socket
                .send_to(&bytes, remote)
                .await
                .map_err(|err| format!("发送失败：{err}"))?;
            (remote.to_string(), None)
        }
    };
    emit_trace(&app, "tx", &bytes, &peer, client_id);
    Ok(())
}

#[tauri::command]
async fn save_log(content: String) -> Result<bool, String> {
    let picked = tokio::task::spawn_blocking(|| {
        rfd::FileDialog::new()
            .set_title("保存记录")
            .set_file_name("YJ-NaNa.txt")
            .add_filter("文本", &["txt", "log"])
            .save_file()
    })
    .await
    .map_err(|err| err.to_string())?;
    let Some(path) = picked else {
        return Ok(false);
    };
    tokio::fs::write(path, content)
        .await
        .map_err(|err| format!("保存失败：{err}"))?;
    Ok(true)
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .plugin(tauri_plugin_opener::init())
        .manage(AppState {
            session: Mutex::new(None),
        })
        .invoke_handler(tauri::generate_handler![
            list_local_addrs,
            list_serial_ports,
            start_session,
            stop_session,
            send_data,
            save_log
        ])
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}

#[cfg(test)]
mod tests {
    use super::{apply_eol, encode_text, parse_hex};

    #[test]
    fn parses_hex_forms() {
        assert_eq!(parse_hex("01 0A FF").unwrap(), vec![0x01, 0x0A, 0xFF]);
        assert_eq!(parse_hex("010AFF").unwrap(), vec![0x01, 0x0A, 0xFF]);
        assert_eq!(parse_hex("0x01, 0x2").unwrap(), vec![0x01, 0x02]);
        assert_eq!(parse_hex("01-02").unwrap(), vec![0x01, 0x02]);
        assert!(parse_hex("0G").is_err());
        assert!(parse_hex("").unwrap().is_empty());
    }

    #[test]
    fn appends_line_endings() {
        assert_eq!(apply_eol(b"hi".to_vec(), "crlf"), b"hi\r\n");
        assert_eq!(apply_eol(b"hi".to_vec(), "none"), b"hi");
    }

    #[test]
    fn encodes_chinese_as_gbk() {
        assert_eq!(encode_text("你好", "gbk").unwrap(), vec![0xC4, 0xE3, 0xBA, 0xC3]);
        assert_eq!(encode_text("你好", "utf-8").unwrap(), "你好".as_bytes());
    }

    #[tokio::test]
    async fn tcp_client_round_trip() {
        use super::{connect_tcp_client, StartCfg};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 16];
            let n = sock.read(&mut buf).await.unwrap();
            sock.write_all(&buf[..n]).await.unwrap();
        });
        let mut stream = connect_tcp_client(&StartCfg {
            mode: "tcp-client".into(),
            remote_host: "127.0.0.1".into(),
            remote_port: port,
            local_host: "0.0.0.0".into(),
            local_port: 0,
            serial_port: String::new(),
            baud: 115200,
            data_bits: 8,
            parity: "none".into(),
            stop_bits: 1,
        })
        .await
        .unwrap();
        let _ = stream.set_nodelay(true);
        stream.write_all(b"ping").await.unwrap();
        let mut buf = [0u8; 16];
        let n = stream.read(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"ping");
        server.await.unwrap();
    }
}
