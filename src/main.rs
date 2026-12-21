//! dot-llm: an MCP server that gives LLM agents a token-efficient view of a
//! project and its `.llm/` folder (rules, map, state, queue, workflows, feature log).
//!
//! Transports:
//!   * stdio (default): newline-delimited JSON-RPC on stdin/stdout.
//!   * HTTP (`DOT_LLM_HTTP` set, or `--http`): `POST /mcp`, Bearer-token protected.
//!
//! Environment:
//!   DOT_LLM_HTTP           enable HTTP mode; value is a port or `host:port` (default 127.0.0.1:8787)
//!   DOT_LLM_ROOTS          allowed project roots (PATH-style list). Required in HTTP mode.
//!   DOT_LLM_TOKEN          Bearer token for HTTP mode (min. 16 chars)
//!   DOT_LLM_ORIGINS        comma-separated allowed `Origin` headers (browsers); none => reject Origin
//!   DOT_LLM_SCAFFOLD_ANY   scaffold `.llm/` even in folders without project markers

use serde_json::{json, Map, Value};
use std::collections::HashSet;
use std::env;
use std::fs;
use std::io::{self, BufRead, Read, Write};
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const MIN_TOKEN_LEN: usize = 16;
const MAX_BODY: usize = 1 << 20;
const MAX_HEADERS: usize = 16 * 1024;
const DEFAULT_READ_CAP: usize = 50;
const SUPPORTED_PROTOCOLS: [&str; 3] = ["2025-06-18", "2025-03-26", "2024-11-05"];

const SKIP_DIRS: [&str; 11] = [
    ".git", "node_modules", "vendor", "dist", "build", "target", ".next", ".cache", "__pycache__",
    "var", ".llm",
];

const MARKERS: [&str; 22] = [
    ".git", ".hg", ".svn", "Cargo.toml", "package.json", "pyproject.toml", "go.mod",
    "composer.json", "Gemfile", "pom.xml", "build.gradle", "CMakeLists.txt", "Makefile",
    "setup.py", "requirements.txt", "opencode.json", "deno.json", "flake.nix", "mix.exs",
    "pubspec.yaml", ".llm", "tsconfig.json",
];

const T_RULES: &str = include_str!("templates/rules.md");
const T_MAP: &str = include_str!("templates/map.md");
const T_STATE: &str = include_str!("templates/state.md");
const T_QUEUE: &str = include_str!("templates/queue.md");
const T_FEATURE: &str = include_str!("templates/feature.md");
const T_WF_BUGFIX: &str = include_str!("templates/workflows/bugfix.md");
const T_WF_FEATURE: &str = include_str!("templates/workflows/feature.md");
const T_WF_TODO: &str = include_str!("templates/workflows/todo.md");

// ───────────────────────────── config & entry ─────────────────────────────

struct Cfg {
    roots: Vec<PathBuf>,
    remote: bool,
}

fn main() {
    let args: Vec<String> = env::args().skip(1).collect();
    let http_env = env::var("DOT_LLM_HTTP").ok().filter(|v| !v.is_empty());
    let want_http = http_env.is_some() || args.iter().any(|a| a == "--http" || a == "--port");

    let roots = match parse_roots() {
        Ok(r) => r,
        Err(e) => die(&e),
    };
    if want_http {
        if roots.is_empty() {
            die("HTTP mode needs DOT_LLM_ROOTS: colon-separated existing folders (not /)");
        }
        let token = env::var("DOT_LLM_TOKEN").unwrap_or_default();
        if token.len() < MIN_TOKEN_LEN {
            die(&format!("HTTP mode needs DOT_LLM_TOKEN with at least {MIN_TOKEN_LEN} characters"));
        }
        let addr = match http_addr(http_env.as_deref(), &args) {
            Ok(a) => a,
            Err(e) => die(&e),
        };
        let cfg = Arc::new(Cfg { roots, remote: true });
        serve_http(cfg, &addr, token);
    } else {
        let cfg = Cfg { roots, remote: false };
        serve_stdio(&cfg);
    }
}

fn die(msg: &str) -> ! {
    eprintln!("dot-llm: {msg}");
    std::process::exit(2);
}

fn parse_roots() -> Result<Vec<PathBuf>, String> {
    let raw = match env::var_os("DOT_LLM_ROOTS") {
        Some(r) if !r.is_empty() => r,
        _ => return Ok(vec![]),
    };
    let mut out = Vec::new();
    for p in env::split_paths(&raw).filter(|p| !p.as_os_str().is_empty()) {
        let c = p.canonicalize().map_err(|_| {
            "HTTP mode needs DOT_LLM_ROOTS: colon-separated existing folders (not /)".to_string()
        })?;
        if !c.is_dir() || c.parent().is_none() {
            return Err("HTTP mode needs DOT_LLM_ROOTS: colon-separated existing folders (not /)".into());
        }
        out.push(c);
    }
    Ok(out)
}

fn http_addr(env_val: Option<&str>, args: &[String]) -> Result<String, String> {
    let mut addr = "127.0.0.1:8787".to_string();
    if let Some(v) = env_val {
        if let Ok(p) = v.parse::<u16>() {
            addr = format!("127.0.0.1:{p}");
        } else if v.contains(':') {
            addr = v.to_string();
        }
    }
    let mut i = 0;
    while i < args.len() {
        if args[i] == "--port" {
            let p = args.get(i + 1).and_then(|v| v.parse::<u16>().ok()).ok_or("invalid port value")?;
            let host = addr.rsplit_once(':').map(|(h, _)| h).unwrap_or("127.0.0.1");
            addr = format!("{host}:{p}");
            i += 1;
        }
        i += 1;
    }
    Ok(addr)
}

// ───────────────────────────── transports ─────────────────────────────

fn serve_stdio(cfg: &Cfg) {
    let stdin = io::stdin();
    let stdout = io::stdout();
    for line in stdin.lock().lines() {
        let Ok(line) = line else { break };
        if line.trim().is_empty() {
            continue;
        }
        let reply = match serde_json::from_str::<Value>(&line) {
            Ok(msg) => handle_msg(cfg, &msg),
            Err(e) => {
                eprintln!("dot-llm: parse error: {e}");
                Some(json!({"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"Parse error"}}))
            }
        };
        if let Some(r) = reply {
            let mut out = stdout.lock();
            let _ = writeln!(out, "{r}");
            let _ = out.flush();
        }
    }
}

fn serve_http(cfg: Arc<Cfg>, addr: &str, token: String) {
    let sock = match addr.to_socket_addrs().ok().and_then(|mut a| a.next()) {
        Some(s) => s,
        None => die("could not resolve to any addresses"),
    };
    let listener = match TcpListener::bind(sock) {
        Ok(l) => l,
        Err(e) => die(&format!("cannot listen on {addr}: {e}")),
    };
    let roots: Vec<String> = cfg.roots.iter().map(|r| r.display().to_string()).collect();
    eprintln!("dot-llm: listening on http://{addr}/mcp, roots: {}", roots.join(", "));
    let origins: Arc<Vec<String>> = Arc::new(
        env::var("DOT_LLM_ORIGINS")
            .unwrap_or_default()
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect(),
    );
    let token = Arc::new(token);
    for conn in listener.incoming().flatten() {
        let (cfg, token, origins) = (cfg.clone(), token.clone(), origins.clone());
        thread::spawn(move || handle_conn(conn, &cfg, &token, &origins));
    }
}

fn status_text(code: u16) -> &'static str {
    match code {
        200 => "OK",
        202 => "Accepted",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        411 => "Length Required",
        413 => "Payload Too Large",
        431 => "Request Header Fields Too Large",
        _ => "Service Unavailable",
    }
}

fn respond(s: &mut TcpStream, code: u16, extra: &[(&str, &str)], body: &str) {
    let mut head = format!("HTTP/1.1 {code} {}\r\n", status_text(code));
    head.push_str("Content-Type: application/json\r\n");
    for (k, v) in extra {
        head.push_str(&format!("{k}: {v}\r\n"));
    }
    head.push_str(&format!("Content-Length: {}\r\nConnection: close\r\n\r\n", body.len()));
    let _ = s.write_all(head.as_bytes());
    let _ = s.write_all(body.as_bytes());
    let _ = s.flush();
}

fn find_bytes(hay: &[u8], needle: &[u8]) -> Option<usize> {
    hay.windows(needle.len()).position(|w| w == needle)
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn handle_conn(mut s: TcpStream, cfg: &Cfg, token: &str, origins: &[String]) {
    let _ = s.set_read_timeout(Some(Duration::from_secs(15)));
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let hdr_end = loop {
        if let Some(p) = find_bytes(&buf, b"\r\n\r\n") {
            break p;
        }
        if buf.len() > MAX_HEADERS {
            return respond(&mut s, 431, &[], "");
        }
        match s.read(&mut tmp) {
            Ok(0) | Err(_) => return,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
        }
    };
    let head = String::from_utf8_lossy(&buf[..hdr_end]).to_string();
    let mut lines = head.split("\r\n");
    let mut req = lines.next().unwrap_or("").split_whitespace();
    let (method, path) = (req.next().unwrap_or(""), req.next().unwrap_or(""));
    let headers: Vec<(String, String)> = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_string()))
        .collect();
    let hdr = |name: &str| headers.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str());

    // Browsers send Origin; only explicitly allowed origins may talk to us (DNS-rebinding guard).
    if let Some(o) = hdr("origin") {
        if !origins.iter().any(|a| a == o) {
            return respond(&mut s, 403, &[], r#"{"error":"origin not allowed"}"#);
        }
    }
    let presented = hdr("authorization").and_then(|v| v.strip_prefix("Bearer ")).unwrap_or("");
    if !ct_eq(presented.as_bytes(), token.as_bytes()) {
        return respond(&mut s, 401, &[("WWW-Authenticate", "Bearer")], r#"{"error":"unauthorized"}"#);
    }
    if method != "POST" {
        return respond(&mut s, 405, &[("Allow", "POST")], "");
    }
    if path != "/mcp" {
        return respond(&mut s, 404, &[], "");
    }
    if hdr("transfer-encoding").is_some() {
        return respond(&mut s, 411, &[], "");
    }
    let len: usize = match hdr("content-length").and_then(|v| v.parse().ok()) {
        Some(l) => l,
        None => return respond(&mut s, 411, &[], ""),
    };
    if len > MAX_BODY {
        return respond(&mut s, 413, &[], "");
    }
    let mut body = buf[hdr_end + 4..].to_vec();
    while body.len() < len {
        match s.read(&mut tmp) {
            Ok(0) | Err(_) => return respond(&mut s, 400, &[], ""),
            Ok(n) => body.extend_from_slice(&tmp[..n]),
        }
    }
    body.truncate(len);
    match serde_json::from_slice::<Value>(&body) {
        Ok(msg) => match handle_msg(cfg, &msg) {
            Some(r) => respond(&mut s, 200, &[], &r.to_string()),
            None => respond(&mut s, 202, &[], ""),
        },
        Err(e) => {
            eprintln!("dot-llm: parse error: {e}");
            respond(&mut s, 400, &[], r#"{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"Parse error"}}"#)
        }
    }
}

// ───────────────────────────── JSON-RPC / MCP ─────────────────────────────

fn handle_msg(cfg: &Cfg, msg: &Value) -> Option<Value> {
    let method = msg.get("method").and_then(Value::as_str)?;
    let id = msg.get("id").cloned()?; // no id => notification, no reply
    let params = msg.get("params").cloned().unwrap_or(Value::Null);
    let res: Result<Value, (i64, String)> = match method {
        "initialize" => {
            let want = params.get("protocolVersion").and_then(Value::as_str).unwrap_or("");
            let ver = SUPPORTED_PROTOCOLS.iter().find(|v| **v == want).unwrap_or(&SUPPORTED_PROTOCOLS[0]);
            Ok(json!({
                "protocolVersion": ver,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "dot-llm", "version": "1.0.0"}
            }))
        }
        "ping" => Ok(json!({})),
        "tools/list" => Ok(json!({"tools": tool_defs()})),
        "tools/call" => {
            let name = params.get("name").and_then(Value::as_str).unwrap_or("");
            let args = params.get("arguments").cloned().unwrap_or_else(|| json!({}));
            let (text, is_err) = match call_tool(cfg, name, &args) {
                Ok(t) => (t, false),
                Err(e) => (e, true),
            };
            Ok(json!({"content":[{"type":"text","text":text}],"isError":is_err}))
        }
        _ => Err((-32601, format!("Method not found: {method}"))),
    };
    Some(match res {
        Ok(r) => json!({"jsonrpc":"2.0","id":id,"result":r}),
        Err((code, message)) => json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}}),
    })
}

fn tool(name: &str, desc: &str, props: Value, required: &[&str]) -> Value {
    let mut p: Map<String, Value> = props.as_object().cloned().unwrap_or_default();
    p.insert("project_path".into(), json!({"type":"string","description":"Project root (optional)"}));
    json!({"name":name,"description":desc,"inputSchema":{"type":"object","properties":p,"required":required}})
}

fn tool_defs() -> Vec<Value> {
    let tier = json!({"type":"string","enum":["low","mid","high"]});
    let ids = json!({"type":"array","items":{"type":"string"}});
    vec![
        tool("llm_context",
            "Read .llm rules/map/state. Call first. Each section has a [v:tag]; pass tags in 'since' to skip unchanged ones.",
            json!({"sections":{"type":"array","items":{"type":"string","enum":["rules","map","state"]}},
                   "since":{"type":"array","items":{"type":"string"}}}), &[]),
        tool("llm_map_dir",
            "Directory listing, one line per dir (format=tree for box drawing). Skips .git node_modules vendor dist build target .next .cache __pycache__ var .llm.",
            json!({"path":{"type":"string"},"depth":{"type":"integer","default":2},
                   "format":{"type":"string","enum":["lines","tree"]}}), &[]),
        tool("llm_find",
            "Search code (ripgrep, smart case): file:line:text, max 5 hits per file. Use before llm_read_file to find line numbers.",
            json!({"pattern":{"type":"string"},"path":{"type":"string"},"literal":{"type":"boolean"},
                   "max":{"type":"integer","default":40}}), &["pattern"]),
        tool("llm_diff",
            "Compact git diff: changed hunks only (@@ new-line), plus untracked files. Use to verify edits instead of re-reading files.",
            json!({"path":{"type":"string"},"staged":{"type":"boolean"}}), &[]),
        tool("llm_read_file",
            "Read 1-based line slice of a file (default cap 50 lines).",
            json!({"path":{"type":"string"},"start_line":{"type":"integer","default":1},"end_line":{"type":"integer"}}),
            &["path"]),
        tool("llm_update_state",
            "Overwrite .llm/state.md with compressed handoff summary.",
            json!({"content":{"type":"string"}}), &["content"]),
        tool("llm_queue_next",
            "Next READY task: unchecked, [dep:] done, best [pri:] first (1=highest); tier filter optional; also lists [par:] ready tasks.",
            json!({"tier":tier}), &[]),
        tool("llm_queue_add",
            "Append task to .llm/queue.md: id, tier, pri 1-3 (1=highest), depends_on, parallel_with (id lists).",
            json!({"task":{"type":"string"},"tier":tier,"priority":{"type":"integer","minimum":1,"maximum":3},
                   "depends_on":ids,"parallel_with":ids}), &["task"]),
        tool("llm_queue_done",
            "Mark 1-based line of .llm/queue.md done ('- [x]').",
            json!({"line_number":{"type":"integer"}}), &["line_number"]),
        tool("llm_feature_log",
            "Log finished feature: entry in .llm/feature.md + docs/<slug>.md.",
            json!({"name":{"type":"string"},
                   "source":{"type":"string","description":"Jira key / prompt+tool+date / Teams chat+quote"},
                   "what":{"type":"string"},"files":{"type":"string"},"checked":{"type":"string"},"open":{"type":"string"},
                   "details":{"type":"string","description":"Full write-up for docs/<slug>.md"}}), &["name"]),
        tool("llm_todo",
            "Local pending work: ready queue tasks, git state, TODO/FIXME (max 20). Follow workflow 'todo' for Jira+Teams.",
            json!({}), &[]),
        tool("llm_workflow",
            "List workflows in .llm/workflows/, or return one by name.",
            json!({"name":{"type":"string"}}), &[]),
    ]
}

fn call_tool(cfg: &Cfg, name: &str, args: &Value) -> Result<String, String> {
    const KNOWN: [&str; 12] = [
        "llm_context", "llm_map_dir", "llm_find", "llm_diff", "llm_read_file", "llm_update_state",
        "llm_queue_next", "llm_queue_add", "llm_queue_done", "llm_feature_log", "llm_todo", "llm_workflow",
    ];
    if !KNOWN.contains(&name) {
        return Err(format!("unknown tool: {name}"));
    }
    let root = resolve_root(cfg, args)?;
    match name {
        "llm_context" => t_context(&root, args),
        "llm_map_dir" => t_map_dir(&root, args),
        "llm_find" => t_find(&root, args),
        "llm_diff" => t_diff(&root, args),
        "llm_read_file" => t_read_file(&root, args),
        "llm_update_state" => t_update_state(&root, args),
        "llm_queue_next" => t_queue_next(&root, args),
        "llm_queue_add" => t_queue_add(&root, args),
        "llm_queue_done" => t_queue_done(&root, args),
        "llm_feature_log" => t_feature_log(&root, args),
        "llm_todo" => t_todo(&root),
        _ => t_workflow(&root, args),
    }
}

// ───────────────────────────── helpers ─────────────────────────────

fn arg_str<'a>(args: &'a Value, k: &str) -> Option<&'a str> {
    args.get(k).and_then(Value::as_str)
}

fn arg_u64(args: &Value, k: &str) -> Option<u64> {
    args.get(k).and_then(Value::as_u64)
}

fn arg_list(args: &Value, k: &str) -> Vec<String> {
    args.get(k)
        .and_then(Value::as_array)
        .map(|a| a.iter().filter_map(|v| v.as_str().map(|s| s.trim().to_string())).filter(|s| !s.is_empty()).collect())
        .unwrap_or_default()
}

fn resolve_root(cfg: &Cfg, args: &Value) -> Result<PathBuf, String> {
    let given = arg_str(args, "project_path").filter(|s| !s.is_empty());
    if cfg.remote && given.is_none() {
        return Err("project_path is required on a remote server".into());
    }
    let raw = match given {
        Some(p) => PathBuf::from(p),
        None => env::current_dir().map_err(|e| format!("invalid project root: {e}"))?,
    };
    let root = raw.canonicalize().map_err(|_| format!("invalid project root {}", raw.display()))?;
    if !root.is_dir() {
        return Err(format!("project root is not a directory: {}", root.display()));
    }
    if !cfg.roots.is_empty() && !cfg.roots.iter().any(|r| root.starts_with(r)) {
        let allowed: Vec<String> = cfg.roots.iter().map(|r| r.display().to_string()).collect();
        return Err(format!("project root not allowed: {} (allowed: {})", root.display(), allowed.join(", ")));
    }
    scaffold(&root);
    Ok(root)
}

/// Create `.llm/` with the default templates when the folder looks like a project.
fn scaffold(root: &Path) {
    if root.join(".llm").is_dir() {
        return;
    }
    let home = env::var_os("HOME").or_else(|| env::var_os("USERPROFILE")).and_then(|h| PathBuf::from(h).canonicalize().ok());
    let is_home = home.as_deref() == Some(root);
    let any = env::var_os("DOT_LLM_SCAFFOLD_ANY").is_some();
    if is_home || (!any && !MARKERS.iter().any(|m| root.join(m).exists())) {
        eprintln!("dot-llm: no project markers in {}, scaffold skipped", root.display());
        return;
    }
    let files: [(&str, &str); 8] = [
        ("rules.md", T_RULES), ("map.md", T_MAP), ("state.md", T_STATE), ("queue.md", T_QUEUE),
        ("feature.md", T_FEATURE), ("workflows/bugfix.md", T_WF_BUGFIX),
        ("workflows/feature.md", T_WF_FEATURE), ("workflows/todo.md", T_WF_TODO),
    ];
    for (name, body) in files {
        let p = root.join(".llm").join(name);
        if let Some(parent) = p.parent() {
            let _ = fs::create_dir_all(parent);
        }
        let _ = fs::write(p, body);
    }
    eprintln!("dot-llm: created .llm/ in {}", root.display());
}

/// Resolve `rel` inside `root`; refuses absolute paths, `..` and symlink escapes.
fn safe_join(root: &Path, rel: &str) -> Result<PathBuf, String> {
    let p = Path::new(rel);
    if p.is_absolute() || p.components().any(|c| matches!(c, Component::ParentDir | Component::Prefix(_))) {
        return Err(format!("path escapes project root: {rel}"));
    }
    let full = root.join(p);
    match full.canonicalize() {
        Ok(c) if c.starts_with(root) => Ok(c),
        Ok(_) => Err(format!("path escapes project root: {rel}")),
        Err(_) => Ok(full),
    }
}

fn run(prog: &str, args: &[&str], cwd: &Path) -> Result<(i32, String, String), String> {
    let o = Command::new(prog).args(args).current_dir(cwd).output().map_err(|e| format!("cannot run {prog}: {e}"))?;
    Ok((
        o.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&o.stdout).into_owned(),
        String::from_utf8_lossy(&o.stderr).into_owned(),
    ))
}

fn cap_lines(mut lines: Vec<String>, max: usize) -> String {
    if lines.len() > max {
        let extra = lines.len() - max;
        lines.truncate(max);
        lines.push(format!("...[truncated {extra} lines]"));
    }
    lines.join("\n")
}

fn clip(s: &str, n: usize) -> String {
    if s.chars().count() <= n { s.to_string() } else { format!("{}…", s.chars().take(n).collect::<String>()) }
}

fn fnv_tag(s: &str) -> String {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in s.bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    format!("{:08x}", h & 0xffff_ffff)
}

fn today() -> String {
    let secs = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0) as i64;
    let z = secs / 86_400 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}-{m:02}-{d:02}")
}

// ───────────────────────────── tools: context & files ─────────────────────────────

fn t_context(root: &Path, args: &Value) -> Result<String, String> {
    let llm = root.join(".llm");
    if !llm.is_dir() {
        return Ok("[missing] .llm/ folder not found in project".into());
    }
    let mut sections = arg_list(args, "sections");
    if sections.is_empty() {
        sections = vec!["rules".into(), "map".into(), "state".into()];
    }
    for s in &sections {
        if !["rules", "map", "state"].contains(&s.as_str()) {
            return Err(format!("unknown section '{s}' (rules|map|state)"));
        }
    }
    // accept both "abcd1234" and "[v:abcd1234]"
    let since: HashSet<String> = arg_list(args, "since")
        .into_iter()
        .map(|t| t.trim_start_matches("[v:").trim_end_matches(']').to_string())
        .collect();
    let mut out = Vec::new();
    for s in sections {
        let file = llm.join(format!("{s}.md"));
        match fs::read_to_string(&file) {
            Err(_) => out.push(format!("[missing] .llm/{s}.md")),
            Ok(body) => {
                let tag = fnv_tag(&body);
                if since.contains(&tag) {
                    out.push(format!("=== .llm/{s}.md [v:{tag}] unchanged ==="));
                } else {
                    out.push(format!("=== .llm/{s}.md [v:{tag}] ===\n{}", body.trim_end()));
                }
            }
        }
    }
    Ok(out.join("\n"))
}

fn list_dir(dir: &Path) -> Vec<(String, bool)> {
    let mut v: Vec<(String, bool)> = fs::read_dir(dir)
        .map(|rd| {
            rd.flatten()
                .filter_map(|e| {
                    let name = e.file_name().to_string_lossy().into_owned();
                    let is_dir = e.file_type().map(|t| t.is_dir()).unwrap_or(false);
                    if is_dir && SKIP_DIRS.contains(&name.as_str()) { None } else { Some((name, is_dir)) }
                })
                .collect()
        })
        .unwrap_or_default();
    v.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    v
}

fn map_lines(dir: &Path, rel: &str, depth: usize, max: usize, out: &mut Vec<String>) {
    let entries = list_dir(dir);
    let names: Vec<String> = entries.iter().map(|(n, d)| if *d { format!("{n}/") } else { n.clone() }).collect();
    out.push(format!("{}: {}", if rel.is_empty() { "." } else { rel }, names.join(" ")));
    if depth < max {
        for (n, is_dir) in entries.iter().filter(|e| e.1) {
            let _ = is_dir;
            let child = if rel.is_empty() { n.clone() } else { format!("{rel}/{n}") };
            map_lines(&dir.join(n), &child, depth + 1, max, out);
        }
    }
}

fn map_tree(dir: &Path, prefix: &str, depth: usize, max: usize, out: &mut Vec<String>) {
    let entries = list_dir(dir);
    let n = entries.len();
    for (i, (name, is_dir)) in entries.into_iter().enumerate() {
        let last = i + 1 == n;
        out.push(format!("{prefix}{}{name}{}", if last { "└── " } else { "├── " }, if is_dir { "/" } else { "" }));
        if is_dir && depth < max {
            let next = format!("{prefix}{}", if last { "    " } else { "│   " });
            map_tree(&dir.join(&name), &next, depth + 1, max, out);
        }
    }
}

fn t_map_dir(root: &Path, args: &Value) -> Result<String, String> {
    let rel = arg_str(args, "path").unwrap_or(".");
    let dir = safe_join(root, rel)?;
    if !dir.is_dir() {
        return Err(format!("not a directory: {rel}"));
    }
    let depth = arg_u64(args, "depth").unwrap_or(2).min(8) as usize;
    if list_dir(&dir).is_empty() {
        return Ok("[empty]".into());
    }
    let mut out = Vec::new();
    if arg_str(args, "format") == Some("tree") {
        map_tree(&dir, "", 1, depth, &mut out);
    } else {
        let r = if rel == "." { "" } else { rel.trim_end_matches('/') };
        map_lines(&dir, r, 1, depth, &mut out);
    }
    Ok(cap_lines(out, 200))
}

fn t_find(root: &Path, args: &Value) -> Result<String, String> {
    let pattern = arg_str(args, "pattern").filter(|p| !p.is_empty()).ok_or("missing 'pattern'")?;
    let rel = arg_str(args, "path").unwrap_or(".");
    safe_join(root, rel)?;
    let max = arg_u64(args, "max").unwrap_or(40).max(1) as usize;
    let mut a = vec!["-n", "--no-heading", "--color=never", "-S", "-m5"];
    if args.get("literal").and_then(Value::as_bool).unwrap_or(false) {
        a.push("-F");
    }
    a.extend(["-g", "!.llm", "-e", pattern, "--", rel]);
    let (code, out, err) = run("rg", &a, root).map_err(|e| format!("{e} (is ripgrep installed?)"))?;
    if code == 1 || (code == 0 && out.trim().is_empty()) {
        return Ok(format!("[none] no match for '{pattern}'"));
    }
    if code != 0 {
        return Err(format!("rg failed: {}", err.trim()));
    }
    let lines: Vec<&str> = out.lines().collect();
    let mut res: Vec<String> = lines.iter().take(max).map(|l| clip(l.strip_prefix("./").unwrap_or(l), 200)).collect();
    if lines.len() > max {
        res.push(format!("... {} more (narrow path or pattern)", lines.len() - max));
    }
    Ok(res.join("\n"))
}

fn t_read_file(root: &Path, args: &Value) -> Result<String, String> {
    let rel = arg_str(args, "path").ok_or("missing 'path'")?;
    let file = safe_join(root, rel)?;
    let bytes = fs::read(&file).map_err(|e| format!("cannot read '{rel}': {e}"))?;
    let text = String::from_utf8_lossy(&bytes);
    let all: Vec<&str> = text.lines().collect();
    let total = all.len();
    let start = arg_u64(args, "start_line").unwrap_or(1).max(1) as usize;
    let explicit_end = arg_u64(args, "end_line").map(|e| e as usize);
    let end = explicit_end.unwrap_or(start + DEFAULT_READ_CAP - 1).max(start).min(total);
    if total == 0 || start > total {
        return Ok(format!("[empty] file has {total} lines; requested start {start}"));
    }
    let mut out: Vec<String> = (start..=end).map(|n| format!("{n}: {}", all[n - 1])).collect();
    if end < total && explicit_end.is_none() {
        out.push(format!("... {} more lines, total {total}", total - end));
    }
    Ok(out.join("\n"))
}

fn t_update_state(root: &Path, args: &Value) -> Result<String, String> {
    let content = arg_str(args, "content").ok_or("missing 'content'")?;
    let dir = root.join(".llm");
    fs::create_dir_all(&dir).map_err(|e| format!("cannot access '.llm': {e}"))?;
    let mut body = content.trim_end().to_string();
    body.push('\n');
    fs::write(dir.join("state.md"), &body).map_err(|e| format!("cannot write state.md: {e}"))?;
    Ok(format!("state.md updated ({} bytes)", body.len()))
}

// ───────────────────────────── tools: git ─────────────────────────────

fn t_diff(root: &Path, args: &Value) -> Result<String, String> {
    let staged = args.get("staged").and_then(Value::as_bool).unwrap_or(false);
    let path = match arg_str(args, "path") {
        Some(p) => {
            if Path::new(p).is_absolute() || p.split(['/', '\\']).any(|c| c == "..") {
                return Err(format!("path must be relative inside the project: {p}"));
            }
            p.to_string()
        }
        None => ".".to_string(),
    };
    let mut a = vec!["diff", "--no-color", "--no-ext-diff", "-U2"];
    if staged {
        a.push("--cached");
    }
    a.extend(["--", path.as_str(), ":(exclude).llm"]);
    let (code, out, _) = run("git", &a, root)?;
    if code != 0 {
        return Err("not a git repo or git diff failed".into());
    }
    let mut lines: Vec<String> = Vec::new();
    let mut in_hunk = false;
    for l in out.lines() {
        if let Some(r) = l.strip_prefix("diff --git ") {
            in_hunk = false;
            lines.push(format!("# {}", r.rsplit(" b/").next().unwrap_or(r)));
        } else if !in_hunk && l.starts_with("@@") {
            in_hunk = true;
            // "@@ -a,b +c,d @@ ctx" -> "@@ c ctx"
            let new = l.split_whitespace().find(|w| w.starts_with('+')).unwrap_or("+?");
            let new = new.trim_start_matches('+').split(',').next().unwrap_or("?");
            let ctx = l.splitn(3, "@@").nth(2).unwrap_or("").trim();
            lines.push(if ctx.is_empty() { format!("@@ {new}") } else { format!("@@ {new} {ctx}") });
        } else if in_hunk && l.starts_with("@@") {
            let new = l.split_whitespace().find(|w| w.starts_with('+')).unwrap_or("+?");
            lines.push(format!("@@ {}", new.trim_start_matches('+').split(',').next().unwrap_or("?")));
        } else if in_hunk {
            lines.push(l.to_string());
        } else if l.starts_with("new file mode") {
            lines.push("(new file)".into());
        } else if l.starts_with("deleted file mode") {
            lines.push("(deleted)".into());
        }
    }
    let extra = lines.len().saturating_sub(300);
    lines.truncate(300);
    if extra > 0 {
        lines.push(format!("[... {extra} more lines; pass path to narrow]"));
    }
    let text = lines.join("\n");
    let mut parts = Vec::new();
    if !text.is_empty() {
        parts.push(text);
    }
    if !staged {
        let (c, u, _) = run("git", &["ls-files", "--others", "--exclude-standard", "--directory", "--no-empty-directory"], root)?;
        if c == 0 {
            let files: Vec<&str> = u.lines().filter(|f| !f.starts_with(".llm/")).collect();
            if !files.is_empty() {
                let shown: Vec<&str> = files.iter().take(20).copied().collect();
                let more = if files.len() > 20 { format!(" (+{} more)", files.len() - 20) } else { String::new() };
                parts.push(format!("untracked: {}{more}", shown.join(", ")));
            }
        }
    }
    Ok(if parts.is_empty() { "[clean] no changes".into() } else { parts.join("\n") })
}

fn t_todo(root: &Path) -> Result<String, String> {
    let mut out = vec!["=== Queue (ready tasks) ===".to_string()];
    match fs::read_to_string(root.join(".llm/queue.md")) {
        Err(_) => out.push("[missing] .llm/queue.md".into()),
        Ok(q) => {
            let tasks = parse_queue(&q);
            let (mut ready, _) = split_ready(&tasks, None);
            ready.sort_by_key(|t| (t.pri, t.line));
            if ready.is_empty() {
                out.push("[empty] no ready tasks".into());
            }
            for t in ready.iter().take(10) {
                out.push(format!("{}: {}", t.line, t.raw.trim()));
            }
        }
    }
    out.push("=== Git ===".into());
    match run("git", &["status", "--short", "--branch"], root) {
        Ok((0, s, _)) => {
            out.push(cap_lines(s.lines().map(String::from).collect(), 30));
            if let Ok((0, refs, _)) = run(
                "git",
                &["for-each-ref", "--format=%(refname:short) ahead/behind upstream: %(upstream:track)", "refs/heads"],
                root,
            ) {
                let bad: Vec<&str> = refs.lines().filter(|l| !l.trim_end().ends_with(':')).collect();
                if !bad.is_empty() {
                    out.push("branches out of sync:".into());
                    out.extend(bad.iter().map(|l| format!("  {l}")));
                }
            }
        }
        _ => out.push("not a git repo".into()),
    }
    out.push("=== TODO/FIXME (max 20) ===".into());
    let a = ["grep", "-nIE", "(TODO|FIXME|XXX)[:( ]", "--", ".", ":!.llm", ":!docs", ":!*.lock"];
    match run("git", &a, root) {
        Ok((0, s, _)) if !s.trim().is_empty() => {
            out.extend(s.lines().take(20).map(|l| clip(l, 160)));
        }
        _ => out.push("[none]".into()),
    }
    Ok(out.join("\n"))
}

// ───────────────────────────── tools: queue ─────────────────────────────

struct Task {
    line: usize,
    done: bool,
    id: String,
    tier: String,
    pri: u8,
    dep: Vec<String>,
    par: Vec<String>,
    text: String,
    raw: String,
}

fn parse_task(line: usize, raw: &str) -> Option<Task> {
    let t = raw.trim_start();
    let (done, rest) = if let Some(r) = t.strip_prefix("- [ ] ") {
        (false, r)
    } else if let Some(r) = t.strip_prefix("- [x] ") {
        (true, r)
    } else {
        return None;
    };
    let mut task = Task { line, done, id: String::new(), tier: String::new(), pri: 2, dep: vec![], par: vec![], text: String::new(), raw: raw.to_string() };
    let split = |v: &str| v.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect::<Vec<_>>();
    let mut words = Vec::new();
    let mut tags = true;
    for w in rest.split_whitespace() {
        if tags && w.starts_with('[') && w.ends_with(']') && w.len() > 2 {
            let inner = &w[1..w.len() - 1];
            if let Some(v) = inner.strip_prefix("id:") { task.id = v.to_string(); continue; }
            if let Some(v) = inner.strip_prefix("tier:") { task.tier = v.to_string(); continue; }
            if let Some(v) = inner.strip_prefix("pri:") { task.pri = v.parse().unwrap_or(2); continue; }
            if let Some(v) = inner.strip_prefix("dep:") { task.dep = split(v); continue; }
            if let Some(v) = inner.strip_prefix("par:") { task.par = split(v); continue; }
        }
        tags = false;
        words.push(w);
    }
    task.text = words.join(" ");
    Some(task)
}

fn parse_queue(src: &str) -> Vec<Task> {
    src.lines().enumerate().filter_map(|(i, l)| parse_task(i + 1, l)).collect()
}

/// Split unchecked tasks (optionally filtered by tier) into ready and blocked-with-missing-deps.
fn split_ready<'a>(tasks: &'a [Task], tier: Option<&str>) -> (Vec<&'a Task>, Vec<(&'a Task, Vec<String>)>) {
    let done: HashSet<&str> = tasks.iter().filter(|t| t.done && !t.id.is_empty()).map(|t| t.id.as_str()).collect();
    let (mut ready, mut blocked) = (vec![], vec![]);
    for t in tasks.iter().filter(|t| !t.done && tier.map_or(true, |x| t.tier == x)) {
        let missing: Vec<String> = t.dep.iter().filter(|d| !done.contains(d.as_str())).cloned().collect();
        if missing.is_empty() { ready.push(t) } else { blocked.push((t, missing)) }
    }
    (ready, blocked)
}

fn t_queue_next(root: &Path, args: &Value) -> Result<String, String> {
    let src = fs::read_to_string(root.join(".llm/queue.md")).map_err(|_| "[missing] .llm/queue.md".to_string())?;
    let tier = arg_str(args, "tier");
    if let Some(t) = tier {
        if !["low", "mid", "high"].contains(&t) {
            return Err(format!("unknown tier '{t}' (low|mid|high)"));
        }
    }
    let tasks = parse_queue(&src);
    let (mut ready, blocked) = split_ready(&tasks, tier);
    if ready.is_empty() {
        if blocked.is_empty() {
            return Ok("[empty] no matching unchecked tasks".into());
        }
        let mut out = vec!["[blocked] no ready tasks:".to_string()];
        for (t, missing) in blocked {
            out.push(format!("  {}: {} (waiting on {})", t.line, t.text, missing.join(", ")));
        }
        return Ok(out.join("\n"));
    }
    ready.sort_by_key(|t| (t.pri, t.line));
    let best = ready[0];
    let mut out = vec![format!("{}: {}", best.line, best.raw.trim())];
    let friends: Vec<&&Task> = ready[1..]
        .iter()
        .filter(|t| (!t.id.is_empty() && best.par.contains(&t.id)) || (!best.id.is_empty() && t.par.contains(&best.id)))
        .collect();
    if !friends.is_empty() {
        out.push("parallel-safe with (ready now):".into());
        for t in friends {
            out.push(format!("  {}: {}", t.line, t.raw.trim()));
        }
    }
    Ok(out.join("\n"))
}

fn t_queue_add(root: &Path, args: &Value) -> Result<String, String> {
    let task = arg_str(args, "task").ok_or("missing 'task'")?.trim();
    if task.is_empty() || task.contains('\n') || task.contains('\r') {
        return Err("task must be a non-empty single line".into());
    }
    let tier = arg_str(args, "tier").unwrap_or("mid");
    if !["low", "mid", "high"].contains(&tier) {
        return Err(format!("unknown tier '{tier}' (low|mid|high)"));
    }
    let pri = arg_u64(args, "priority").unwrap_or(2).clamp(1, 3);
    let path = root.join(".llm/queue.md");
    let mut src = fs::read_to_string(&path).unwrap_or_else(|_| T_QUEUE.to_string());
    if !src.ends_with('\n') {
        src.push('\n');
    }
    let tasks = parse_queue(&src);
    let next = tasks
        .iter()
        .filter_map(|t| t.id.strip_prefix('T').and_then(|n| n.parse::<u32>().ok()))
        .max()
        .unwrap_or(0)
        + 1;
    let mut line = format!("- [ ] [id:T{next}] [tier:{tier}] [pri:{pri}]");
    let (dep, par) = (arg_list(args, "depends_on"), arg_list(args, "parallel_with"));
    if !dep.is_empty() {
        line.push_str(&format!(" [dep:{}]", dep.join(",")));
    }
    if !par.is_empty() {
        line.push_str(&format!(" [par:{}]", par.join(",")));
    }
    line.push(' ');
    line.push_str(task);
    let n = src.lines().count() + 1;
    src.push_str(&line);
    src.push('\n');
    fs::create_dir_all(root.join(".llm")).map_err(|e| e.to_string())?;
    fs::write(&path, src).map_err(|e| format!("cannot write queue.md: {e}"))?;
    Ok(format!("added line {n}: {line}"))
}

fn t_queue_done(root: &Path, args: &Value) -> Result<String, String> {
    let n = arg_u64(args, "line_number").ok_or("missing 'line_number'")? as usize;
    let path = root.join(".llm/queue.md");
    let src = fs::read_to_string(&path).map_err(|_| "[missing] .llm/queue.md".to_string())?;
    let mut lines: Vec<String> = src.lines().map(String::from).collect();
    if n < 1 || n > lines.len() {
        return Err(format!("line_number {n} out of range (1..={})", lines.len()));
    }
    if !lines[n - 1].contains("- [ ]") {
        return Err(format!("line {n} has no unchecked '- [ ]': {}", lines[n - 1].trim()));
    }
    lines[n - 1] = lines[n - 1].replacen("- [ ]", "- [x]", 1);
    let mut out = lines.join("\n");
    out.push('\n');
    fs::write(&path, out).map_err(|e| format!("cannot write queue.md: {e}"))?;
    Ok(format!("done: {n}: {}", lines[n - 1].trim()))
}

// ───────────────────────────── tools: workflows & feature log ─────────────────────────────

fn t_workflow(root: &Path, args: &Value) -> Result<String, String> {
    let dir = root.join(".llm/workflows");
    match arg_str(args, "name").filter(|n| !n.is_empty()) {
        None => {
            if !dir.is_dir() {
                return Ok("[missing] .llm/workflows/".into());
            }
            let mut names: Vec<String> = fs::read_dir(&dir)
                .map_err(|e| e.to_string())?
                .flatten()
                .filter_map(|e| e.file_name().to_string_lossy().strip_suffix(".md").map(String::from))
                .collect();
            names.sort();
            Ok(if names.is_empty() { "[empty]".into() } else { names.join("\n") })
        }
        Some(name) => {
            if !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_') {
                return Err("invalid workflow name".into());
            }
            fs::read_to_string(dir.join(format!("{name}.md"))).map_err(|_| format!("[missing] workflow '{name}'"))
        }
    }
}

fn slugify(s: &str) -> String {
    let mut out = String::new();
    for c in s.chars() {
        if c.is_ascii_alphanumeric() {
            out.push(c.to_ascii_lowercase());
        } else if !out.is_empty() && !out.ends_with('-') {
            out.push('-');
        }
    }
    out.trim_end_matches('-').to_string()
}

fn t_feature_log(root: &Path, args: &Value) -> Result<String, String> {
    let name = arg_str(args, "name").filter(|n| !n.trim().is_empty()).ok_or("missing 'name'")?.trim();
    let slug = slugify(name);
    if slug.is_empty() {
        return Err("feature name has no usable characters.".into());
    }
    let date = today();
    let field = |k: &str, d: &str| arg_str(args, k).filter(|s| !s.trim().is_empty()).unwrap_or(d).trim().to_string();
    let details = arg_str(args, "details").map(str::trim).filter(|s| !s.is_empty());

    let doc_msg = match details {
        None => "no details given, no doc written".to_string(),
        Some(d) => {
            let rel = format!("docs/{slug}.md");
            let p = root.join(&rel);
            fs::create_dir_all(root.join("docs")).map_err(|e| e.to_string())?;
            if p.exists() {
                let mut f = fs::OpenOptions::new().append(true).open(&p).map_err(|e| e.to_string())?;
                write!(f, "\n## Update {date}\n{d}\n").map_err(|e| e.to_string())?;
                format!("appended to {rel}")
            } else {
                fs::write(&p, format!("# {name}\n\n_Added {date}_\n\n{d}\n")).map_err(|e| e.to_string())?;
                format!("created {rel}")
            }
        }
    };

    let mut entry = format!("\n## {name}\n_Added {date}_\n");
    entry.push_str(&format!("- **Source:** {}\n", field("source", "unspecified")));
    entry.push_str(&format!("- **What:** {}\n", field("what", "unspecified")));
    entry.push_str(&format!("- **Files:** {}\n", field("files", "unspecified")));
    entry.push_str(&format!("- **Checked:** {}\n", field("checked", "unspecified")));
    entry.push_str(&format!("- **Open:** {}\n", field("open", "nothing")));
    if details.is_some() {
        entry.push_str(&format!("- **Docs:** docs/{slug}.md\n"));
    }
    let path = root.join(".llm/feature.md");
    fs::create_dir_all(root.join(".llm")).map_err(|e| e.to_string())?;
    let mut src = fs::read_to_string(&path).unwrap_or_else(|_| T_FEATURE.to_string());
    if !src.ends_with('\n') {
        src.push('\n');
    }
    src.push_str(&entry);
    fs::write(&path, src).map_err(|e| format!("cannot write feature.md: {e}"))?;
    Ok(format!("logged '{name}' in .llm/feature.md; {doc_msg}"))
}
