//! tradersdk-history: historical public trades from exchange REST APIs.
//!
//!   tradersdk-history venues
//!   tradersdk-history trades --venue binance_spot --base ETH --from-us F --to-us T [--max-requests N]
//!   tradersdk-history batch --out-dir DIR [--max-requests N] < jobs.ndjson
//!
//! trades prints one trade per line (NDJSON) and a summary on stderr.
//! batch reads jobs, one JSON per line:
//!   {"id":"123","base":"ETH","from_us":F,"to_us":T,"venues":["binance_spot","okx_swap"],
//!    "near_us":[E,X],"near_tol_us":60000000}
//! For each job it writes DIR/<id>.ndjson when a venue has trades near every moment,
//! and prints one result line:
//!   {"id":"123","found":true,"venue":"binance_spot","symbol":"ETHUSDT","count":812,
//!    "truncated":false,"file":"DIR/123.ndjson","final_miss":false,"attempts":[...]}
//! Exit code 2 when a venue bans the client (HTTP 418): the batch stops there.

use std::io::{BufRead, Write};
use std::path::PathBuf;

use serde::Deserialize;
use serde_json::json;
use tradersdk_history::{FindRequest, History, Options, Venue, VERSION};

fn usage() -> ! {
    eprintln!(
        "tradersdk-history {VERSION}\n\
         usage:\n  tradersdk-history venues\n  \
         tradersdk-history trades --venue V --base B --from-us F --to-us T [--max-requests N]\n  \
         tradersdk-history batch --out-dir DIR [--max-requests N] < jobs.ndjson"
    );
    std::process::exit(64)
}

struct Args {
    cmd: String,
    flags: Vec<(String, String)>,
}

impl Args {
    fn parse() -> Args {
        let mut it = std::env::args().skip(1);
        let cmd = it.next().unwrap_or_else(|| usage());
        let mut flags = Vec::new();
        while let Some(k) = it.next() {
            let Some(name) = k.strip_prefix("--") else {
                usage()
            };
            let v = it.next().unwrap_or_else(|| usage());
            flags.push((name.to_string(), v));
        }
        Args { cmd, flags }
    }

    fn get(&self, k: &str) -> Option<&str> {
        self.flags
            .iter()
            .find(|(n, _)| n == k)
            .map(|(_, v)| v.as_str())
    }

    fn need(&self, k: &str) -> &str {
        self.get(k).unwrap_or_else(|| {
            eprintln!("missing --{k}");
            usage()
        })
    }

    fn int(&self, k: &str) -> i64 {
        self.need(k).parse().unwrap_or_else(|_| {
            eprintln!("--{k} is not an integer");
            usage()
        })
    }

    fn options(&self) -> Options {
        let mut o = Options {
            // TRADERSDK_HISTORY_MARKET_LISTS=0 tries every venue without reading its market list.
            market_lists: std::env::var("TRADERSDK_HISTORY_MARKET_LISTS")
                .map_or(true, |v| v != "0"),
            ..Options::default()
        };
        if let Some(n) = self.get("max-requests").and_then(|v| v.parse().ok()) {
            o.max_requests = n;
        }
        o
    }
}

#[derive(Deserialize)]
struct Job {
    id: serde_json::Value,
    #[serde(flatten)]
    req: FindRequest,
}

/// File-safe job id: letters, digits, dash, underscore, dot.
fn safe_id(v: &serde_json::Value) -> Option<String> {
    let s = match v {
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Number(n) => n.to_string(),
        _ => return None,
    };
    let ok = !s.is_empty()
        && s.len() <= 80
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
        && !s.starts_with('.');
    ok.then_some(s)
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args = Args::parse();
    match args.cmd.as_str() {
        "--version" | "version" => println!("tradersdk-history {VERSION}"),
        "venues" => {
            for v in Venue::ALL {
                let reach = v
                    .max_age_days()
                    .map(|d| format!("{d} days"))
                    .unwrap_or_else(|| "full history".into());
                println!(
                    "{}\t{}\t{}",
                    v.id(),
                    if v.is_perp() { "perp" } else { "spot" },
                    reach
                );
            }
        }
        "trades" => trades(&args).await,
        "batch" => batch(&args).await,
        _ => usage(),
    }
}

async fn trades(args: &Args) {
    let venue = Venue::parse(args.need("venue")).unwrap_or_else(|| {
        eprintln!("unknown venue; see: tradersdk-history venues");
        usage()
    });
    let mut h = History::new(args.options()).unwrap_or_else(|e| fail(&e.to_string()));
    match h
        .trades(
            venue,
            args.need("base"),
            args.int("from-us"),
            args.int("to-us"),
        )
        .await
    {
        Ok(tape) => {
            let mut out = std::io::BufWriter::new(std::io::stdout().lock());
            for t in &tape.trades {
                let _ = serde_json::to_writer(&mut out, t);
                let _ = out.write_all(b"\n");
            }
            let _ = out.flush();
            eprintln!(
                "{} {}: {} trades, {} requests{}",
                venue.id(),
                tape.symbol,
                tape.trades.len(),
                tape.requests,
                if tape.truncated {
                    ", truncated by --max-requests"
                } else {
                    ""
                }
            );
        }
        Err(e) => fail(&format!("{}: {e}", venue.id())),
    }
}

async fn batch(args: &Args) {
    let dir = PathBuf::from(args.need("out-dir"));
    std::fs::create_dir_all(&dir).unwrap_or_else(|e| fail(&format!("out-dir: {e}")));
    let mut h = History::new(args.options()).unwrap_or_else(|e| fail(&e.to_string()));
    let stdin = std::io::stdin();
    for line in stdin.lock().lines() {
        let Ok(line) = line else { break };
        if line.trim().is_empty() {
            continue;
        }
        let job: Job = match serde_json::from_str(&line) {
            Ok(j) => j,
            Err(e) => {
                emit(
                    json!({"id": null, "found": false, "final_miss": false, "error": format!("bad job: {e}")}),
                );
                continue;
            }
        };
        let Some(id) = safe_id(&job.id) else {
            emit(json!({"id": job.id, "found": false, "final_miss": false, "error": "bad id"}));
            continue;
        };
        let res = h.find(&job.req).await;
        let mut line = json!({"id": id, "found": false, "final_miss": res.final_miss(), "attempts": res.attempts});
        if let Some(tape) = &res.tape {
            let path = dir.join(format!("{id}.ndjson"));
            let write = (|| -> std::io::Result<()> {
                let mut f = std::io::BufWriter::new(std::fs::File::create(&path)?);
                for t in &tape.trades {
                    serde_json::to_writer(&mut f, t)?;
                    f.write_all(b"\n")?;
                }
                f.flush()
            })();
            match write {
                Ok(()) => {
                    line["found"] = json!(true);
                    line["venue"] = json!(tape.venue.id());
                    line["symbol"] = json!(tape.symbol);
                    line["count"] = json!(tape.trades.len());
                    line["truncated"] = json!(tape.truncated);
                    line["file"] = json!(path.to_string_lossy());
                }
                Err(e) => line["error"] = json!(format!("write: {e}")),
            }
        }
        emit(line);
        if res.banned() {
            eprintln!("banned by a venue; stopping the batch");
            std::process::exit(2);
        }
    }
}

fn emit(v: serde_json::Value) {
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "{v}");
    let _ = out.flush();
}

fn fail(msg: &str) -> ! {
    eprintln!("{msg}");
    std::process::exit(1)
}
