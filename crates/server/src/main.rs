use std::io::{Read, Write};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;
use zlyva_server::{Options, Server};

const HELP: &str = "\
zlyva — torrent streaming server (TorrServer-compatible API)

Options (those with a value also as an environment variable, ZLYVA_<NAME>):
  --listen ADDR           HTTP address                [0.0.0.0:8090]
  --data DIR              state and disk cache        [./zlyva-data]
  --cache SIZE            memory cache until changed in settings, e.g. 512M  [256M]
  --memory-limit SIZE     upper bound for the memory cache
  --peer-port PORT        incoming peer port          [any]
  --auth USER:PASSWORD    require a password (repeat for more users)
  --allow-host NAME       serve requests addressed to this public name
  --allow-origin URL      let this web page call the server
  --ffmpeg PATH           ffmpeg for browser audio conversion [from PATH]; 'off' disables
  --no-dht                do not use the DHT
  --no-default-trackers   do not add open trackers to public torrents
  --log LEVEL             error, warn, info, debug    [info]
  --check                 ask the server at --listen whether it answers, then exit
  --version, --help
";

fn size(text: &str) -> Option<u64> {
    let text = text.trim();
    let (number, unit) = text.split_at(text.find(|c: char| !c.is_ascii_digit()).unwrap_or(text.len()));
    let factor = match unit.to_ascii_uppercase().as_str() {
        "" => 1,
        "K" | "KB" => 1 << 10,
        "M" | "MB" => 1 << 20,
        "G" | "GB" => 1 << 30,
        _ => return None,
    };
    number.parse::<u64>().ok()?.checked_mul(factor)
}

fn find_ffmpeg() -> Option<PathBuf> {
    std::env::var_os("PATH").and_then(|paths| {
        std::env::split_paths(&paths)
            .map(|p| p.join("ffmpeg"))
            .find(|p| p.is_file())
    })
}

struct Parsed {
    options: Options,
    log: String,
}

fn parse(arguments: Vec<String>, env: impl Fn(&str) -> Option<String>) -> Result<Option<Parsed>, String> {
    let mut options = Options::default();
    let mut log = "info".to_string();
    let mut ffmpeg: Option<String> = None;
    let mut check = false;
    let mut all = Vec::new();
    // Environment first, so the command line wins.
    for name in ["listen", "data", "cache", "memory-limit", "peer-port", "auth", "allow-host", "allow-origin", "ffmpeg", "log"] {
        let variable = format!("ZLYVA_{}", name.to_ascii_uppercase().replace('-', "_"));
        if let Some(value) = env(&variable).filter(|v| !v.is_empty()) {
            all.push(format!("--{name}={value}"));
        }
    }
    all.extend(arguments);

    let mut rest = all.into_iter();
    while let Some(argument) = rest.next() {
        let (name, inline) = match argument.split_once('=') {
            Some((n, v)) => (n.to_string(), Some(v.to_string())),
            None => (argument.clone(), None),
        };
        let mut value = || {
            inline
                .clone()
                .or_else(|| rest.next())
                .ok_or_else(|| format!("{name} needs a value"))
        };
        match name.as_str() {
            "--listen" => options.listen = value()?.parse().map_err(|_| "bad --listen address".to_string())?,
            "--data" => options.data_dir = value()?.into(),
            "--cache" => options.cache_size = Some(size(&value()?).ok_or("bad --cache size")?),
            "--memory-limit" => options.memory_limit = Some(size(&value()?).ok_or("bad --memory-limit size")?),
            "--peer-port" => options.peer_port = Some(value()?.parse().map_err(|_| "bad --peer-port")?),
            "--auth" => {
                let v = value()?;
                let (user, password) = v.split_once(':').ok_or("--auth wants user:password")?;
                options.rules.accounts.push((user.to_string(), password.to_string()));
            }
            "--allow-host" => options.rules.allow_hosts.extend(value()?.split(',').map(str::to_string)),
            "--allow-origin" => options.rules.allow_origins.extend(value()?.split(',').map(str::to_string)),
            "--ffmpeg" => ffmpeg = Some(value()?),
            "--no-dht" => options.dht = false,
            "--no-default-trackers" => options.default_trackers = false,
            "--log" => log = value()?,
            "--check" => check = true,
            "--version" => {
                println!("zlyva {}", env!("CARGO_PKG_VERSION"));
                return Ok(None);
            }
            "--help" | "-h" => {
                print!("{HELP}");
                return Ok(None);
            }
            _ => return Err(format!("unknown option {name} (see --help)")),
        }
    }
    if check {
        return match answers(options.listen) {
            true => Ok(None),
            false => Err(format!("no answer from the server at {}", options.listen)),
        };
    }
    options.ffmpeg = match ffmpeg.as_deref() {
        Some("off") => None,
        Some(path) => Some(path.into()),
        None => find_ffmpeg(),
    };
    Ok(Some(Parsed { options, log }))
}

/// For health checks: neither the container image nor a fresh Debian has curl.
fn answers(listen: SocketAddr) -> bool {
    let mut address = listen;
    if address.ip().is_unspecified() {
        address.set_ip(match address {
            SocketAddr::V4(_) => Ipv4Addr::LOCALHOST.into(),
            SocketAddr::V6(_) => Ipv6Addr::LOCALHOST.into(),
        });
    }
    let wait = Duration::from_secs(3);
    let ask = || -> std::io::Result<bool> {
        let mut stream = TcpStream::connect_timeout(&address, wait)?;
        stream.set_read_timeout(Some(wait))?;
        write!(stream, "GET /echo HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n")?;
        let mut status = [0; 12];
        stream.read_exact(&mut status)?;
        Ok(&status == b"HTTP/1.1 200")
    };
    ask().unwrap_or(false)
}

fn main() -> ExitCode {
    let parsed = match parse(std::env::args().skip(1).collect(), |k| std::env::var(k).ok()) {
        Ok(Some(p)) => p,
        Ok(None) => return ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("{message}");
            return ExitCode::FAILURE;
        }
    };
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new(format!(
            "warn,zlyva={0},zlyva_server={0},zlyva_engine={0}",
            parsed.log
        )))
        .init();

    // Two workers are plenty for a few streams and keep the footprint small on a TV box.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(8)
        .enable_all()
        .build();
    let runtime = match runtime {
        Ok(r) => r,
        Err(e) => {
            eprintln!("cannot start: {e}");
            return ExitCode::FAILURE;
        }
    };
    runtime.block_on(async {
        let server = match Server::start(parsed.options).await {
            Ok(s) => s,
            Err(e) => {
                eprintln!("cannot start: {e}");
                return ExitCode::FAILURE;
            }
        };
        tracing::info!(address = %server.address(), peer_port = server.peer_port(), "listening");
        wait_for_signal().await;
        tracing::info!("stopping");
        server.shutdown().await;
        ExitCode::SUCCESS
    })
}

async fn wait_for_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        if let Ok(mut terminate) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = terminate.recv() => {}
                _ = tokio::signal::ctrl_c() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn command_line_beats_environment() {
        let env = |k: &str| (k == "ZLYVA_CACHE").then(|| "64M".to_string());
        let parsed = parse(vec!["--cache".into(), "1G".into(), "--auth=a:b:c".into()], env)
            .unwrap()
            .unwrap();
        assert_eq!(parsed.options.cache_size, Some(1 << 30));
        assert_eq!(parsed.options.rules.accounts, [("a".to_string(), "b:c".to_string())]);
        assert_eq!(size("12x"), None);
        assert!(parse(vec!["--nope".into()], |_| None).is_err());
    }
}
