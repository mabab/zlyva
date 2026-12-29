//! The server inside the TV app's own process: `home.kino.torr.Embedded` starts and stops it.
//! It listens on the loopback interface only, so nothing on the home network can reach it.

use jni::errors::{Error, ThrowRuntimeExAndDefault};
use jni::objects::{JObject, JString};
use jni::sys::{jint, jlong};
use jni::EnvUnowned;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::{Mutex, PoisonError};
use zlyva_server::{Options, Server};

/// A TV box shares its memory with the player that decodes the film.
const DEFAULT_CACHE: u64 = 128 << 20;

struct Running {
    runtime: tokio::runtime::Runtime,
    server: Server,
}

static RUNNING: Mutex<Option<Running>> = Mutex::new(None);

/// Starts the server unless it already runs; answers the port it listens on.
fn start(data_dir: PathBuf, memory_limit: u64) -> std::io::Result<u16> {
    let mut running = RUNNING.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(running) = running.as_ref() {
        return Ok(running.server.address().port());
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(8)
        .thread_name("zlyva")
        .enable_all()
        .build()?;
    let options = Options {
        listen: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
        data_dir,
        memory_limit: Some(memory_limit),
        cache_size: Some(memory_limit.min(DEFAULT_CACHE)),
        ..Options::default()
    };
    let server = runtime.block_on(Server::start(options))?;
    let port = server.address().port();
    *running = Some(Running { runtime, server });
    Ok(port)
}

fn stop() {
    let running = RUNNING.lock().unwrap_or_else(PoisonError::into_inner).take();
    if let Some(Running { runtime, server }) = running {
        runtime.block_on(server.shutdown());
    }
}

// An app binds these by name: a class `home.kino.torr.Embedded` with `nativeStart` and `nativeStop`.
#[unsafe(no_mangle)]
pub extern "system" fn Java_home_kino_torr_Embedded_nativeStart<'local>(
    mut env: EnvUnowned<'local>,
    _this: JObject<'local>,
    data_dir: JString<'local>,
    memory_limit: jlong,
) -> jint {
    env.with_env(|env| -> Result<jint, Error> {
        let data_dir = PathBuf::from(data_dir.try_to_string(env)?);
        let limit = u64::try_from(memory_limit).unwrap_or(DEFAULT_CACHE);
        // Zero tells the app to fall back to whatever else it has.
        Ok(start(data_dir, limit).map_or(0, jint::from))
    })
    .resolve::<ThrowRuntimeExAndDefault>()
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_home_kino_torr_Embedded_nativeStop<'local>(_env: EnvUnowned<'local>, _this: JObject<'local>) {
    stop();
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    #[test]
    fn starts_once_answers_on_loopback_and_stops() {
        let dir = std::env::temp_dir().join(format!("zlyva-android-{}", std::process::id()));
        let port = start(dir.clone(), 64 << 20).unwrap();
        assert_eq!(start(dir.clone(), 64 << 20).unwrap(), port);
        let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
        write!(stream, "GET /echo HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).unwrap();
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        stop();
        assert!(std::net::TcpStream::connect(("127.0.0.1", port)).is_err());
        std::fs::remove_dir_all(dir).ok();
    }
}
