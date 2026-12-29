//! Settings in TorrServer's shape, so existing scripts and clients keep working, and their
//! translation into engine configuration.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::PathBuf;
use std::time::Duration;
use zlyva_engine::session::{Config, Encryption, DEFAULT_TRACKERS};

/// Preload never fetches more than this, whatever percentage of the cache is asked for.
pub const MAX_PRELOAD: u64 = 64 << 20;
/// Memory used in front of a disk cache: what is being downloaded, played and just watched. The
/// read-ahead itself lies on disk.
const MEMORY_WITH_DISK: u64 = 96 << 20;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct Settings {
    // TorrServer's whole set is kept, so that a client reads back what it wrote. A few do nothing
    // here: EnableDebug, EnableIPv6, DisableUPNP, ReaderReadAHead.
    pub cache_size: u64,
    #[serde(rename = "ReaderReadAHead")]
    pub reader_read_ahead: i64,
    pub preload_cache: u64,
    pub use_disk: bool,
    pub torrents_save_path: String,
    pub remove_cache_on_drop: bool,
    pub force_encrypt: bool,
    /// 0 keep, 1 add open trackers, 2 none, 3 replace.
    pub retrackers_mode: i64,
    pub default_trackers: String,
    pub torrent_disconnect_timeout: u64,
    pub enable_debug: bool,
    #[serde(rename = "EnableIPv6")]
    pub enable_ipv6: bool,
    #[serde(rename = "DisableTCP")]
    pub disable_tcp: bool,
    #[serde(rename = "DisableUTP")]
    pub disable_utp: bool,
    #[serde(rename = "DisableUPNP")]
    pub disable_upnp: bool,
    #[serde(rename = "DisableDHT")]
    pub disable_dht: bool,
    #[serde(rename = "DisablePEX")]
    pub disable_pex: bool,
    pub disable_upload: bool,
    /// kB/s.
    pub download_rate_limit: u64,
    /// kB/s.
    pub upload_rate_limit: u64,
    pub connections_limit: u64,
    pub peers_listen_port: u16,
    pub responsive_mode: bool,
}

impl Default for Settings {
    fn default() -> Settings {
        Settings {
            cache_size: 256 << 20,
            reader_read_ahead: 95,
            preload_cache: 10,
            use_disk: false,
            torrents_save_path: String::new(),
            remove_cache_on_drop: false,
            force_encrypt: false,
            retrackers_mode: 1,
            default_trackers: String::new(),
            torrent_disconnect_timeout: 300,
            enable_debug: false,
            enable_ipv6: true,
            disable_tcp: false,
            disable_utp: false,
            disable_upnp: true,
            disable_dht: false,
            disable_pex: false,
            disable_upload: false,
            download_rate_limit: 0,
            upload_rate_limit: 0,
            connections_limit: 80,
            peers_listen_port: 0,
            responsive_mode: true,
        }
    }
}

impl Settings {
    /// `sets` may be the whole object, as TorrServer's clients send it, or only what changes.
    pub fn merged(&self, sets: &Value) -> Option<Settings> {
        let mut all = serde_json::to_value(self).ok()?;
        for (key, value) in sets.as_object()? {
            all.as_object_mut()?.insert(key.clone(), value.clone());
        }
        let mut merged: Settings = serde_json::from_value(all).ok()?;
        merged.cache_size = merged.cache_size.clamp(32 << 20, 1 << 40);
        merged.connections_limit = merged.connections_limit.clamp(1, 1000);
        merged.preload_cache = merged.preload_cache.min(100);
        merged.torrent_disconnect_timeout = merged.torrent_disconnect_timeout.clamp(5, 7 * 24 * 3600);
        Some(merged)
    }

    pub fn preload_bytes(&self) -> u64 {
        (self.cache_size / 100 * self.preload_cache).min(MAX_PRELOAD)
    }

    /// Fills in the parts of the engine configuration that settings control.
    pub fn apply(&self, config: &mut Config, data_dir: &std::path::Path, memory_limit: Option<u64>) {
        let memory = memory_limit.unwrap_or(u64::MAX);
        if self.use_disk {
            config.disk_cache_size = self.cache_size;
            config.cache_size = self.cache_size.min(memory_limit.unwrap_or(MEMORY_WITH_DISK));
            config.cache_dir = Some(if self.torrents_save_path.is_empty() {
                data_dir.join("cache")
            } else {
                PathBuf::from(&self.torrents_save_path)
            });
        } else {
            config.disk_cache_size = 0;
            config.cache_size = self.cache_size.min(memory);
            config.cache_dir = None;
        }
        config.max_connections = self.connections_limit as usize;
        config.upload = !self.disable_upload;
        config.upload_limit = self.upload_rate_limit.saturating_mul(1024);
        config.download_limit = self.download_rate_limit.saturating_mul(1024);
        config.idle_timeout = Duration::from_secs(self.torrent_disconnect_timeout);
        config.encryption = if self.force_encrypt { Encryption::Require } else { Encryption::Prefer };
        config.tcp = !self.disable_tcp;
        config.utp = !self.disable_utp;
        config.pex = !self.disable_pex;
        config.responsive = self.responsive_mode;
        config.default_trackers = match self.retrackers_mode {
            0 | 2 => Vec::new(),
            _ => {
                let own: Vec<String> = self
                    .default_trackers
                    .split_whitespace()
                    .map(str::to_string)
                    .collect();
                if own.is_empty() {
                    DEFAULT_TRACKERS.iter().map(|s| s.to_string()).collect()
                } else {
                    own
                }
            }
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn partial_updates_keep_the_rest_and_preload_is_capped() {
        let s = Settings::default()
            .merged(&json!({"CacheSize": 8u64 << 30, "PreloadCache": 50, "UseDisk": true, "UnknownThing": 1}))
            .unwrap();
        assert_eq!(s.connections_limit, 80);
        assert_eq!(s.preload_bytes(), MAX_PRELOAD);
        let mut config = Config::default();
        s.apply(&mut config, std::path::Path::new("/data"), None);
        assert_eq!((config.cache_size, config.disk_cache_size), (96 << 20, 8 << 30));
        assert!(Settings::default().merged(&json!({"CacheSize": "big"})).is_none());
    }

    #[test]
    fn field_names_match_torrserver() {
        let v = serde_json::to_value(Settings::default()).unwrap();
        for key in ["CacheSize", "ReaderReadAHead", "PreloadCache", "UseDisk", "DisableDHT", "DisablePEX", "EnableIPv6", "ConnectionsLimit", "PeersListenPort", "TorrentDisconnectTimeout", "RetrackersMode"] {
            assert!(v.get(key).is_some(), "{key}");
        }
    }
}
