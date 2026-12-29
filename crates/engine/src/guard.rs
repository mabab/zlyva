//! Where strangers may not send us. Magnet links, torrent files, trackers and peers all name
//! addresses, and whoever wrote them is not to be trusted with this machine or its network.

use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use std::net::{IpAddr, SocketAddr};

/// Marks an announce of ours, so that a server which gets one knows it for what it is.
pub const ANNOUNCE_HEADER: &str = "zlyva-announce";

/// Whether a query is that of an announce.
pub fn announce_shaped(query: &str) -> bool {
    let has = |name: &str| query.split('&').any(|pair| pair.split('=').next() == Some(name));
    has("info_hash") && has("peer_id")
}

/// Where cloud machines keep their credentials: link-local addresses, and the two such services
/// that live elsewhere. No tracker or peer is there.
pub fn off_limits(ip: IpAddr) -> bool {
    match ip.to_canonical() {
        IpAddr::V4(v4) => v4.is_link_local() || v4.octets() == [100, 100, 100, 200],
        IpAddr::V6(v6) => v6.is_unicast_link_local() || v6.segments() == [0xfd00, 0xec2, 0, 0, 0, 0, 0, 0x254],
    }
}

/// The machine the server runs on.
fn this_machine(ip: IpAddr) -> bool {
    let ip = ip.to_canonical();
    ip.is_loopback() || ip.is_unspecified()
}

/// The network around it.
fn near(ip: IpAddr) -> bool {
    match ip.to_canonical() {
        // The second range is carrier-grade NAT, used by overlay VPNs such as Tailscale.
        IpAddr::V4(v4) => v4.is_private() || (v4.octets()[0] == 100 && (64..128).contains(&v4.octets()[1])),
        IpAddr::V6(v6) => v6.is_unique_local(),
    }
}

/// This machine or its network.
fn inside(ip: IpAddr) -> bool {
    this_machine(ip) || near(ip)
}

/// A name that means something only on the network it is asked on.
fn local_name(name: &str) -> bool {
    let name = name.trim_end_matches('.').to_ascii_lowercase();
    let local = [".localhost", ".local", ".lan", ".home", ".home.arpa", ".internal", ".ts.net"];
    !name.contains('.') || local.iter().any(|end| name.ends_with(end))
}

/// The addresses a name led to, unless one of them is not to be dialled. Only `localhost` may
/// mean this machine.
fn dialable(name: &str, addresses: Vec<SocketAddr>) -> Option<Vec<SocketAddr>> {
    let refused = |ip| off_limits(ip) || (this_machine(ip) && name != "localhost");
    (!addresses.iter().any(|a| refused(a.ip()))).then_some(addresses)
}

/// `dialable`, and a name the world at large can answer for leads out into that world.
fn dialable_from_outside(name: &str, addresses: Vec<SocketAddr>) -> Option<Vec<SocketAddr>> {
    let led_in = !local_name(name) && addresses.iter().any(|a| inside(a.ip()));
    dialable(name, addresses).filter(|_| !led_in)
}

type Check = fn(&str, Vec<SocketAddr>) -> Option<Vec<SocketAddr>>;

/// Whether a link is still at home after an answer from `remote`: what a name resolved to
/// does not tell which of its addresses answered, or what it says the next time.
pub fn still_home(at_home: bool, remote: Option<SocketAddr>) -> bool {
    at_home && remote.is_some_and(|a| inside(a.ip()))
}

/// Checking inside the lookup means that what is checked is what gets dialled: a name cannot
/// answer differently the second time it is asked.
fn resolve_checked(name: Name, check: Check) -> Resolving {
    Box::pin(async move {
        let found = tokio::net::lookup_host((name.as_str(), 0)).await?.collect();
        let addresses = check(name.as_str(), found).ok_or("this address is not allowed")?;
        Ok(Box::new(addresses.into_iter()) as Addrs)
    })
}

/// Resolves names for requests to addresses the user chose.
pub struct Resolver;

impl Resolve for Resolver {
    fn resolve(&self, name: Name) -> Resolving {
        resolve_checked(name, dialable)
    }
}

/// Resolves names for requests to addresses strangers chose.
pub struct OutsideResolver;

impl Resolve for OutsideResolver {
    fn resolve(&self, name: Name) -> Resolving {
        resolve_checked(name, dialable_from_outside)
    }
}

/// Whether the address as written points at this machine or its network.
pub fn names_inside(url: &url::Url) -> bool {
    match url.host() {
        Some(url::Host::Ipv4(ip)) => inside(ip.into()),
        Some(url::Host::Ipv6(ip)) => inside(ip.into()),
        Some(url::Host::Domain(name)) => local_name(name),
        None => false,
    }
}

/// Whether a link the user gave stays at home. A link that does not may not redirect back in.
pub async fn leads_inside(url: &url::Url) -> bool {
    if names_inside(url) {
        return true;
    }
    let Some(url::Host::Domain(name)) = url.host() else { return false };
    tokio::net::lookup_host((name, 0)).await.is_ok_and(|mut found| found.any(|a| inside(a.ip())))
}

/// Whether a tracker URL may be requested. A tracker on this machine or beside it is fine, but
/// only its announce address: anything else would let a torrent file make requests of the
/// services around us.
pub(crate) fn tracker_allowed(url: &url::Url) -> bool {
    let path = url.path();
    let at = |ip: IpAddr| {
        if off_limits(ip) {
            false
        } else if this_machine(ip) {
            path == "/announce"
        } else {
            !near(ip) || path.ends_with("/announce")
        }
    };
    match url.host() {
        Some(url::Host::Ipv4(ip)) => at(ip.into()),
        Some(url::Host::Ipv6(ip)) => at(ip.into()),
        Some(url::Host::Domain(name)) => {
            let name = name.trim_end_matches('.');
            if name == "localhost" || name.ends_with(".localhost") {
                path == "/announce"
            } else {
                !local_name(name) || path.ends_with("/announce")
            }
        }
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_is_not_a_way_to_an_address_that_is_refused() {
        let addr = |a: &str| a.parse::<SocketAddr>().unwrap();
        let fine = vec![addr("93.184.216.34:0"), addr("192.168.1.5:0"), addr("[2001:db8::1]:0")];
        assert_eq!(dialable("films.example", fine.clone()), Some(fine));
        for bad in ["169.254.169.254:0", "[fe80::1]:0", "[::ffff:169.254.169.254]:0", "127.0.0.1:0", "[::1]:0"] {
            assert_eq!(dialable("films.example", vec![addr("93.184.216.34:0"), addr(bad)]), None, "{bad}");
        }
        assert!(dialable("localhost", vec![addr("127.0.0.1:0")]).is_some());
    }

    #[test]
    fn a_stranger_s_name_does_not_lead_inside() {
        let addr = |a: &str| vec![a.parse::<SocketAddr>().unwrap()];
        for inner in ["192.168.1.1:0", "10.0.0.2:0", "100.64.0.1:0", "[fd12::1]:0"] {
            assert_eq!(dialable_from_outside("rebind.example", addr(inner)), None, "{inner}");
            assert!(dialable_from_outside("nas.local", addr(inner)).is_some(), "{inner}");
        }
        assert!(dialable_from_outside("films.example", addr("93.184.216.34:0")).is_some());
    }

    #[tokio::test]
    async fn a_link_to_home_is_told_from_a_link_to_the_world() {
        let url = |u: &str| url::Url::parse(u).unwrap();
        for home in ["http://127.0.0.1:9117/dl", "http://[::1]/x", "http://192.168.1.5/x", "http://jackett:9117/dl"] {
            assert!(names_inside(&url(home)) && leads_inside(&url(home)).await, "{home}");
        }
        for away in ["http://93.184.216.34/x", "https://[2001:db8::1]/x"] {
            assert!(!names_inside(&url(away)) && !leads_inside(&url(away)).await, "{away}");
        }
    }

    #[test]
    fn home_is_where_the_answers_come_from() {
        let from = |a: &str| Some(a.parse::<SocketAddr>().unwrap());
        assert!(still_home(true, from("192.168.1.5:80")) && still_home(true, from("127.0.0.1:80")));
        // A public address answered, whatever the name had also resolved to.
        assert!(!still_home(true, from("93.184.216.34:443")));
        assert!(!still_home(true, None));
        assert!(!still_home(false, from("127.0.0.1:80")));
    }

    #[test]
    fn trackers_nearby_are_asked_only_to_announce() {
        let allowed = |u: &str| tracker_allowed(&url::Url::parse(u).unwrap());
        for ok in [
            "http://tracker.example/abc/announce.php",
            "https://93.184.216.34/x",
            "http://192.168.1.7:6969/key/announce",
            "http://[::1]:6969/announce",
        ] {
            assert!(allowed(ok), "{ok}");
        }
        for bad in [
            "http://169.254.169.254/announce",
            "http://2130706433/settings",
            "http://0.0.0.0:8090/stream",
            "http://192.168.1.1/reboot",
            "http://[::ffff:127.0.0.1]:8090/torrents",
            "http://box.localhost/settings",
            "http://torrserver:8090/stream",
            "http://nas.local/reboot",
            "http://100.100.100.200/latest/meta-data/",
            "http://[fd00:ec2::254]/announce",
        ] {
            assert!(!allowed(bad), "{bad}");
        }
    }
}
