//! Compare multicast repair policies over real UDP sockets on loopback.

mod receive;
mod send;
mod wire;

use std::error::Error;
use std::net::{Ipv4Addr, SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use skiff_transport::UdpTransport;
use socket2::{Domain, Protocol, SockRef, Socket, Type};

use receive::Receiver;
use send::{LIVE_PER_TICK, Run};
use wire::DATA_BYTES;

const PEERS: usize = 4;
const INTERFACE: Ipv4Addr = Ipv4Addr::LOCALHOST;
const GROUP: Ipv4Addr = Ipv4Addr::new(239, 192, 0, 29);
const WAIT_LIMIT: Duration = Duration::from_secs(15);
type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Policy {
    Window,
    Selective,
}

#[derive(Clone, Copy, Debug)]
enum Profile {
    Fixed,
    Saturated,
    Recovery,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Scenario {
    Clean,
    SharedLoss,
    TailLoss,
    FeedbackLoss,
    Pause,
}

fn sockets() -> Result<(UdpTransport, SocketAddr, Vec<Receiver>)> {
    let socket = UdpSocket::bind((INTERFACE, 0))?;
    SockRef::from(&socket).set_multicast_if_v4(&INTERFACE)?;
    socket.set_multicast_ttl_v4(1)?;
    socket.set_multicast_loop_v4(true)?;
    let publisher = UdpTransport::from_socket(socket)?;
    let mut port = 0;
    let mut receivers = Vec::new();
    for _ in 0..PEERS {
        let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
        socket.set_reuse_address(true)?;
        #[cfg(target_os = "macos")]
        socket.set_reuse_port(true)?;
        socket.bind(&SocketAddr::from((Ipv4Addr::UNSPECIFIED, port)).into())?;
        let live = UdpTransport::from_socket(socket.into())?;
        port = live.socket().local_addr()?.port();
        live.join_multicast_v4(GROUP, INTERFACE)?;
        // Keep the kernel queue finite so a stopped consumer can overrun it.
        live.set_buffer_sizes(128 * 1_024)?;
        let direct = UdpTransport::bind((INTERFACE, 0).into())?;
        let address = direct.socket().local_addr()?;
        receivers.push(Receiver {
            live,
            direct,
            address,
        });
    }
    Ok((publisher, (GROUP, port).into(), receivers))
}

fn trial(scenario: Scenario, policy: Policy, profile: Profile, total: u32) -> Result<()> {
    let (publisher, group, receivers) = sockets()?;
    let publisher_address = publisher.socket().local_addr()?;
    let addresses = std::array::from_fn(|id| receivers[id].address);
    let stop = AtomicBool::new(false);
    let (outcome, counts) = thread::scope(|scope| {
        let workers: Vec<_> = receivers
            .into_iter()
            .enumerate()
            .map(|(id, receiver)| {
                let stop = &stop;
                scope.spawn(move || receiver.run(id, publisher_address, scenario, total, stop))
            })
            .collect();
        let outcome = send::run(publisher, group, addresses, policy, profile, total);
        stop.store(true, Ordering::Relaxed);
        let counts = workers
            .into_iter()
            .map(|worker| worker.join().expect("receiver thread panicked"))
            .collect::<std::result::Result<Vec<_>, _>>();
        (outcome, counts)
    });
    let run = outcome?;
    let counts = counts?;
    let Run {
        live,
        live_end,
        end,
        shared_repairs,
        directed_repairs,
        probes,
        sample,
    } = run;
    let rejoin = counts[0].resumed.and_then(|resume| {
        sample
            .iter()
            .find(|&&(time, tip, prefix)| {
                time >= resume && tip.saturating_sub(prefix) <= 2 * LIVE_PER_TICK
            })
            .map(|&(time, tip, _)| (time.duration_since(resume).as_millis(), tip < total))
    });
    let data_bytes = (live as usize + shared_repairs + directed_repairs) * DATA_BYTES;
    let duplicates = counts.iter().map(|count| count.duplicates).sum::<usize>();
    let beyond = counts
        .iter()
        .map(|count| count.beyond_credit)
        .sum::<usize>();
    let injected = counts
        .iter()
        .map(|count| count.injected_loss)
        .sum::<usize>();
    let (rejoin_ms, rejoin_under_load) = rejoin
        .map_or((String::new(), String::new()), |(ms, live)| {
            (ms.to_string(), live.to_string())
        });
    println!(
        "{scenario:?},{policy:?},{profile:?},{},{},{live},{shared_repairs},{directed_repairs},{data_bytes},{duplicates},{beyond},{injected},{probes},{rejoin_ms},{rejoin_under_load}",
        live_end.as_millis(),
        end.as_millis()
    );
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args
        .first()
        .is_some_and(|arg| arg == "-h" || arg == "--help")
    {
        println!(
            "multicast_recovery [all|clean|shared|tail|feedback|pause] \
             [both|window|selective] [packets: 1024..=40000] [fixed|saturated|recovery]"
        );
        return Ok(());
    }
    let scenarios = match args.first().map_or("all", String::as_str) {
        "all" => &[
            Scenario::Clean,
            Scenario::SharedLoss,
            Scenario::TailLoss,
            Scenario::FeedbackLoss,
            Scenario::Pause,
        ][..],
        "clean" => &[Scenario::Clean],
        "shared" => &[Scenario::SharedLoss],
        "tail" => &[Scenario::TailLoss],
        "feedback" => &[Scenario::FeedbackLoss],
        "pause" => &[Scenario::Pause],
        _ => return Err("unknown scenario; see --help".into()),
    };
    let policies = match args.get(1).map_or("both", String::as_str) {
        "both" => &[Policy::Window, Policy::Selective][..],
        "window" => &[Policy::Window],
        "selective" => &[Policy::Selective],
        _ => return Err("unknown repair policy; see --help".into()),
    };
    let total = args
        .get(2)
        .map_or(Ok(16_384), |value| value.parse::<u32>())?;
    let profile = match args.get(3).map_or("fixed", String::as_str) {
        "fixed" => Profile::Fixed,
        "saturated" => Profile::Saturated,
        "recovery" => Profile::Recovery,
        _ => return Err("unknown load profile; see --help".into()),
    };
    if !(1_024..=40_000).contains(&total) || args.len() > 4 {
        return Err("invalid arguments; see --help".into());
    }
    println!(
        "scenario,policy,profile,live_end_ms,all_received_ms,live_packets,shared_repairs,directed_repairs,\
         sender_data_bytes,duplicate_receives,beyond_credit_receives,injected_losses,\
         status_probes,rejoin_after_resume_ms,rejoin_under_load"
    );
    for &scenario in scenarios {
        for &policy in policies {
            trial(scenario, policy, profile, total)?;
        }
    }
    Ok(())
}
