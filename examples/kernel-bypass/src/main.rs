#[cfg(not(all(target_os = "linux", any(feature = "af-xdp", feature = "dpdk"))))]
fn main() -> std::process::ExitCode {
    eprintln!("skiff-bypass-rx requires Linux and --features af-xdp or dpdk");
    std::process::ExitCode::FAILURE
}

#[cfg(all(target_os = "linux", any(feature = "af-xdp", feature = "dpdk")))]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    use skiff_transport::bypass::Receiver;
    use std::ffi::CString;
    use std::time::{Duration, Instant};

    let args: Vec<_> = std::env::args().skip(1).collect();
    let (mut receiver, mode, seconds) = match args.as_slice() {
        #[cfg(feature = "af-xdp")]
        [backend, interface, queue, map, mode, seconds] if backend == "xdp" => {
            let zero_copy = match mode.as_str() {
                "zero-copy" => true,
                "copy" => false,
                _ => return Err("AF_XDP mode must be zero-copy or copy".into()),
            };
            (
                Receiver::af_xdp(
                    &CString::new(interface.as_str())?,
                    queue.parse()?,
                    &CString::new(map.as_str())?,
                    zero_copy,
                )?,
                mode.as_str(),
                seconds,
            )
        }
        #[cfg(feature = "dpdk")]
        [backend, seconds, separator, eal @ ..] if backend == "dpdk" && separator == "--" => {
            let eal_arguments = std::iter::once("skiff-bypass-rx")
                .chain(eal.iter().map(String::as_str))
                .map(CString::new)
                .collect::<Result<Vec<_>, _>>()?;
            (Receiver::dpdk(&eal_arguments)?, "dpdk", seconds)
        }
        _ => {
            return Err(
                "usage: skiff-bypass-rx xdp IFACE QUEUE XSKMAP zero-copy|copy SECONDS\n\
                        or: skiff-bypass-rx dpdk SECONDS -- EAL_ARGS"
                    .into(),
            );
        }
    };
    let duration = Duration::from_secs(seconds.parse()?);
    if duration.is_zero() {
        return Err("duration must be positive".into());
    }
    println!("ready mode={mode}");
    let start = Instant::now();
    let mut packets = 0_u64;
    let mut bytes = 0_u64;
    while start.elapsed() < duration {
        let batch = receiver.receive()?;
        if batch.len() == 0 {
            std::thread::sleep(Duration::from_micros(50));
        }
        for packet in batch {
            packets += 1;
            bytes += packet.len() as u64;
        }
    }
    println!("mode={mode} packets={packets} ethernet_bytes={bytes}");
    Ok(())
}
