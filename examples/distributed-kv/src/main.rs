//! A Redis-style client interface for three disk-backed Skiff voters.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::thread;
use std::time::Duration;
use std::{collections::BTreeMap, env};

use bytes::Bytes;
use clap::Parser;
use opentelemetry::{KeyValue, metrics::MeterProvider as _};
use opentelemetry_otlp::{MetricExporter, Protocol, WithExportConfig as _};
use opentelemetry_sdk::{
    Resource,
    metrics::{PeriodicReader, SdkMeterProvider},
};
use skiff_node::{Client, ClientError, NodeConfig, Voter, VoterError};

#[derive(Parser)]
#[command(about = "Serve a Redis-style key-value store on one Skiff voter")]
struct Args {
    #[arg(short, long)]
    config: PathBuf,
    #[arg(short, long)]
    listen: SocketAddr,
}

fn main() -> Result<(), VoterError> {
    let args = Args::parse();
    let listener = TcpListener::bind(args.listen)?;
    let mut state = BTreeMap::new();
    let mut config = NodeConfig::from_toml_file(&args.config)?;
    let provider = metrics_provider(listener.local_addr()?)?;
    let metrics = if let Some(provider) = &provider {
        config = config.with_meter_provider(provider);
        let meter = provider.meter("distributed-kv");
        Some((
            meter
                .u64_counter("skiff.kv.applied.operations")
                .with_description("Committed KV operations applied on this voter, including replay")
                .with_unit("{operation}")
                .build(),
            meter
                .u64_gauge("skiff.kv.keys")
                .with_description("Keys in this voter's applied KV state")
                .with_unit("{key}")
                .build(),
        ))
    } else {
        None
    };
    let (voter, mut client) = Voter::start(config, "redis-kv-v1", move |command| {
        let (operation, reply) = apply(&mut state, command)?;
        if let Some((operations, keys)) = &metrics {
            operations.add(1, &[KeyValue::new("command", operation)]);
            keys.record(state.len() as u64, &[]);
        }
        Ok(reply)
    })?;
    thread::Builder::new()
        .name("kv-listener".into())
        .spawn(move || serve(&listener, &mut client))?;
    let result = voter.join();
    if let Some(provider) = provider {
        let exported = provider.shutdown().map_err(Into::into);
        return result.and(exported);
    }
    result
}

fn metrics_provider(listen: SocketAddr) -> Result<Option<SdkMeterProvider>, VoterError> {
    if env::var_os("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT").is_none()
        && env::var_os("OTEL_EXPORTER_OTLP_ENDPOINT").is_none()
    {
        return Ok(None);
    }
    let exporter = MetricExporter::builder()
        .with_http()
        .with_protocol(Protocol::HttpBinary)
        .build()?;
    let resource = Resource::builder()
        .with_service_name("distributed-kv")
        .with_attribute(KeyValue::new("service.instance.id", listen.to_string()))
        .build();
    Ok(Some(
        SdkMeterProvider::builder()
            .with_reader(PeriodicReader::builder(exporter).build())
            .with_resource(resource)
            .build(),
    ))
}

fn serve(listener: &TcpListener, client: &mut Client<Bytes>) {
    for socket in listener.incoming() {
        let Ok(socket) = socket else {
            break;
        };
        let _ = connection(socket, client);
    }
}

fn connection(socket: TcpStream, client: &mut Client<Bytes>) -> io::Result<()> {
    socket.set_nodelay(true)?;
    socket.set_read_timeout(Some(Duration::from_secs(60)))?;
    socket.set_write_timeout(Some(Duration::from_secs(3)))?;
    let mut input = BufReader::new(socket);
    loop {
        let args = match read_request(&mut input, client.max_command_bytes().max(4)) {
            Ok(Some(args)) => args,
            Ok(None) => return Ok(()),
            Err(error) if error.kind() == io::ErrorKind::InvalidData => {
                return input.get_mut().write_all(b"-ERR invalid RESP2 request\r\n");
            }
            Err(error) => return Err(error),
        };
        let response = match args.as_slice() {
            [name] if name.eq_ignore_ascii_case(b"PING") => Ok(Bytes::from_static(b"+PONG\r\n")),
            [name, key, value] if name.eq_ignore_ascii_case(b"SET") => {
                execute(client, b'S', key, value)
            }
            [name, key] if name.eq_ignore_ascii_case(b"GET") => execute(client, b'G', key, b""),
            [name, key] if name.eq_ignore_ascii_case(b"DEL") => execute(client, b'D', key, b""),
            _ => Ok(Bytes::from_static(
                b"-ERR expected PING, GET key, SET key value, or DEL key\r\n",
            )),
        };
        match response {
            Ok(reply) => input.get_mut().write_all(&reply)?,
            Err(error @ (ClientError::NotLeader(_) | ClientError::Busy)) => {
                write!(input.get_mut(), "-TRYAGAIN {error}\r\n")?;
            }
            Err(error) => write!(input.get_mut(), "-ERR {error}\r\n")?,
        }
    }
}

fn execute(
    client: &mut Client<Bytes>,
    op: u8,
    key: &[u8],
    value: &[u8],
) -> Result<Bytes, ClientError> {
    let mut command = Vec::with_capacity(3 + key.len() + value.len());
    command.push(op);
    command.extend_from_slice(&u16::try_from(key.len()).expect("bounded key").to_be_bytes());
    command.extend_from_slice(key);
    command.extend_from_slice(value);
    client.execute(&command, Duration::from_secs(3))
}

fn read_request(
    input: &mut impl BufRead,
    mut remaining: usize,
) -> io::Result<Option<Vec<Vec<u8>>>> {
    let Some(count) = read_length(input, b'*')? else {
        return Ok(None);
    };
    if count > 8 {
        return Err(invalid());
    }
    let mut args = Vec::with_capacity(count);
    for _ in 0..count {
        let len = read_length(input, b'$')?
            .filter(|&len| len <= remaining)
            .ok_or_else(invalid)?;
        remaining -= len;
        let mut arg = vec![0; len];
        input.read_exact(&mut arg)?;
        let mut ending = [0; 2];
        input.read_exact(&mut ending)?;
        if ending != *b"\r\n" {
            return Err(invalid());
        }
        args.push(arg);
    }
    Ok(Some(args))
}

fn read_length(input: &mut impl BufRead, prefix: u8) -> io::Result<Option<usize>> {
    let mut line = Vec::new();
    if input.take(24).read_until(b'\n', &mut line)? == 0 {
        return Ok(None);
    }
    let [start, digits @ .., b'\r', b'\n'] = line.as_slice() else {
        return Err(invalid());
    };
    if *start != prefix || digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return Err(invalid());
    }
    let len = str::from_utf8(digits)
        .expect("ASCII digits")
        .parse()
        .map_err(|_| invalid())?;
    Ok(Some(len))
}

fn apply(
    state: &mut BTreeMap<Vec<u8>, Vec<u8>>,
    command: &[u8],
) -> io::Result<(&'static str, Bytes)> {
    let [op, high, low, body @ ..] = command else {
        return Err(invalid());
    };
    let (key, value) = body
        .split_at_checked(usize::from(u16::from_be_bytes([*high, *low])))
        .ok_or_else(invalid)?;
    match op {
        b'S' => {
            state.insert(key.to_vec(), value.to_vec());
            Ok(("set", Bytes::from_static(b"+OK\r\n")))
        }
        b'G' if value.is_empty() => {
            let Some(value) = state.get(key) else {
                return Ok(("get", Bytes::from_static(b"$-1\r\n")));
            };
            let mut reply = format!("${}\r\n", value.len()).into_bytes();
            reply.extend_from_slice(value);
            reply.extend_from_slice(b"\r\n");
            Ok(("get", reply.into()))
        }
        b'D' if value.is_empty() => {
            let removed = state.remove(key).is_some();
            Ok((
                "del",
                Bytes::from_static(if removed { b":1\r\n" } else { b":0\r\n" }),
            ))
        }
        _ => Err(invalid()),
    }
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid key-value request")
}
