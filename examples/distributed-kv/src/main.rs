//! A Redis-style client interface for three disk-backed Skiff voters.

use std::env;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::thread;
use std::time::Duration;

use clap::Parser;
use opentelemetry::{
    KeyValue,
    metrics::{Counter, Gauge, MeterProvider as _},
};
use opentelemetry_otlp::{MetricExporter, Protocol, WithExportConfig as _};
use opentelemetry_sdk::{
    Resource,
    metrics::{PeriodicReader, SdkMeterProvider},
};
use skiff_node::{
    Client, ClientError, NodeConfig, SnapshotClient, SnapshotStateMachine, SnapshotWriter,
    StateMachine, Voter, VoterError,
};

mod kv;
use kv::{Command, Reply, State};

const APPLICATION_ID: &str = "redis-kv-v2";
type KvMetrics = (Counter<u64>, Gauge<u64>);

#[derive(Parser)]
#[command(about = "Serve a Redis-style key-value store on one Skiff voter")]
struct Args {
    #[arg(short, long)]
    config: PathBuf,
    #[arg(short, long, required_unless_present = "init")]
    listen: Option<SocketAddr>,
    /// Initialize storage for a new voter and exit.
    #[arg(long, conflicts_with = "listen")]
    init: bool,
}

fn main() -> Result<(), VoterError> {
    let args = Args::parse();
    let config = NodeConfig::from_toml_file(&args.config)?;
    if args.init {
        return Voter::bootstrap(&config, APPLICATION_ID);
    }
    let listener = TcpListener::bind(args.listen.ok_or("listen address is required")?)?;
    let (config, provider, metrics) = setup_metrics(config, listener.local_addr()?)?;
    let (voter, mut client, snapshots) = Voter::start_with_snapshots(
        config,
        APPLICATION_ID,
        KvApplication { metrics },
        State::new(),
    )?;
    thread::Builder::new()
        .name("kv-listener".into())
        .spawn(move || serve(&listener, &mut client, &snapshots))?;
    let result = voter.join();
    if let Some(provider) = provider {
        let exported = provider.shutdown().map_err(Into::into);
        return result.and(exported);
    }
    result
}

struct KvApplication {
    metrics: Option<KvMetrics>,
}

impl StateMachine for KvApplication {
    type State = State;
    type Reply = Reply;

    fn apply(&mut self, state: &mut State, bytes: &[u8]) -> io::Result<Reply> {
        let command = Command::decode(bytes)?;
        let reply = command.apply(state);
        if let Some((operations, keys)) = &self.metrics {
            operations.add(1, &[KeyValue::new("command", command.name())]);
            keys.record(state.len() as u64, &[]);
        }
        Ok(reply)
    }
}

impl SnapshotStateMachine for KvApplication {
    fn capture(&self, state: &State) -> io::Result<SnapshotWriter> {
        Ok(state.snapshot())
    }

    fn decode_snapshot(reader: &mut dyn Read) -> io::Result<State> {
        State::decode_snapshot(reader)
    }
}

fn setup_metrics(
    config: NodeConfig,
    listen: SocketAddr,
) -> Result<(NodeConfig, Option<SdkMeterProvider>, Option<KvMetrics>), VoterError> {
    if env::var_os("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT").is_none()
        && env::var_os("OTEL_EXPORTER_OTLP_ENDPOINT").is_none()
    {
        return Ok((config, None, None));
    }
    let exporter = MetricExporter::builder()
        .with_http()
        .with_protocol(Protocol::HttpBinary)
        .build()?;
    let resource = Resource::builder()
        .with_service_name("distributed-kv")
        .with_attribute(KeyValue::new("service.instance.id", listen.to_string()))
        .build();
    let provider = SdkMeterProvider::builder()
        .with_reader(PeriodicReader::builder(exporter).build())
        .with_resource(resource)
        .build();
    let meter = provider.meter("distributed-kv");
    let operations = meter
        .u64_counter("skiff.kv.applied.operations")
        .with_description("Committed KV operations applied on this voter, including replay")
        .with_unit("{operation}")
        .build();
    let keys = meter
        .u64_gauge("skiff.kv.keys")
        .with_description("Keys in this voter's applied state")
        .with_unit("{key}")
        .build();
    Ok((
        config.with_meter_provider(&provider),
        Some(provider),
        Some((operations, keys)),
    ))
}

fn serve(listener: &TcpListener, client: &mut Client<Reply>, snapshots: &SnapshotClient) {
    for socket in listener.incoming() {
        let Ok(socket) = socket else {
            break;
        };
        let _ = connection(socket, client, snapshots);
    }
}

fn connection(
    socket: TcpStream,
    client: &mut Client<Reply>,
    snapshots: &SnapshotClient,
) -> io::Result<()> {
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
        let output = input.get_mut();
        let command = match args.as_slice() {
            [name] if name.eq_ignore_ascii_case(b"PING") => {
                output.write_all(b"+PONG\r\n")?;
                continue;
            }
            [name] if name.eq_ignore_ascii_case(b"SAVE") => {
                let saved = snapshots
                    .request()
                    .and_then(|ticket| ticket.wait(Duration::from_secs(30)));
                match saved {
                    Ok(_) => output.write_all(b"+OK\r\n")?,
                    Err(error) => write!(output, "-ERR snapshot: {error}\r\n")?,
                }
                continue;
            }
            [name, key, value] if name.eq_ignore_ascii_case(b"SET") => Command::Set(key, value),
            [name, key] if name.eq_ignore_ascii_case(b"GET") => Command::Get(key),
            [name, key] if name.eq_ignore_ascii_case(b"DEL") => Command::Del(key),
            _ => {
                output.write_all(
                    b"-ERR expected PING, GET key, SET key value, DEL key, or SAVE\r\n",
                )?;
                continue;
            }
        };
        let response = command
            .encode()
            .ok_or(ClientError::CommandTooLarge)
            .and_then(|bytes| client.execute(&bytes, Duration::from_secs(3)));
        match response {
            Ok(reply) => write_reply(output, reply)?,
            Err(error @ (ClientError::NotLeader(_) | ClientError::Busy)) => {
                write!(output, "-TRYAGAIN {error}\r\n")?;
            }
            Err(error) => write!(output, "-ERR {error}\r\n")?,
        }
    }
}

fn write_reply(output: &mut impl Write, reply: Reply) -> io::Result<()> {
    match reply {
        Reply::Stored => output.write_all(b"+OK\r\n"),
        Reply::Deleted(true) => output.write_all(b":1\r\n"),
        Reply::Deleted(false) => output.write_all(b":0\r\n"),
        Reply::Value(None) => output.write_all(b"$-1\r\n"),
        Reply::Value(Some(value)) => {
            let mut reply = format!("${}\r\n", value.len()).into_bytes();
            reply.extend_from_slice(&value);
            reply.extend_from_slice(b"\r\n");
            output.write_all(&reply)
        }
    }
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

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid key-value request")
}
