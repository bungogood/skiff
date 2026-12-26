use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;

use clap::Parser;

#[derive(Parser)]
#[command(about = "Apply configured KV commands on one voter of a Skiff cluster")]
struct Args {
    #[arg(short, long)]
    config: PathBuf,
}

#[derive(Default)]
struct Kv {
    values: BTreeMap<String, String>,
}

impl Kv {
    fn apply(&mut self, command: &[u8]) -> io::Result<()> {
        let invalid = || {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "expected `set KEY=VALUE` or `delete KEY`",
            )
        };
        let text = str::from_utf8(command).map_err(|_| invalid())?;
        if let Some((key, value)) = text
            .strip_prefix("set ")
            .and_then(|rest| rest.split_once('='))
        {
            if valid_key(key) {
                self.values.insert(key.to_owned(), value.to_owned());
                return Ok(());
            }
        } else if let Some(key) = text.strip_prefix("delete ")
            && valid_key(key)
        {
            self.values.remove(key);
            return Ok(());
        }
        Err(invalid())
    }
}

fn valid_key(key: &str) -> bool {
    !key.is_empty()
        && !key
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '=')
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut kv = Kv::default();
    skiff_node::run_commands(&Args::parse().config, |command| kv.apply(command))?;
    for (key, value) in kv.values {
        println!("{key}={value:?}");
    }
    Ok(())
}
