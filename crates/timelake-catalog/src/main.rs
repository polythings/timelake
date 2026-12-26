//! `timelake-catalog`: serves a warehouse's tables to engines that find them through an Iceberg REST catalog.

use std::io::{IsTerminal, stderr};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use clap::Parser;
use timelake::{Lake, parse_duration};
use timelake_catalog::{Access, Catalog, Limits, RebasedAppends, Token, serve};
use timelake_service::Signals;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

/// Has the token. There is no flag that takes it, since other users of the machine can see a program's flags.
const TOKEN: &str = "TIMELAKE_CATALOG_TOKEN";

#[derive(Parser)]
#[expect(clippy::doc_markdown, reason = "doc comments are clap help text, shown verbatim")]
#[command(version, about = "An Iceberg REST catalog for the tables of a Timelake warehouse")]
struct Args {
    /// Warehouse location: s3://bucket/prefix, gs://…, az://…, file:///… or a local path.
    #[arg(short, long, env = "TIMELAKE_WAREHOUSE", default_value = "./warehouse")]
    warehouse: String,
    /// Storage option, e.g. -o aws_endpoint=http://localhost:9000 -o aws_allow_http=true.
    #[arg(short = 'o', long = "option", value_parser = parse_option)]
    options: Vec<(String, String)>,
    /// Address and port to listen on. If other machines can reach it, clients need a token.
    #[arg(long, value_name = "ADDRESS", default_value = "127.0.0.1:8181")]
    listen: SocketAddr,
    /// File with the token that clients have to send (Authorization: Bearer …). The environment variable
    /// TIMELAKE_CATALOG_TOKEN can have the token instead.
    #[arg(long, value_name = "FILE")]
    token_file: Option<PathBuf>,
    /// Serve anyone who reaches the address, for example behind a proxy that checks requests.
    #[arg(long)]
    allow_anonymous: bool,
    /// Load tables from memory for this long after a look at the storage, without another one. It saves requests, and
    /// clients see what others commit or drop that much later. Commits always start from the newest version.
    #[arg(long, value_name = "DURATION", default_value = "0s", value_parser = parse_duration)]
    max_age: Duration,
    /// Which appends to time-series tables go on top of commits that came before them, instead of being refused (409).
    /// `asked`: those of clients that send the header Timelake-Rebase-Appends: true. `all`: also those of clients that
    /// don't say. Then a MERGE or an overwrite that finds nothing to replace isn't done again either, and rows can be
    /// there twice without any error. All catalogs that serve a warehouse need the same setting.
    #[arg(long, value_name = "WHICH", value_enum, default_value = "asked", hide_possible_values = true)]
    rebase_appends: RebasedAppends,
    /// Connections open at a time. More wait until one ends.
    #[arg(long, value_name = "NUMBER", default_value_t = 1024)]
    max_connections: usize,
    /// How long a client may take to send a request, may take nothing of its answer, and may keep a connection
    /// open without a request.
    #[arg(long, value_name = "DURATION", default_value = "30s", value_parser = parse_duration)]
    client_timeout: Duration,
    /// How long requests under way may take once the program is told to stop.
    #[arg(long, value_name = "DURATION", default_value = "10s", value_parser = parse_duration)]
    stop_timeout: Duration,
}

/// The text isn't in the error: it can be a secret.
fn parse_option(text: &str) -> Result<(String, String), &'static str> {
    text.split_once('=').map(|(key, value)| (key.into(), value.into())).ok_or("expected key=value")
}

impl Args {
    /// Who may call the catalog. `token` is what the environment variable has.
    fn access(&self, token: Option<String>) -> Result<Access> {
        let token = token.filter(|token| !token.is_empty());
        ensure!(
            usize::from(self.allow_anonymous) + usize::from(self.token_file.is_some()) + usize::from(token.is_some())
                < 2,
            "give one of {TOKEN}, --token-file, and --allow-anonymous"
        );
        let token = match &self.token_file {
            Some(file) => {
                let text = std::fs::read_to_string(file).with_context(|| format!("can't read {}", file.display()))?;
                Some(text.trim_end().to_string())
            }
            None => token,
        };
        let access = match token {
            Some(token) => Access::Token(Token::new(token)?),
            None if self.allow_anonymous => Access::Anyone,
            None => Access::Local,
        };
        access.check_address(self.listen).with_context(|| {
            format!(
                "set {TOKEN} or --token-file, or --allow-anonymous if something in front of the catalog checks requests"
            )
        })?;
        Ok(access)
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).with_writer(stderr).with_ansi(stderr().is_terminal()).init();

    let mut signals = Signals::new()?;
    let access = args.access(std::env::var(TOKEN).ok())?;
    let who = match access {
        Access::Token(_) => "to clients with the token",
        Access::Local => "to programs on this machine",
        Access::Anyone => "to anyone, without a token",
    };
    let limits = Limits {
        client_timeout: args.client_timeout,
        max_connections: args.max_connections,
        stop_timeout: args.stop_timeout,
    };
    let lake = Lake::open(&args.warehouse, args.options.into_iter().collect())?;
    if let Some(warning) = lake.warning() {
        tracing::warn!("{warning}");
    }
    let listener = TcpListener::bind(args.listen).await.with_context(|| format!("can't listen at {}", args.listen))?;
    println!("Serving {} at http://{} {who}", lake.location(), listener.local_addr()?);
    let stop = async {
        let signal = signals.next().await;
        tracing::info!("{signal}: finishing the requests under way");
    };
    let catalog = Catalog::new(lake).with_max_age(args.max_age).with_rebased_appends(args.rebase_appends);
    Ok(serve(listener, catalog, access, limits, stop).await?)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn access(flags: &[&str], token: Option<&str>) -> Result<Access, String> {
        let args = Args::try_parse_from([&["timelake-catalog"], flags].concat()).unwrap();
        args.access(token.map(String::from)).map_err(|e| format!("{e:#}"))
    }

    #[test]
    fn others_need_a_token_unless_told_otherwise() {
        let secret = Access::Token(Token::new("secret").unwrap());
        let everywhere = ["--listen", "0.0.0.0:8181"];
        assert_eq!(access(&[], None), Ok(Access::Local));
        assert_eq!(access(&["--listen", "[::1]:80"], Some("")), Ok(Access::Local), "an empty variable is none");
        assert_eq!(access(&[], Some("secret")), Ok(secret.clone()));
        assert_eq!(access(&everywhere, Some("secret")), Ok(secret));
        assert_eq!(access(&[&everywhere[..], &["--allow-anonymous"]].concat(), None), Ok(Access::Anyone));
        for token in [None, Some("")] {
            let error = access(&everywhere, token).unwrap_err();
            assert!(error.contains("0.0.0.0:8181") && error.contains("--allow-anonymous"), "{error}");
        }
        assert!(access(&["--allow-anonymous"], Some("secret")).unwrap_err().starts_with("give one of"));
    }

    #[test]
    fn a_token_can_be_in_a_file() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("token");
        let flags = ["--listen", "0.0.0.0:8181", "--token-file", file.to_str().unwrap()];
        assert!(access(&flags, None).unwrap_err().contains("can't read"));
        std::fs::write(&file, "secret\n").unwrap();
        assert_eq!(access(&flags, None), Ok(Access::Token(Token::new("secret").unwrap())));
        assert!(access(&flags, Some("other")).unwrap_err().starts_with("give one of"));
        for wrong in ["", "\n", "two words"] {
            std::fs::write(&file, wrong).unwrap();
            let error = access(&flags, None).unwrap_err();
            assert!(error.contains("a token needs") && !error.contains("two words"), "{error}");
        }
    }

    #[test]
    fn a_wrong_option_is_not_repeated() {
        let args = ["timelake-catalog", "-o", "aws_secret_access_key:hunter2"];
        let error = Args::try_parse_from(args).err().unwrap().to_string();
        assert!(error.contains("expected key=value"), "{error}");
    }
}
