//! Binary entry point for agos-server.
//!
//! Spec: docs/architecture/protocol.md

#![forbid(unsafe_code)]

use agos_server::Server;
use agos_server::config::ServerConfig;
use std::path::PathBuf;

fn usage() -> &'static str {
    "usage: agos-server [--config <path> | --home <dir>]\n  --config <path>  path to config.toml\n  --home <dir>     home whose config.toml is loaded"
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut config_path: Option<PathBuf> = None;
    let mut index = 0;
    while index < args.len() {
        match args[index].as_str() {
            "--help" | "-h" => {
                println!("{}", usage());
                return;
            }
            "--version" | "-V" => {
                println!("agos-server {}", env!("CARGO_PKG_VERSION"));
                return;
            }
            "--config" => {
                index += 1;
                let Some(value) = args.get(index) else {
                    eprintln!("error: --config requires a path");
                    std::process::exit(2);
                };
                config_path = Some(PathBuf::from(value));
            }
            "--home" => {
                index += 1;
                let Some(value) = args.get(index) else {
                    eprintln!("error: --home requires a directory");
                    std::process::exit(2);
                };
                config_path = Some(PathBuf::from(value).join("config.toml"));
            }
            other => {
                eprintln!("error: unknown argument {other:?}");
                eprintln!("{}", usage());
                std::process::exit(2);
            }
        }
        index += 1;
    }
    let path = config_path.unwrap_or_else(|| {
        std::env::var("AGOS_HOME")
            .map(|home| PathBuf::from(home).join("config.toml"))
            .unwrap_or_else(|_| PathBuf::from("config.toml"))
    });
    let config = match ServerConfig::from_file(&path) {
        Ok(config) => config,
        Err(error) => {
            eprintln!("error: {error}");
            std::process::exit(1);
        }
    };
    match Server::start(config) {
        Ok(server) => {
            eprintln!(
                "agos-server listening on {}",
                server.socket_path().display()
            );
            loop {
                std::thread::park();
            }
        }
        Err(error) => {
            eprintln!("error: {error}");
            std::process::exit(1);
        }
    }
}
