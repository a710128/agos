//! Agos server binary entry point (thin composition root).
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/protocol.md

#![forbid(unsafe_code)]

use agos_server::{Logger, Server, ServerConfig, parse_cli_args};
use std::process::ExitCode;

const USAGE: &str = "\
agos-server - Agos kernel server

Usage:
  agos-server [--home PATH] [--socket PATH] [--config PATH] [--mock-script PATH]

Options:
  --home PATH         Agos home directory
  --socket PATH       Unix domain socket path
  --config PATH       config.toml path (default: <home>/config.toml)
  --mock-script PATH  Mock model script JSON path
  -h, --help          Show this help
";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|arg| arg == "--help" || arg == "-h") {
        print!("{USAGE}");
        return ExitCode::SUCCESS;
    }
    let cli = match parse_cli_args(args) {
        Ok(cli) => cli,
        Err(error) => {
            eprintln!("agos-server: {error}");
            return ExitCode::FAILURE;
        }
    };
    let config = match ServerConfig::resolve_from_process(&cli) {
        Ok(config) => config,
        Err(error) => {
            eprintln!("agos-server: {error}");
            return ExitCode::FAILURE;
        }
    };
    let logger = Logger::new(config.log_level);
    let server = match Server::start(config) {
        Ok(server) => server,
        Err(error) => {
            eprintln!("agos-server: {error}");
            return ExitCode::FAILURE;
        }
    };
    logger.debug(format!("serving on {}", server.socket_path().display()));
    // Foreground process without signal handlers: default OS termination applies.
    match server.wait() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("agos-server: {error}");
            ExitCode::FAILURE
        }
    }
}
