//! CLI binary for the Agos client.
//!
//! Spec: docs/architecture/protocol.md

#![forbid(unsafe_code)]

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut stdout = std::io::stdout().lock();
    let mut stderr = std::io::stderr().lock();
    let code = agos_cli::cli::run_cli(&args, &mut stdout, &mut stderr);
    if code != 0 {
        std::process::exit(code);
    }
}
