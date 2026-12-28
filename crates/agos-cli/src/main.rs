//! Agos command-line client entry point.
//!
//! Spec: docs/architecture/protocol.md

#![forbid(unsafe_code)]

const USAGE: &str = "\
agos - Agos command-line client

Usage:
  agos <command> [options]

This M1 scaffold does not implement any commands yet.
";

fn usage() -> &'static str {
    USAGE
}

fn main() -> std::process::ExitCode {
    if std::env::args()
        .skip(1)
        .any(|arg| arg == "--help" || arg == "-h")
    {
        print!("{}", usage());
        return std::process::ExitCode::SUCCESS;
    }
    eprint!("{}", usage());
    std::process::ExitCode::FAILURE
}

#[cfg(test)]
mod tests {
    use super::usage;

    #[test]
    fn usage_mentions_binary_name() {
        assert!(usage().starts_with("agos - "));
    }
}
