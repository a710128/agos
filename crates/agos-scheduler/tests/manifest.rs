//! Architecture boundary guards for the pure-policy scheduler crate.
//!
//! Spec: docs/architecture/scheduler.md, docs/architecture/repository.md

/// INV-SCHED-1, INV-SCHED-2, INV-SCHED-3, INV-SCHED-4, INV-SCHED-5 boundary:
/// agos-scheduler is a pure policy library depending only on agos-domain + std,
/// with no I/O, real-time, synchronization, or thread-creation calls in source.
/// INV-REPO-5: internal workspace crate is not publishable.
/// INV-REPO-8: no agos-testkit in dependencies/build-dependencies (none at all).
#[test]
fn inv_sched_boundary_manifest_only_depends_on_agos_domain_and_std() {
    let manifest = include_str!("../Cargo.toml");
    assert!(manifest.contains("name = \"agos-scheduler\""));
    assert!(manifest.contains("publish.workspace = true"));
    assert!(manifest.contains("version.workspace = true"));
    assert!(manifest.contains("edition.workspace = true"));
    assert!(manifest.contains("license.workspace = true"));
    assert!(!manifest.contains("[dev-dependencies]"));
    assert!(!manifest.contains("[build-dependencies]"));
    assert!(!manifest.contains("agos-testkit"));

    let dependencies = manifest
        .split("[dependencies]")
        .nth(1)
        .expect("agos-scheduler manifest must declare [dependencies]")
        .split('[')
        .next()
        .expect("dependencies section must terminate");
    let mut names = Vec::new();
    for line in dependencies.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let name = line.split(['=', ' ']).next().unwrap_or(line);
        names.push(name);
    }
    assert_eq!(names, vec!["agos-domain"]);
    for forbidden in [
        "agos-storage",
        "agos-protocol",
        "agos-model",
        "agos-kernel",
        "agos-server",
        "agos-testkit",
        "tokio",
        "rusqlite",
        "serde",
        "serde_json",
        "reqwest",
        "hyper",
    ] {
        assert!(
            !dependencies.contains(forbidden),
            "forbidden scheduler dependency: {forbidden}"
        );
    }
}

mod source_guard {
    /// INV-SCHED-1..5 architecture guard: source has no I/O, blocking locks,
    /// blocking channels, worker threads, real clock, sleep, or unsafe code.
    #[test]
    fn inv_sched_source_has_no_io_threads_sync_or_real_time_calls() {
        let sources = [
            include_str!("../src/lib.rs"),
            include_str!("../src/config.rs"),
            include_str!("../src/error.rs"),
            include_str!("../src/metrics.rs"),
            include_str!("../src/scheduler.rs"),
            include_str!("../src/types.rs"),
        ];
        let lib = include_str!("../src/lib.rs");
        assert!(lib.contains("#![forbid(unsafe_code)]"));
        assert!(lib.contains("Spec: docs/architecture/scheduler.md"));
        for (index, source) in sources.iter().enumerate() {
            assert!(
                source.contains("Spec: docs/architecture/"),
                "source module {index} must cite its canonical spec"
            );
            for forbidden in [
                "std::fs",
                "std::net",
                "std::thread",
                "thread::spawn",
                "std::sync",
                "Mutex",
                "RwLock",
                "mpsc",
                "std::time",
                "SystemTime",
                "Instant",
                "TcpStream",
                "UdpSocket",
                "rusqlite",
                "sqlx",
                "std::process",
                "Command::new",
                "sleep(",
                "tokio",
                "unsafe {",
                "unsafe fn",
            ] {
                assert!(
                    !source.contains(forbidden),
                    "forbidden token {forbidden} found in scheduler source module {index}"
                );
            }
        }
    }
}
