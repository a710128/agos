//! Architecture boundary guards for the pure-policy scheduler crate.
//!
//! Spec: docs/architecture/scheduler.md, docs/architecture/repository.md

use std::collections::BTreeSet;

const DEPENDENCY_KINDS: [&str; 3] = ["dependencies", "dev-dependencies", "build-dependencies"];

fn strip_toml_comment(line: &str) -> &str {
    let chars: Vec<(usize, char)> = line.char_indices().collect();
    let mut in_basic = false;
    let mut in_literal = false;
    let mut escape = false;
    for &(byte_index, ch) in &chars {
        if in_basic {
            if escape {
                escape = false;
            } else if ch == '\\' {
                escape = true;
            } else if ch == '"' {
                in_basic = false;
            }
        } else if in_literal {
            if ch == '\'' {
                in_literal = false;
            }
        } else if ch == '"' {
            in_basic = true;
        } else if ch == '\'' {
            in_literal = true;
        } else if ch == '#' {
            return &line[..byte_index];
        }
    }
    line
}

fn unquote_toml_key(segment: &str) -> Result<String, String> {
    let segment = segment.trim();
    if segment.is_empty() {
        return Err("empty TOML key segment".to_owned());
    }
    let chars: Vec<char> = segment.chars().collect();
    if chars.len() >= 2 && chars[0] == '"' && chars[chars.len() - 1] == '"' {
        let inner: String = chars[1..chars.len() - 1].iter().collect();
        return unescape_basic_string(&inner);
    }
    if chars.len() >= 2 && chars[0] == '\'' && chars[chars.len() - 1] == '\'' {
        return Ok(chars[1..chars.len() - 1].iter().collect());
    }
    Ok(segment.to_owned())
}

fn unescape_basic_string(value: &str) -> Result<String, String> {
    let mut out = String::new();
    let mut chars = value.chars();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            out.push(ch);
            continue;
        }
        let Some(next) = chars.next() else {
            return Err("dangling escape in TOML basic string".to_owned());
        };
        match next {
            '"' => out.push('"'),
            '\\' => out.push('\\'),
            'n' => out.push('\n'),
            't' => out.push('\t'),
            other => out.push(other),
        }
    }
    Ok(out)
}

fn split_toml_key_path(key: &str) -> Result<Vec<String>, String> {
    let mut segments = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;
    let mut escape = false;
    for ch in key.chars() {
        if let Some(q) = quote {
            current.push(ch);
            if escape {
                escape = false;
            } else if ch == '\\' && q == '"' {
                escape = true;
            } else if ch == q {
                quote = None;
            }
        } else if ch == '"' || ch == '\'' {
            quote = Some(ch);
            current.push(ch);
        } else if ch == '.' {
            segments.push(unquote_toml_key(&current)?);
            current.clear();
        } else {
            current.push(ch);
        }
    }
    if quote.is_some() {
        return Err(format!("unterminated quoted key in TOML path: {key}"));
    }
    segments.push(unquote_toml_key(&current)?);
    Ok(segments)
}

fn dependency_table_info(path: &[String]) -> Option<(String, Option<String>)> {
    if let Some(kind) = path.first()
        && DEPENDENCY_KINDS.contains(&kind.as_str())
    {
        return Some((kind.clone(), path.get(1).cloned()));
    }
    if path.len() >= 3 && path[0] == "target" && DEPENDENCY_KINDS.contains(&path[2].as_str()) {
        let kind = format!("target.{}.{}", path[1], path[2]);
        return Some((kind, path.get(3).cloned()));
    }
    None
}

fn split_toml_assignment(line: &str) -> Option<(&str, &str)> {
    let mut in_basic = false;
    let mut in_literal = false;
    let mut escape = false;
    for (byte_index, ch) in line.char_indices() {
        if in_basic {
            if escape {
                escape = false;
            } else if ch == '\\' {
                escape = true;
            } else if ch == '"' {
                in_basic = false;
            }
        } else if in_literal {
            if ch == '\'' {
                in_literal = false;
            }
        } else {
            match ch {
                '"' => in_basic = true,
                '\'' => in_literal = true,
                '=' => return Some((&line[..byte_index], &line[byte_index + 1..])),
                _ => {}
            }
        }
    }
    None
}

fn split_top_level_items(inner: &str) -> Result<Vec<String>, String> {
    let mut items = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;
    let mut escape = false;
    let mut braces = 0_usize;
    let mut brackets = 0_usize;
    for ch in inner.chars() {
        if let Some(q) = quote {
            current.push(ch);
            if escape {
                escape = false;
            } else if ch == '\\' && q == '"' {
                escape = true;
            } else if ch == q {
                quote = None;
            }
            continue;
        }
        match ch {
            '"' | '\'' => {
                quote = Some(ch);
                current.push(ch);
            }
            '{' => {
                braces += 1;
                current.push(ch);
            }
            '}' => {
                if braces == 0 {
                    return Err("unbalanced closing brace in inline table".to_owned());
                }
                braces -= 1;
                current.push(ch);
            }
            '[' => {
                brackets += 1;
                current.push(ch);
            }
            ']' => {
                if brackets == 0 {
                    return Err("unbalanced closing bracket in inline table".to_owned());
                }
                brackets -= 1;
                current.push(ch);
            }
            ',' if braces == 0 && brackets == 0 => {
                items.push(current.clone());
                current.clear();
            }
            _ => current.push(ch),
        }
    }
    if quote.is_some() || braces != 0 || brackets != 0 {
        return Err("unterminated inline table item".to_owned());
    }
    if !current.trim().is_empty() {
        items.push(current);
    }
    Ok(items)
}

fn parse_inline_dependency_names(value: &str) -> Result<Vec<String>, String> {
    let value = value.trim();
    let chars: Vec<char> = value.chars().collect();
    if chars.first() != Some(&'{') {
        return Err("dependency table assignment must use an inline table".to_owned());
    }
    let mut quote: Option<char> = None;
    let mut escape = false;
    let mut depth = 0_usize;
    let mut end_index = None;
    for (index, ch) in chars.iter().copied().enumerate() {
        if let Some(q) = quote {
            if escape {
                escape = false;
            } else if ch == '\\' && q == '"' {
                escape = true;
            } else if ch == q {
                quote = None;
            }
            continue;
        }
        match ch {
            '"' | '\'' => quote = Some(ch),
            '{' => depth += 1,
            '}' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    end_index = Some(index);
                    break;
                }
            }
            _ => {}
        }
    }
    let Some(end_index) = end_index else {
        return Err("unterminated dependency inline table".to_owned());
    };
    if !chars[end_index + 1..].iter().all(|ch| ch.is_whitespace()) {
        return Err("trailing content after dependency inline table".to_owned());
    }
    let inner: String = chars[1..end_index].iter().collect();
    let mut names = Vec::new();
    for item in split_top_level_items(&inner)? {
        let item = item.trim();
        if item.is_empty() {
            continue;
        }
        let Some((key_part, _value_part)) = split_toml_assignment(item) else {
            return Err(format!("inline dependency table item missing '=': {item}"));
        };
        let key_segments = split_toml_key_path(key_part.trim())?;
        if let Some(name) = key_segments.first() {
            names.push(name.clone());
        }
    }
    Ok(names)
}

fn parse_manifest_dependencies(manifest: &str) -> Result<Vec<(String, String)>, String> {
    let mut entries: BTreeSet<(String, String)> = BTreeSet::new();
    let mut table_path: Vec<String> = Vec::new();
    for (line_index, raw_line) in manifest.lines().enumerate() {
        let line = strip_toml_comment(raw_line).trim();
        if line.is_empty() {
            continue;
        }
        if line.starts_with('[') {
            let (is_array, rest) = if let Some(rest) = line.strip_prefix("[[") {
                (true, rest)
            } else if let Some(rest) = line.strip_prefix('[') {
                (false, rest)
            } else {
                unreachable!()
            };
            let closing = if is_array { "]]" } else { "]" };
            let Some(end) = find_header_end(rest, closing) else {
                return Err(format!(
                    "line {}: malformed TOML table header",
                    line_index + 1
                ));
            };
            let inner = &rest[..end];
            table_path = split_toml_key_path(inner)
                .map_err(|error| format!("line {}: {error}", line_index + 1))?;
            if !is_array && let Some((kind, Some(name))) = dependency_table_info(&table_path) {
                entries.insert((kind, name));
            }
            continue;
        }
        let Some((key_part, value_part)) = split_toml_assignment(line) else {
            if dependency_table_info(&table_path).is_some() {
                return Err(format!(
                    "line {}: expected key = value under dependency table",
                    line_index + 1
                ));
            }
            continue;
        };
        let key_segments = split_toml_key_path(key_part.trim())
            .map_err(|error| format!("line {}: {error}", line_index + 1))?;
        let mut full_path = table_path.clone();
        full_path.extend(key_segments);
        if let Some((kind, name)) = dependency_table_info(&full_path) {
            match name {
                Some(name) => {
                    entries.insert((kind, name));
                }
                None => {
                    let names = parse_inline_dependency_names(value_part)
                        .map_err(|error| format!("line {}: {error}", line_index + 1))?;
                    for name in names {
                        entries.insert((kind.clone(), name));
                    }
                }
            }
        }
    }
    Ok(entries.into_iter().collect())
}

fn find_header_end(rest: &str, closing: &str) -> Option<usize> {
    let mut quote: Option<char> = None;
    let mut escape = false;
    let chars: Vec<char> = rest.chars().collect();
    let close_chars: Vec<char> = closing.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        let ch = chars[i];
        if let Some(q) = quote {
            if escape {
                escape = false;
            } else if ch == '\\' && q == '"' {
                escape = true;
            } else if ch == q {
                quote = None;
            }
        } else if ch == '"' || ch == '\'' {
            quote = Some(ch);
        } else if chars[i..].starts_with(&close_chars) {
            let byte_index: usize = chars[..i].iter().map(|c| c.len_utf8()).sum();
            return Some(byte_index);
        }
        i += 1;
    }
    None
}

fn validate_scheduler_manifest(manifest: &str) -> Result<(), String> {
    let entries = parse_manifest_dependencies(manifest)?;
    let expected = vec![("dependencies".to_owned(), "agos-domain".to_owned())];
    if entries == expected {
        Ok(())
    } else {
        Err(format!(
            "agos-scheduler may depend only on agos-domain in [dependencies]; found {entries:?}"
        ))
    }
}

/// INV-SCHED-1, INV-SCHED-2, INV-SCHED-3, INV-SCHED-4, INV-SCHED-5 boundary:
/// agos-scheduler is a pure policy library depending only on agos-domain + std:
/// every dependency table form (plain, subtable, dev, build, target-specific,
/// dotted/quoted keys) is parsed and must not introduce any other dependency.
/// INV-REPO-5: internal workspace crate is not publishable.
/// INV-REPO-8: no agos-testkit in dependencies/build-dependencies (none at all).
#[test]
fn inv_sched_boundary_manifest_only_depends_on_agos_domain_and_std() {
    let manifest = include_str!("../Cargo.toml");
    assert!(manifest.contains("name = \"agos-scheduler\""));
    assert!(manifest.contains("publish.workspace = true"));
    assert!(manifest.contains("version.workspace = true"));
    assert!(manifest.contains("edition.workspace = true"));
    assert!(manifest.contains("rust-version.workspace = true"));
    assert!(manifest.contains("license.workspace = true"));
    assert!(manifest.contains("[lints]"));
    assert!(manifest.contains("workspace = true"));
    assert!(
        validate_scheduler_manifest(manifest).is_ok(),
        "{}",
        validate_scheduler_manifest(manifest).unwrap_err()
    );
    assert_eq!(
        parse_manifest_dependencies(manifest).unwrap(),
        vec![("dependencies".to_owned(), "agos-domain".to_owned())]
    );
}

#[test]
fn dependency_toml_parser_covers_all_supported_dependency_forms() {
    let valid = r#"
[package]
name = "sample"
version.workspace = true

[dependencies]
agos-domain = { path = "../agos-domain" }

[lints]
workspace = true
"#;
    assert_eq!(
        parse_manifest_dependencies(valid).unwrap(),
        vec![("dependencies".to_owned(), "agos-domain".to_owned())]
    );
    assert!(validate_scheduler_manifest(valid).is_ok());

    // Dependency subtable form for the same single allowed dependency.
    let valid_subtable = r#"
[package]
name = "sample"

[dependencies.agos-domain]
path = "../agos-domain"
"#;
    assert_eq!(
        parse_manifest_dependencies(valid_subtable).unwrap(),
        vec![("dependencies".to_owned(), "agos-domain".to_owned())]
    );
    assert!(validate_scheduler_manifest(valid_subtable).is_ok());

    for (label, table) in [
        (
            "dev dependencies table",
            "[dev-dependencies]\nextra = \"1\"",
        ),
        (
            "build dependencies table",
            "[build-dependencies]\nextra = \"1\"",
        ),
        (
            "dependencies subtable",
            "[dependencies.extra]\npath = \"../extra\"",
        ),
        (
            "dev-dependencies subtable",
            "[dev-dependencies.extra]\npath = \"../extra\"",
        ),
        (
            "build-dependencies subtable",
            "[build-dependencies.extra]\npath = \"../extra\"",
        ),
        (
            "target dependencies table",
            "[target.'cfg(unix)'.dependencies]\nextra = \"1\"",
        ),
        (
            "target dev-dependencies table",
            "[target.\"cfg(windows)\".dev-dependencies]\nextra = \"1\"",
        ),
        (
            "target build-dependencies table",
            "[target.x86_64-unknown-linux-gnu.build-dependencies]\nextra = \"1\"",
        ),
        (
            "target quoted cfg with dotted value",
            "[target.'cfg(target_os = \"macos\")'.dependencies]\nextra = \"1\"",
        ),
        (
            "target dependency subtable",
            "[target.'cfg(unix)'.dependencies.extra]\npath = \"../extra\"",
        ),
        (
            "dotted dependency key",
            "[dependencies]\nserde.version = \"1\"",
        ),
        (
            "quoted dependency key",
            "[dependencies]\n\"extra-dep\" = \"1\"",
        ),
        (
            "dev dependency in dotted key form",
            "[dev-dependencies]\nserde.version = \"1\"",
        ),
        (
            "commented forbidden table header",
            "[target.'cfg(unix)'.dependencies] # trailing comment\nextra = \"1\"",
        ),
    ] {
        let mut manifest = valid.to_owned();
        manifest.push('\n');
        manifest.push_str(table);
        assert!(
            validate_scheduler_manifest(&manifest).is_err(),
            "{label} must be rejected"
        );
        assert!(
            parse_manifest_dependencies(&manifest)
                .unwrap()
                .iter()
                .any(|(_, name)| name == "extra" || name == "serde" || name == "extra-dep"),
            "{label} must be detected by the parser"
        );
    }

    // Root-level dotted keys and root-level inline dependency tables.
    let valid_root_dotted = "dependencies.agos-domain.path = \"../agos-domain\"\n";
    assert_eq!(
        parse_manifest_dependencies(valid_root_dotted).unwrap(),
        vec![("dependencies".to_owned(), "agos-domain".to_owned())]
    );
    assert!(validate_scheduler_manifest(valid_root_dotted).is_ok());
    let valid_root_inline = "dependencies = { agos-domain = { path = \"../agos-domain\" } }\n";
    assert_eq!(
        parse_manifest_dependencies(valid_root_inline).unwrap(),
        vec![("dependencies".to_owned(), "agos-domain".to_owned())]
    );
    assert!(validate_scheduler_manifest(valid_root_inline).is_ok());

    for (label, manifest, expected_names) in [
        (
            "root dotted dependency key",
            "dependencies.extra = \"1\"\n",
            vec!["extra"],
        ),
        (
            "root dotted dev-dependency key",
            "dev-dependencies.extra = \"1\"\n",
            vec!["extra"],
        ),
        (
            "root dotted target dependency key",
            "target.'cfg(unix)'.dependencies.extra = \"1\"\n",
            vec!["extra"],
        ),
        (
            "target table dotted dependency key",
            "[target.'cfg(unix)']\ndependencies.extra = \"1\"\n",
            vec!["extra"],
        ),
        (
            "target table dotted dev-dependency key",
            "[target.\"cfg(windows)\"]\ndev-dependencies.extra = \"1\"\n",
            vec!["extra"],
        ),
        (
            "root inline dependencies table",
            "dependencies = { extra = \"1\", other = { path = \"../other\" } }\n",
            vec!["extra", "other"],
        ),
        (
            "root inline dev-dependencies table",
            "dev-dependencies = { extra = \"1\" }\n",
            vec!["extra"],
        ),
        (
            "target table inline dependencies table",
            "[target.'cfg(unix)']\ndependencies = { extra = \"1\" }\n",
            vec!["extra"],
        ),
        (
            "root inline quoted and dotted keys",
            "dependencies = { \"extra-dep\" = \"1\", other.version = \"1\" }\n",
            vec!["extra-dep", "other"],
        ),
    ] {
        let entries = parse_manifest_dependencies(manifest).unwrap();
        for name in expected_names {
            assert!(
                entries.iter().any(|(_, detected)| detected == name),
                "{label} must detect dependency {name}"
            );
        }
        assert!(
            validate_scheduler_manifest(manifest).is_err(),
            "{label} must be rejected"
        );
    }
}

fn strip_comments_and_strings(source: &str) -> String {
    let chars: Vec<char> = source.chars().collect();
    let mut out = String::new();
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '/' && i + 1 < chars.len() && chars[i + 1] == '/' {
            i += 2;
            while i < chars.len() && chars[i] != '\n' {
                i += 1;
            }
            out.push(' ');
        } else if chars[i] == '/' && i + 1 < chars.len() && chars[i + 1] == '*' {
            i += 2;
            let mut depth = 1_usize;
            while i < chars.len() && depth > 0 {
                if chars[i] == '/' && i + 1 < chars.len() && chars[i + 1] == '*' {
                    depth += 1;
                    i += 2;
                } else if chars[i] == '*' && i + 1 < chars.len() && chars[i + 1] == '/' {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            out.push(' ');
        } else if chars[i] == '"' {
            i += 1;
            while i < chars.len() {
                if chars[i] == '\\' {
                    i += 2;
                } else if chars[i] == '"' {
                    i += 1;
                    break;
                } else {
                    i += 1;
                }
            }
            out.push_str("\"\"");
        } else if chars[i] == 'r'
            && i + 1 < chars.len()
            && (chars[i + 1] == '#' || chars[i + 1] == '"')
        {
            let mut j = i + 1;
            let mut hashes = 0_usize;
            while j < chars.len() && chars[j] == '#' {
                hashes += 1;
                j += 1;
            }
            if j < chars.len() && chars[j] == '"' {
                j += 1;
                'raw: while j < chars.len() {
                    if chars[j] == '"' {
                        let mut seen = 0_usize;
                        while seen < hashes
                            && j + 1 + seen < chars.len()
                            && chars[j + 1 + seen] == '#'
                        {
                            seen += 1;
                        }
                        if seen == hashes {
                            j += 1 + hashes;
                            break 'raw;
                        }
                    }
                    j += 1;
                }
                i = j;
                out.push_str("\"\"");
            } else {
                out.push(chars[i]);
                i += 1;
            }
        } else if chars[i] == '\''
            && i + 2 < chars.len()
            && (chars[i + 2] == '\''
                || (chars[i + 1] == '\\' && i + 3 < chars.len() && chars[i + 3] == '\''))
        {
            i += if chars[i + 1] == '\\' { 4 } else { 3 };
            out.push_str("''");
        } else {
            out.push(chars[i]);
            i += 1;
        }
    }
    out
}

const FORBIDDEN_SOURCE_TOKENS: &[&str] = &[
    "std::io",
    "std::fs",
    "std::net",
    "std::process",
    "std::thread",
    "std::time",
    "std::env",
    "std::path",
    "std::os",
    "std::sync",
    "fs::",
    "net::",
    "io::",
    "process::",
    "thread::",
    "time::",
    "env::",
    "path::",
    "os::",
    "fs as",
    "net as",
    "io as",
    "process as",
    "thread as",
    "time as",
    "env as",
    "path as",
    "os as",
    "File::",
    "OpenOptions",
    "Command::new",
    "TcpStream",
    "UdpSocket",
    "SystemTime",
    "Instant",
    "sleep(",
    "Mutex",
    "RwLock",
    "mpsc",
    "unsafe {",
    "unsafe fn",
    "unsafe impl",
    "unsafe extern",
];

fn validate_source(path: &str, source: &str) -> Result<(), String> {
    let code = strip_comments_and_strings(source);
    for token in FORBIDDEN_SOURCE_TOKENS {
        if code.contains(token) {
            return Err(format!(
                "{path}: forbidden I/O, thread, time, sync, or unsafe token: {token}"
            ));
        }
    }
    Ok(())
}

mod source_guard {
    use super::validate_source;

    /// INV-SCHED-1..5 architecture guard: src and tests have no I/O, blocking
    /// locks/channels, threads, real clock, environment/path access, sleep, or
    /// unsafe code after stripping comments and string literals.
    #[test]
    fn inv_sched_source_and_tests_have_no_io_threads_sync_or_real_time_calls() {
        let sources = [
            ("src/lib.rs", include_str!("../src/lib.rs")),
            ("src/api.rs", include_str!("../src/api.rs")),
            ("src/config.rs", include_str!("../src/config.rs")),
            ("src/error.rs", include_str!("../src/error.rs")),
            ("src/metrics.rs", include_str!("../src/metrics.rs")),
            ("src/scheduler.rs", include_str!("../src/scheduler.rs")),
            ("src/types.rs", include_str!("../src/types.rs")),
            ("tests/common/mod.rs", include_str!("common/mod.rs")),
            ("tests/scheduler.rs", include_str!("scheduler.rs")),
            ("tests/manifest.rs", include_str!("manifest.rs")),
        ];
        let lib = include_str!("../src/lib.rs");
        assert!(lib.contains("#![forbid(unsafe_code)]"));
        assert!(lib.contains("Spec: docs/architecture/scheduler.md"));
        for (path, source) in sources {
            assert!(
                source.contains("Spec: docs/architecture/"),
                "{path} must cite its canonical spec"
            );
            assert!(
                validate_source(path, source).is_ok(),
                "{}",
                validate_source(path, source).unwrap_err()
            );
        }
    }

    #[test]
    fn source_guard_detects_forbidden_paths_aliases_and_time_apis() {
        let allowed = "use std::collections::BTreeMap;\n// std::fs::File\nconst S: &str = \"std::thread::sleep\";\nfn ok() -> std::fmt::Result { Ok(()) }";
        assert!(validate_source("allowed.rs", allowed).is_ok());
        for bad in [
            "use std::fs::File;",
            "use std::io::Read;",
            "use std::net::TcpStream;",
            "use std::process::Command;",
            "use std::thread; fn f() { thread::spawn(|| {}); }",
            "fn f() { std::thread::sleep(std::time::Duration::from_millis(1)); }",
            "fn f() { let _ = std::env::var(\"X\"); }",
            "fn f() { let _ = std::path::PathBuf::new(); }",
            "fn f() { let _ = std::time::Instant::now(); }",
            "use std::sync::Mutex;",
            "use std as s; fn f() { let _ = s::fs::read(\"x\"); }",
            "use std::{fs as f}; fn f() { let _ = f::read(\"x\"); }",
            "use std::thread as t; fn f() { t::sleep(std::time::Duration::ZERO); }",
            "unsafe fn bad() {}",
        ] {
            assert!(
                validate_source("bad.rs", bad).is_err(),
                "source guard must reject: {bad}"
            );
        }
    }
}
