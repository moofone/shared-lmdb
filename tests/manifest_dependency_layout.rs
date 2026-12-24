// Guard for the manifest table layout that broke locked Linux release builds.
//
// Upstream #17 added a `[target.'cfg(target_os = "macos")'.dependencies]`
// section directly above the optional dependency list without re-opening a
// plain table afterwards. TOML keeps every following entry inside that target
// table, so cross-platform dependencies silently became macOS-only while
// feature-gated modules still compiled on every platform.
//
// Additionally, `proptest` must stay in `[dev-dependencies]` rather than
// `[dependencies]` so downstream crates enabling `migrations-test` do not drag
// `proptest` into production dependency graphs, and `heed` versions in plain
// `[dependencies]` and `[target.'cfg(target_os = "macos")'.dependencies]` must
// stay synchronized.

use std::collections::BTreeMap;

const MANIFEST: &str = include_str!("../Cargo.toml");

fn parse_sections() -> BTreeMap<String, Vec<&'static str>> {
    let mut sections: BTreeMap<String, Vec<&'static str>> = BTreeMap::new();
    let mut current = String::new();
    for raw_line in MANIFEST.lines() {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if trimmed.starts_with('[') && trimmed.ends_with(']') {
            current = trimmed[1..trimmed.len() - 1].trim().to_string();
            sections.entry(current.clone()).or_default();
        } else {
            sections.entry(current.clone()).or_default().push(trimmed);
        }
    }
    sections
}

fn has_dep_key(entries: &[&str], dep_name: &str) -> bool {
    entries.iter().any(|line| {
        line.split_once('=')
            .map(|(k, _)| k.trim() == dep_name)
            .unwrap_or(false)
    })
}

fn find_dep_line<'a>(entries: &[&'a str], dep_name: &str) -> Option<&'a str> {
    entries.iter().copied().find(|line| {
        line.split_once('=')
            .map(|(k, _)| k.trim() == dep_name)
            .unwrap_or(false)
    })
}

fn dep_key_name(line: &str) -> Option<&str> {
    line.split_once('=').map(|(k, _)| k.trim())
}

fn extract_heed_version<'a>(entries: &[&'a str]) -> Option<&'a str> {
    entries.iter().find_map(|line| {
        let (k, v) = line.split_once('=')?;
        if k.trim() != "heed" {
            return None;
        }
        let after_ver = v.split("version").nth(1)?;
        let first_quote = after_ver.find('"')?;
        let rest = &after_ver[first_quote + 1..];
        let end_quote = rest.find('"')?;
        Some(&rest[..end_quote])
    })
}

#[test]
fn dependencies_and_dev_dependencies_stay_outside_platform_tables() {
    let sections = parse_sections();
    let deps = sections
        .get("dependencies")
        .expect("[dependencies] table must exist");
    let dev_deps = sections
        .get("dev-dependencies")
        .expect("[dev-dependencies] table must exist");

    for required in ["heed", "thiserror", "blake3", "tokio-postgres", "tokio"] {
        assert!(
            has_dep_key(deps, required),
            "`{required}` must be declared in plain `[dependencies]`"
        );
    }

    assert!(
        !has_dep_key(deps, "proptest"),
        "`proptest` must not leak into normal `[dependencies]`"
    );
    for dev_required in ["tempfile", "proptest"] {
        assert!(
            has_dep_key(dev_deps, dev_required),
            "`{dev_required}` must be declared in `[dev-dependencies]`"
        );
    }

    for (section, entries) in &sections {
        if section.starts_with("target.") {
            for forbidden in ["blake3", "tokio-postgres", "tokio", "proptest", "tempfile"] {
                assert!(
                    !has_dep_key(entries, forbidden),
                    "`{forbidden}` leaked into platform table `[{section}]`"
                );
            }
        }
    }
}

#[test]
fn macos_posix_sem_heed_override_stays_target_scoped_and_version_matched() {
    let sections = parse_sections();
    let deps = sections
        .get("dependencies")
        .expect("[dependencies] table must exist");
    let macos_deps = sections
        .get("target.'cfg(target_os = \"macos\")'.dependencies")
        .expect("macOS target dependencies table must exist");

    assert!(
        macos_deps
            .iter()
            .any(|line| line.contains("features = [\"posix-sem\"]")),
        "the macOS-only posix-sem heed override disappeared"
    );

    let base_ver = extract_heed_version(deps).expect("base heed version");
    let macos_ver = extract_heed_version(macos_deps).expect("macOS heed version");
    assert_eq!(
        base_ver, macos_ver,
        "heed version mismatch between [dependencies] and macOS target table"
    );
}

#[test]
fn removed_binary_keys_feature_stays_absent() {
    let sections = parse_sections();
    let features = sections
        .get("features")
        .expect("[features] table must exist");
    assert!(
        !has_dep_key(features, "binary-keys"),
        "`binary-keys` feature must stay removed; KeyEncoding is runtime-only"
    );
}

#[test]
fn postgres_sync_dependencies_stay_optional() {
    let sections = parse_sections();
    let deps = sections
        .get("dependencies")
        .expect("[dependencies] table must exist");

    for optional_dep in ["tokio-postgres", "tokio"] {
        let line = find_dep_line(deps, optional_dep)
            .unwrap_or_else(|| panic!("`{optional_dep}` missing from [dependencies]"));
        assert!(
            line.contains("optional = true"),
            "`{optional_dep}` must remain `optional = true` in [dependencies]: {line}"
        );
    }
}

#[test]
fn unix_target_dependencies_only_contain_approved_crates() {
    let sections = parse_sections();
    let unix_deps = sections
        .get("target.'cfg(unix)'.dependencies")
        .expect("Unix target dependencies table must exist");
    let approved = ["libc"];
    for line in unix_deps {
        let key = dep_key_name(line)
            .unwrap_or_else(|| panic!("unexpected entry in Unix target dependencies: {line}"));
        assert!(
            approved.contains(&key),
            "unapproved dependency `{key}` in [target.'cfg(unix)'.dependencies]"
        );
    }
}
