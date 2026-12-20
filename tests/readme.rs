//! Keeps README.md in step with the crate docs in src/lib.rs.
//!
//! The part of README.md between the `generated` markers is built from the
//! crate docs, the way rustdoc reads them: `//!` lines, plus
//! `#![doc = include_str!("...")]` lines, which pull in a whole file (this is
//! how the README shows the kv-store example's code without a second copy of
//! it), and `#![cfg_attr(feature = "serde", doc = "...")]` lines, or with
//! `all(feature = "serde", feature = "tcp")`, read as with default features.
//! Hidden lines in Rust code blocks are dropped, as rustdoc does.
//!
//! This test fails when README.md is out of date. To regenerate it, run:
//!
//! ```sh
//! UPDATE_README=1 cargo test --test readme
//! ```

use std::{fs, path::Path};

/// The conditions on `cfg_attr` doc lines that hold with default features.
const DEFAULT_ON: [&str; 2] = [
    "feature = \"serde\"",
    "all(feature = \"serde\", feature = \"tcp\")",
];

const START: &str = "<!-- generated from src/lib.rs: start -->";
const END: &str = "<!-- generated from src/lib.rs: end -->";

#[test]
fn readme_matches_crate_docs() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let readme_path = root.join("README.md");
    let readme = read_text(&readme_path);

    let start = readme.find(START).expect("README.md has no start marker") + START.len();
    let end = readme.find(END).expect("README.md has no end marker");
    let expected = format!("\n\n{}\n\n", to_markdown(&crate_docs(&root.join("src"))));

    if readme[start..end] == expected {
        return;
    }
    if std::env::var_os("UPDATE_README").is_some() {
        let updated = format!("{}{expected}{}", &readme[..start], &readme[end..]);
        fs::write(&readme_path, updated).unwrap();
        return;
    }
    panic!(
        "README.md is out of date with the crate docs in src/lib.rs. \
         Regenerate it with: UPDATE_README=1 cargo test --test readme"
    );
}

/// Reads a text file with LF line endings, whatever the checkout used.
fn read_text(path: &Path) -> String {
    fs::read_to_string(path)
        .unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()))
        .replace("\r\n", "\n")
}

/// The crate-level docs at the top of `src/lib.rs`, as markdown.
fn crate_docs(src: &Path) -> String {
    let lib = read_text(&src.join("lib.rs"));
    let mut docs = String::new();
    for line in lib.lines() {
        if let Some(text) = line.strip_prefix("//!") {
            docs.push_str(text.strip_prefix(' ').unwrap_or(text));
            docs.push('\n');
        } else if let Some(path) = line
            .strip_prefix("#![doc = include_str!(\"")
            .and_then(|rest| rest.strip_suffix("\")]"))
        {
            // Like `include_str!`, the path is relative to src/lib.rs.
            let included = read_text(&src.join(path));
            docs.push_str(&included);
            if !included.ends_with('\n') {
                docs.push('\n');
            }
        } else if let Some(rest) = line.strip_prefix("#![cfg_attr(") {
            // The README shows the docs as built with default features.
            let shown = DEFAULT_ON.iter().find_map(|on| {
                rest.strip_prefix(*on)?
                    .strip_prefix(", doc = \"")?
                    .strip_suffix("\")]")
            });
            let hidden = DEFAULT_ON
                .iter()
                .any(|on| rest.starts_with(&format!("not({on}), doc = ")));
            if let Some(text) = shown {
                docs.push_str(text);
                docs.push('\n');
            } else if !hidden {
                panic!("unexpected line in the crate docs of src/lib.rs: {line}");
            }
        } else {
            // The crate docs end at the first line that is none of these.
            break;
        }
    }
    docs.trim_end().to_string()
}

/// Turns rustdoc markdown into README markdown: Rust code blocks lose their
/// hidden lines and rustdoc attributes such as `no_run`.
fn to_markdown(docs: &str) -> String {
    let mut out = Vec::new();
    let mut in_code = false;
    let mut in_rust = false;
    for line in docs.lines() {
        if let Some(info) = line.trim_start().strip_prefix("```") {
            if in_code {
                in_code = false;
                in_rust = false;
                out.push(line.to_string());
            } else {
                in_code = true;
                in_rust = is_rust(info);
                out.push(if in_rust {
                    "```rust".to_string()
                } else {
                    line.to_string()
                });
            }
            continue;
        }
        if in_rust {
            let trimmed = line.trim_start();
            if trimmed == "#" || trimmed.starts_with("# ") {
                continue;
            }
            if let Some(rest) = trimmed.strip_prefix("##") {
                // `##` escapes a line that really starts with `#`.
                let indent = &line[..line.len() - trimmed.len()];
                out.push(format!("{indent}#{rest}"));
                continue;
            }
        }
        out.push(line.to_string());
    }
    out.join("\n")
}

/// Whether rustdoc treats a code block with this info string as Rust: no
/// language, `rust`, or only rustdoc's own attributes.
fn is_rust(info: &str) -> bool {
    const ATTRIBUTES: &[&str] = &[
        "ignore",
        "no_run",
        "should_panic",
        "compile_fail",
        "edition2015",
        "edition2018",
        "edition2021",
        "edition2024",
    ];
    info.split(',')
        .map(str::trim)
        .filter(|token| !token.is_empty())
        .all(|token| token == "rust" || ATTRIBUTES.contains(&token))
}
