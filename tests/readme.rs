//! Keeps the markdown docs in step with the rustdoc docs they are built from:
//! README.md from the crate docs in src/lib.rs, and each docs/guide/NAME.md
//! from the module docs in src/guide/NAME.rs.
//!
//! The part of each markdown file between its `generated` markers is built
//! from the docs the way rustdoc reads them: `//!` lines, plus
//! `#![doc = include_str!("...")]` lines, which pull in a whole file (this is
//! how the README shows the kv-store example's code without a second copy of
//! it), and `#![cfg_attr(feature = "serde", doc = "...")]` lines, or with
//! `all(feature = "serde", feature = "tcp")`, read as with default features.
//! Hidden lines in Rust code blocks are dropped, as rustdoc does, and links to
//! guides, such as `[text](crate::guide::shutdown#heading)`, point to their
//! markdown. Any other link must be a URL or a `#heading` on the same page.
//!
//! This test fails when a markdown file is out of date. To regenerate them,
//! run:
//!
//! ```sh
//! UPDATE_README=1 cargo test --test readme
//! ```

use std::{
    fs,
    path::{Path, PathBuf},
};

/// The conditions on `cfg_attr` doc lines that hold with default features.
const DEFAULT_ON: [&str; 2] = [
    "feature = \"serde\"",
    "all(feature = \"serde\", feature = \"tcp\")",
];

const GUIDE_SOURCES: &str = "src/guide";
const GUIDE_PAGES: &str = "docs/guide";

/// A markdown file and the Rust file whose docs it shows, both relative to
/// the crate root.
struct Page {
    source: PathBuf,
    markdown: PathBuf,
}

#[test]
fn markdown_matches_rustdoc() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let update = std::env::var_os("UPDATE_README").is_some();
    let mut stale = Vec::new();
    for page in pages(root) {
        let path = root.join(&page.markdown);
        let markdown = read_text(&path);
        let (start, end) = markers(&page.source);
        let find = |marker: &str| {
            markdown
                .find(marker)
                .unwrap_or_else(|| panic!("{} has no `{marker}` line", page.markdown.display()))
        };
        let start = find(&start) + start.len();
        let end = find(&end);
        let docs = rustdoc_docs(&root.join(&page.source));
        let dir = page.markdown.parent().unwrap_or(Path::new(""));
        let expected = format!("\n\n{}\n\n", to_markdown(&docs, dir));

        if markdown[start..end] == expected {
            continue;
        }
        if update {
            let updated = format!("{}{expected}{}", &markdown[..start], &markdown[end..]);
            fs::write(&path, updated).unwrap();
        } else {
            stale.push(page.markdown.display().to_string());
        }
    }
    assert!(
        stale.is_empty(),
        "out of date with the docs they are built from: {}. \
         Regenerate them with: UPDATE_README=1 cargo test --test readme",
        stale.join(", ")
    );
}

/// README.md, then one page for each guide. Every guide must have its page,
/// and every page its guide.
fn pages(root: &Path) -> Vec<Page> {
    let mut pages = vec![Page {
        source: PathBuf::from("src/lib.rs"),
        markdown: PathBuf::from("README.md"),
    }];
    let mut guides = Vec::new();
    for entry in fs::read_dir(root.join(GUIDE_SOURCES)).unwrap() {
        let name = entry.unwrap().file_name().into_string().unwrap();
        if let Some(guide) = name.strip_suffix(".rs")
            && guide != "mod"
        {
            guides.push(guide.to_string());
        }
    }
    guides.sort();
    for guide in &guides {
        let markdown = Path::new(GUIDE_PAGES).join(format!("{guide}.md"));
        assert!(
            root.join(&markdown).exists(),
            "{GUIDE_SOURCES}/{guide}.rs has no page: create {} with a title and the \
             `generated` markers, then regenerate it",
            markdown.display()
        );
        pages.push(Page {
            source: Path::new(GUIDE_SOURCES).join(format!("{guide}.rs")),
            markdown,
        });
    }
    for entry in fs::read_dir(root.join(GUIDE_PAGES)).unwrap() {
        let name = entry.unwrap().file_name().into_string().unwrap();
        if let Some(guide) = name.strip_suffix(".md") {
            assert!(
                guides.iter().any(|g| g == guide),
                "{GUIDE_PAGES}/{name} has no guide in {GUIDE_SOURCES}"
            );
        }
    }
    pages
}

/// The lines that open and close the generated part of a page.
fn markers(source: &Path) -> (String, String) {
    let source = source.to_string_lossy().replace('\\', "/");
    (
        format!("<!-- generated from {source}: start -->"),
        format!("<!-- generated from {source}: end -->"),
    )
}

/// Reads a text file with LF line endings, whatever the checkout used.
fn read_text(path: &Path) -> String {
    fs::read_to_string(path)
        .unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()))
        .replace("\r\n", "\n")
}

/// The inner docs at the top of a Rust file, as rustdoc markdown.
fn rustdoc_docs(file: &Path) -> String {
    let text = read_text(file);
    let dir = file.parent().unwrap();
    let mut docs = String::new();
    for line in text.lines() {
        if let Some(text) = line.strip_prefix("//!") {
            docs.push_str(text.strip_prefix(' ').unwrap_or(text));
            docs.push('\n');
        } else if let Some(path) = line
            .strip_prefix("#![doc = include_str!(\"")
            .and_then(|rest| rest.strip_suffix("\")]"))
        {
            // Like `include_str!`, the path is relative to the including file.
            let included = read_text(&dir.join(path));
            docs.push_str(&included);
            if !included.ends_with('\n') {
                docs.push('\n');
            }
        } else if let Some(rest) = line.strip_prefix("#![cfg_attr(") {
            // The markdown shows the docs as built with default features.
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
                panic!("unexpected line in the docs of {}: {line}", file.display());
            }
        } else {
            // The docs end at the first line that is none of these.
            break;
        }
    }
    docs.trim_end().to_string()
}

/// Turns rustdoc markdown into markdown for a file in `dir`: Rust code blocks
/// lose their hidden lines and rustdoc attributes such as `no_run`, and links
/// to guides point to their pages.
fn to_markdown(docs: &str, dir: &Path) -> String {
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
        if !in_code {
            out.push(rewrite_links(line, dir));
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

/// Rewrites the target of each `[text](target)` link on a line of prose.
fn rewrite_links(line: &str, dir: &Path) -> String {
    let mut out = String::new();
    let mut rest = line;
    while let Some(at) = rest.find("](") {
        let (before, after) = rest.split_at(at + 2);
        out.push_str(before);
        let end = after
            .find(')')
            .unwrap_or_else(|| panic!("a link target must end on its line: {line}"));
        out.push_str(&link_target(&after[..end], dir));
        rest = &after[end..];
    }
    out.push_str(rest);
    out
}

/// A link target as it must be written in markdown in `dir`.
fn link_target(target: &str, dir: &Path) -> String {
    if target.contains("://") || target.starts_with('#') {
        return target.to_string();
    }
    let (path, heading) = match target.split_once('#') {
        Some((path, heading)) => (path, Some(heading)),
        None => (target, None),
    };
    let Some(guide) = path.strip_prefix("crate::guide::") else {
        panic!(
            "the link to `{target}` works only on docs.rs: link to a guide, \
             as `crate::guide::NAME`, or to a URL"
        );
    };
    let page = Path::new(GUIDE_PAGES).join(format!("{guide}.md"));
    let mut link = relative(&page, dir);
    if let Some(heading) = heading {
        link.push('#');
        link.push_str(heading);
    }
    link
}

/// The path to `file` from `dir`, both relative to the crate root, with `/`
/// between its parts.
fn relative(file: &Path, dir: &Path) -> String {
    let common = file
        .components()
        .zip(dir.components())
        .take_while(|(a, b)| a == b)
        .count();
    let ups = dir.components().count() - common;
    std::iter::repeat_n("..".to_string(), ups)
        .chain(
            file.components()
                .skip(common)
                .map(|part| part.as_os_str().to_string_lossy().into_owned()),
        )
        .collect::<Vec<_>>()
        .join("/")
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
