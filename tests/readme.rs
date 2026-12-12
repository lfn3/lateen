// Keeps README.md in step with the crate docs in src/lib.rs.
//
// The crate docs are the source: their examples run as doctests, and their
// text, with rustdoc's hidden `# ` lines removed, is the body of the README
// between the two markers below. Set UPDATE_README=1 when running this test to
// rewrite the README from the docs instead of failing.

use std::path::Path;

const START: &str = "<!-- Generated from the crate docs in src/lib.rs: edit them there. -->";
const END: &str = "<!-- End of generated section. -->";

/// The `//!` docs at the top of a source file, without their prefix.
fn crate_docs(source: &str) -> Vec<&str> {
    source
        .lines()
        .map_while(|line| line.strip_prefix("//!"))
        .map(|line| line.strip_prefix(' ').unwrap_or(line))
        .collect()
}

/// Whether rustdoc treats a code block with this info string as Rust.
fn is_rust_block(info: &str) -> bool {
    info.split([',', ' ', '\t'])
        .filter(|token| !token.is_empty())
        .all(|token| {
            matches!(
                token,
                "rust" | "no_run" | "ignore" | "should_panic" | "compile_fail" | "test_harness"
            ) || token.starts_with("edition")
        })
}

/// Turns rustdoc Markdown into Markdown for GitHub: drops hidden lines from
/// Rust code blocks and labels every Rust block plainly as `rust`.
fn to_readme_markdown(docs: &[&str]) -> String {
    let mut out = String::new();
    // Inside a code block: whether it is Rust.
    let mut block: Option<bool> = None;

    for &line in docs {
        if let Some(info) = line.trim_start().strip_prefix("```") {
            match block {
                None => {
                    let rust = is_rust_block(info.trim());
                    block = Some(rust);
                    out.push_str(if rust { "```rust" } else { line });
                }
                Some(_) => {
                    block = None;
                    out.push_str(line);
                }
            }
            out.push('\n');
            continue;
        }

        if block == Some(true) {
            let code = line.trim_start();
            let indent = &line[..line.len() - code.len()];
            if code == "#" || code.starts_with("# ") {
                continue;
            }
            // rustdoc reads a leading `##` as an escaped, visible `#`.
            if let Some(rest) = code.strip_prefix("##") {
                out.push_str(indent);
                out.push('#');
                out.push_str(rest);
                out.push('\n');
                continue;
            }
        }

        out.push_str(line);
        out.push('\n');
    }
    assert!(block.is_none(), "unclosed code block in the crate docs");
    out
}

#[test]
fn readme_matches_crate_docs() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let lib = std::fs::read_to_string(root.join("src/lib.rs")).unwrap();
    let readme_path = root.join("README.md");
    let readme = std::fs::read_to_string(&readme_path)
        .unwrap()
        .replace("\r\n", "\n");

    let (head, rest) = readme
        .split_once(START)
        .expect("README.md is missing the start-of-generated-section marker");
    let (_, tail) = rest
        .split_once(END)
        .expect("README.md is missing the end-of-generated-section marker");

    let body = to_readme_markdown(&crate_docs(&lib));
    let expected = format!("{head}{START}\n\n{body}\n{END}{tail}");
    if expected == readme {
        return;
    }

    if std::env::var_os("UPDATE_README").is_some() {
        std::fs::write(&readme_path, expected).unwrap();
        return;
    }

    panic!(
        "README.md does not match the crate docs in src/lib.rs. \
         Regenerate it by running `cargo test --test readme` with UPDATE_README=1 set."
    );
}

#[test]
fn hidden_lines_are_dropped_from_rust_blocks_only() {
    let docs = [
        "Text",
        "# Not code, so kept",
        "```rust,no_run",
        "# hidden();",
        "#",
        "    # also_hidden();",
        "#[derive(Debug)]",
        "## escaped();",
        "shown();",
        "```",
        "```toml",
        "# a TOML comment, kept",
        "```",
    ];
    assert_eq!(
        to_readme_markdown(&docs),
        "Text\n\
         # Not code, so kept\n\
         ```rust\n\
         #[derive(Debug)]\n\
         # escaped();\n\
         shown();\n\
         ```\n\
         ```toml\n\
         # a TOML comment, kept\n\
         ```\n"
    );
}
