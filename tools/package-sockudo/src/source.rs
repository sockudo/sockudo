//! Turn library roots into modules of the published binary. Use Rust token
//! spans so strings (including wire data), comments and whitespace survive.
use proc_macro2::{TokenStream, TokenTree};
use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

// Read only tracked inputs. Local files in a developer's checkout must stay private.
pub fn copy_sources(src: &Path, dst: &Path, module: &str, modules: &BTreeSet<String>) {
    let mut git = std::process::Command::new("git");
    git.current_dir(src).args(["ls-files", "-z", "--", "src"]);
    if module == "sockudo_mcp" {
        git.args(["docs", ":(exclude)src/bin"]);
    }
    let files = git.output().unwrap();
    assert!(
        files.status.success(),
        "cannot list files under {}",
        src.display()
    );
    for name in std::str::from_utf8(&files.stdout)
        .unwrap()
        .split_terminator('\0')
    {
        let from = src.join(name);
        let to = dst.join(name);
        fs::create_dir_all(to.parent().unwrap()).unwrap();
        if name.ends_with(".rs") {
            let code = fs::read_to_string(&from).unwrap();
            fs::write(to, rewrite(&code, module, modules)).unwrap();
        } else {
            fs::copy(from, to).unwrap();
        }
    }
}

fn rewrite(code: &str, module: &str, modules: &BTreeSet<String>) -> String {
    fn visit(
        stream: TokenStream,
        module: &str,
        modules: &BTreeSet<String>,
        edits: &mut Vec<(std::ops::Range<usize>, String)>,
    ) {
        let mut tokens = stream.into_iter().peekable();
        while let Some(token) = tokens.next() {
            match token {
                TokenTree::Group(group) => visit(group.stream(), module, modules, edits),
                TokenTree::Ident(id) if matches!(tokens.peek(), Some(TokenTree::Punct(p)) if p.as_char() == ':' && p.spacing() == proc_macro2::Spacing::Joint) =>
                {
                    let range = id.span().byte_range();
                    if id == "crate" && !module.is_empty() {
                        edits.push((range.end..range.end, format!("::{module}")));
                    } else if modules.contains(&id.to_string()) {
                        edits.push((range.start..range.start, "crate::".into()));
                    }
                }
                TokenTree::Ident(id)
                    if id == "feature"
                        && matches!(tokens.peek(), Some(TokenTree::Punct(p)) if p.as_char() == '=') =>
                {
                    tokens.next();
                    if let Some(TokenTree::Literal(lit)) = tokens.peek() {
                        let alias = match (module, lit.to_string().as_str()) {
                            ("sockudo_live_objects", "\"shared\"") => "live-objects",
                            ("sockudo_mcp", "\"http\"") => "mcp",
                            _ => continue,
                        };
                        edits.push((lit.span().byte_range(), format!("{alias:?}")));
                    }
                }
                _ => {}
            }
        }
    }
    let mut edits = Vec::new();
    visit(code.parse().unwrap(), module, modules, &mut edits);
    let mut result = String::new();
    let mut start = 0;
    for (pos, insert) in edits {
        result.push_str(&code[start..pos.start]);
        result.push_str(&insert);
        start = pos.end;
    }
    result.push_str(&code[start..]);
    result
}

#[test]
fn rewrites_paths_including_macros_but_preserves_literals_and_external_crates() {
    let code = r#"use crate::Thing; f!(sockudo_core::x(), "sockudo_core::", sockudo_ws::y());"#;
    assert_eq!(
        rewrite(
            code,
            "sockudo_app",
            &BTreeSet::from(["sockudo_core".into()])
        ),
        r#"use crate::sockudo_app::Thing; f!(crate::sockudo_core::x(), "sockudo_core::", sockudo_ws::y());"#
    );
}

#[test]
fn maps_library_only_features_to_server_switches() {
    for (module, local, public) in [
        ("sockudo_live_objects", "shared", "live-objects"),
        ("sockudo_mcp", "http", "mcp"),
    ] {
        let code = format!("#[cfg(feature = {local:?})] mod api;");
        assert_eq!(
            rewrite(&code, module, &BTreeSet::new()),
            format!("#[cfg(feature = {public:?})] mod api;")
        );
    }
}
