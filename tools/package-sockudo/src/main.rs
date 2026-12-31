//! Stage an ordinary, standalone Cargo package for crates.io. The development
//! workspace stays split into crates, with no registry versions for siblings.
mod source;

use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;

fn gate(name: &str) -> Option<&str> {
    match name {
        "sockudo-delta" => Some("sockudo-delta"),
        "sockudo-ai-transport"
        | "sockudo-ably-compat"
        | "sockudo-live-objects"
        | "sockudo-mcp"
        | "sockudo-push" => name.strip_prefix("sockudo-"),
        // sockudo-filter is also a required dependency of sockudo-core.
        _ => None,
    }
}

fn manifest(packages: &BTreeMap<&str, &Value>) -> Value {
    let server = packages["sockudo"];
    let mut out = json!({
        "workspace": {},
        "package": {
            "name": "sockudo",
            "version": server["version"],
            "edition": server["edition"],
            "rust-version": server["rust_version"],
            "description": server["description"],
            "repository": server["repository"],
            "documentation": server["documentation"],
            "homepage": server["homepage"],
            "metadata": server["metadata"],
            "license-file": "LICENSE",
            "readme": "README.md",
            "autobins": false
        },
        "bin": [{"name": "sockudo", "path": "src/main.rs"}],
        "lints": {"rust": {"unexpected_cfgs": {"level": "warn", "check-cfg": [
            "cfg(tokio_unstable)", "cfg(feature, values(\"bench\", \"fuzzing\", \"remote\", \"stdio\", \"testing\"))"
        ]}}}
    });
    let mut features: BTreeMap<_, BTreeSet<String>> = server["features"]
        .as_object()
        .unwrap()
        .keys()
        .map(|f| (f.as_str(), BTreeSet::new()))
        .collect();

    for (&name, pkg) in packages {
        for dep in pkg["dependencies"].as_array().unwrap() {
            if !dep["kind"].is_null() {
                continue;
            }
            let key = dep["name"].as_str().unwrap();
            if dep["path"].is_string() {
                continue;
            }
            // Only MCP's HTTP transport is part of the server. In particular,
            // do not enable clap/env from the separate MCP command-line tool.
            if name == "sockudo-mcp"
                && dep["optional"] == true
                && !pkg["features"]["http"]
                    .as_array()
                    .unwrap()
                    .contains(&json!(format!("dep:{key}")))
            {
                continue;
            }
            assert!(
                dep["rename"].is_null() && dep["source"].as_str().unwrap().starts_with("registry+")
            );
            let table = match dep["target"].as_str() {
                Some(target) => &mut out["target"][target]["dependencies"],
                None => &mut out["dependencies"],
            };
            let entry = &mut table[key];
            if entry.is_null() {
                *entry = json!({"version": dep["req"], "default-features": dep["uses_default_features"], "optional": true, "features": []});
            }
            assert_eq!(
                entry["version"], dep["req"],
                "conflicting requirements for {key}"
            );
            assert_eq!(entry["default-features"], dep["uses_default_features"]);
            if dep["optional"] == false {
                if let Some(feature) = gate(name) {
                    features
                        .get_mut(feature)
                        .unwrap()
                        .insert(format!("dep:{key}"));
                } else {
                    entry["optional"] = json!(false);
                }
            }
            let enabled = entry["features"].as_array_mut().unwrap();
            for f in dep["features"].as_array().unwrap() {
                if !enabled.contains(f) {
                    enabled.push(f.clone());
                }
            }
        }

        // The server forwards its same-named features into the libraries.
        // Keep external dependency activations and the server's own aliases.
        for (f, items) in pkg["features"].as_object().unwrap() {
            let public = match (name, f.as_str()) {
                ("sockudo-live-objects", "shared") => "live-objects",
                ("sockudo-mcp", "http") => "mcp",
                _ => f,
            };
            let Some(enabled) = features.get_mut(public) else {
                continue;
            };
            for item in items.as_array().unwrap() {
                let item = item.as_str().unwrap();
                if let Some(dep) = item.strip_prefix("dep:") {
                    if !packages.contains_key(dep) {
                        enabled.insert(item.to_owned());
                    }
                } else if let Some((dep, _)) = item.split_once('/') {
                    if !packages.contains_key(dep.trim_end_matches('?')) {
                        enabled.insert(item.to_owned());
                    }
                } else if name == "sockudo" {
                    enabled.insert(item.to_owned());
                }
            }
        }
    }
    for (feature, items) in features {
        let values: Vec<_> = items
            .into_iter()
            .filter(|item| {
                item.strip_prefix("dep:")
                    .is_none_or(|key| out["dependencies"][key]["optional"] == true)
            })
            .collect();
        out["features"][feature] = json!(values);
    }
    out
}

fn main() {
    let dest = PathBuf::from(
        std::env::args_os()
            .nth(1)
            .expect("pass a new output directory"),
    );
    let output = Command::new("cargo")
        .args(["metadata", "--locked", "--format-version", "1", "--no-deps"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let metadata: Value = serde_json::from_slice(&output.stdout).unwrap();
    let mut packages = BTreeMap::new();
    for pkg in metadata["packages"].as_array().unwrap() {
        let name = pkg["name"].as_str().unwrap();
        assert_eq!(
            pkg["publish"],
            json!([]),
            "workspace member {name} must be private"
        );
        packages.insert(name, pkg);
    }
    // Follow only runtime path dependencies of the server, including optional ones.
    let mut pending = vec!["sockudo"];
    let mut reachable = BTreeSet::new();
    while let Some(name) = pending.pop() {
        if reachable.insert(name) {
            for dep in packages[name]["dependencies"].as_array().unwrap() {
                if dep["kind"].is_null() && dep["path"].is_string() {
                    pending.push(dep["name"].as_str().unwrap());
                }
            }
        }
    }
    packages.retain(|name, _| reachable.contains(name));
    let modules = packages
        .keys()
        .filter(|&&name| name != "sockudo")
        .map(|name| name.replace('-', "_"))
        .collect();
    fs::create_dir(&dest).unwrap();
    let manifest = manifest(&packages);
    fs::write(
        dest.join("Cargo.toml"),
        toml::to_string_pretty(&manifest).unwrap(),
    )
    .unwrap();
    fs::copy("LICENSE", dest.join("LICENSE")).unwrap();
    fs::copy("README.md", dest.join("README.md")).unwrap();
    // tracing uses module_path!() as the default event and span target. Macro
    // scope starts here, after the server modules and before the bundled libs.
    // Strip only the binary prefix at compile time. Explicit targets are untouched.
    let mut declarations = String::from(
        r#"
macro_rules! module_path {
    () => {
        const { ::core::module_path!().split_at("sockudo::".len()).1 }
    };
}
"#,
    );
    for (name, pkg) in packages {
        let dir = Path::new(pkg["manifest_path"].as_str().unwrap())
            .parent()
            .unwrap();
        if name == "sockudo" {
            source::copy_sources(dir, &dest, "", &modules);
        } else {
            let module = name.replace('-', "_");
            let dst = dest.join("modules").join(&module);
            source::copy_sources(dir, &dst, &module, &modules);
            if let Some(feature) = gate(name) {
                declarations.push_str(&format!("\n#[cfg(feature = {feature:?})]"));
            }
            declarations.push_str(&format!(
                "\n#[path = \"../modules/{module}/src/lib.rs\"]\npub mod {module};\n"
            ));
        }
    }
    fs::OpenOptions::new()
        .append(true)
        .open(dest.join("src/main.rs"))
        .unwrap()
        .write_all(declarations.as_bytes())
        .unwrap();
    lock_dependencies(&dest);
}

// Let Cargo prune the workspace lockfile, then reject any change to a registry
// version or checksum before passing the result to cargo package/publish.
fn lock_dependencies(dest: &Path) {
    fn locked(path: &Path) -> BTreeSet<(String, String, String)> {
        let lock: toml::Table = toml::from_str(&fs::read_to_string(path).unwrap()).unwrap();
        lock["package"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|pkg| {
                let checksum = pkg.get("checksum")?.as_str().unwrap();
                Some((
                    pkg["name"].as_str().unwrap().into(),
                    pkg["version"].as_str().unwrap().into(),
                    checksum.into(),
                ))
            })
            .collect()
    }
    let copy = dest.join("Cargo.lock");
    fs::copy("Cargo.lock", &copy).unwrap();
    let result = Command::new("cargo")
        .current_dir(dest)
        .args(["tree", "--depth", "0"])
        .status()
        .unwrap();
    assert!(result.success(), "could not resolve package dependencies");
    let original = locked(Path::new("Cargo.lock"));
    if let Some((name, version, _)) = locked(&copy).difference(&original).next() {
        panic!("unexpected dependency {name} {version} outside workspace lockfile");
    }
}
