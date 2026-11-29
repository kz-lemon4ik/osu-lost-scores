use std::fs;
use std::path::{Path, PathBuf};

fn sources(dir: &Path, found: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap().flatten() {
        let path = entry.path();
        if path.is_dir() {
            sources(&path, found);
        } else if path
            .extension()
            .is_some_and(|extension| extension == "rs" || extension == "slint")
        {
            found.push(path);
        }
    }
}

#[test]
fn texts_end_with_an_ellipsis_instead_of_three_dots() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut files = Vec::new();
    for dir in ["src", "ui"] {
        sources(&root.join(dir), &mut files);
    }
    let dotted: Vec<String> = files
        .iter()
        .flat_map(|file| {
            let name = file.strip_prefix(root).unwrap().display().to_string();
            fs::read_to_string(file)
                .unwrap()
                .lines()
                .enumerate()
                .filter(|(_, line)| line.contains("...\""))
                .map(|(number, line)| format!("{name}:{}: {}", number + 1, line.trim()))
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(files.len() > 20, "{} files", files.len());
    assert!(dotted.is_empty(), "{}", dotted.join("\n"));
}
