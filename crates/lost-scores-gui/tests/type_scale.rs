use std::path::Path;

#[test]
fn the_window_takes_every_text_size_from_the_scale() {
    let folder = Path::new(env!("CARGO_MANIFEST_DIR")).join("ui");
    let mut loose = Vec::new();
    for entry in std::fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        if name == "share.slint" || name == "theme.slint" {
            continue;
        }
        let text = std::fs::read_to_string(&path).unwrap();
        for (index, line) in text.lines().enumerate() {
            let size = ["font-size:", "text-size:"]
                .iter()
                .find_map(|key| line.split(key).nth(1));
            if let Some(size) = size
                && size.trim_start().starts_with(|c: char| c.is_ascii_digit())
            {
                loose.push(format!("{name}:{} {}", index + 1, line.trim()));
            }
        }
    }
    assert!(
        loose.is_empty(),
        "{} text sizes outside the scale:\n{}",
        loose.len(),
        loose.join("\n")
    );
}
