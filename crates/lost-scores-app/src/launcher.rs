use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

pub const APP_ID: &str = "moe.scans.OsuScans";
const EARLIER_ID: &str = "kz.lemon4ik.LostScores";
const NAME: &str = "osu! Scans";
const COMMENT: &str = "Milestones, pp history and lost plays from your osu! replays";

pub fn migrate(data: &Path) -> Result<bool> {
    let applications = data.join("applications");
    let entry = applications.join(format!("{APP_ID}.desktop"));
    let earlier = applications.join(format!("{EARLIER_ID}.desktop"));
    if entry.exists() || !earlier.is_file() {
        return Ok(false);
    }
    let text = fs::read_to_string(&earlier)
        .with_context(|| format!("cannot read {}", earlier.display()))?;
    for icon in icons(data) {
        let _ = fs::rename(&icon, icon.with_file_name(format!("{APP_ID}.png")));
    }
    fs::write(&entry, renamed(&text))
        .with_context(|| format!("cannot write {}", entry.display()))?;
    let _ = fs::remove_file(&earlier);
    Ok(true)
}

fn renamed(text: &str) -> String {
    text.lines()
        .map(|line| match line.split_once('=') {
            Some((key @ ("Icon" | "StartupWMClass"), _)) => format!("{key}={APP_ID}\n"),
            Some(("Name", _)) => format!("Name={NAME}\n"),
            Some(("Comment", _)) => format!("Comment={COMMENT}\n"),
            _ => format!("{line}\n"),
        })
        .collect()
}

fn icons(data: &Path) -> Vec<PathBuf> {
    let Ok(sizes) = fs::read_dir(data.join("icons").join("hicolor")) else {
        return Vec::new();
    };
    sizes
        .flatten()
        .map(|size| size.path().join("apps").join(format!("{EARLIER_ID}.png")))
        .filter(|icon| icon.is_file())
        .collect()
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::{Path, PathBuf};

    use super::migrate;

    const OLD: &str = "[Desktop Entry]\nType=Application\nName=osu! Lost Scores\nComment=Find the osu!stable plays that ScoreV1 overwrote\nExec=\"/home/someone/.local/bin/lost-scores-gui\"\nIcon=kz.lemon4ik.LostScores\nTerminal=false\nCategories=Utility;\nStartupWMClass=kz.lemon4ik.LostScores\n";
    const NEW: &str = "[Desktop Entry]\nType=Application\nName=osu! Scans\nComment=Milestones, pp history and lost plays from your osu! replays\nExec=\"/home/someone/.local/bin/lost-scores-gui\"\nIcon=moe.scans.OsuScans\nTerminal=false\nCategories=Utility;\nStartupWMClass=moe.scans.OsuScans\n";

    fn entry(data: &Path, name: &str) -> PathBuf {
        data.join("applications").join(format!("{name}.desktop"))
    }

    fn icon(data: &Path, size: &str, name: &str) -> PathBuf {
        data.join("icons")
            .join("hicolor")
            .join(size)
            .join("apps")
            .join(format!("{name}.png"))
    }

    fn installed() -> tempfile::TempDir {
        let data = tempfile::tempdir().unwrap();
        fs::create_dir_all(data.path().join("applications")).unwrap();
        fs::write(entry(data.path(), "kz.lemon4ik.LostScores"), OLD).unwrap();
        for size in ["16x16", "512x512"] {
            let old = icon(data.path(), size, "kz.lemon4ik.LostScores");
            fs::create_dir_all(old.parent().unwrap()).unwrap();
            fs::write(&old, size).unwrap();
            fs::write(old.with_file_name("other.png"), "other").unwrap();
        }
        data
    }

    #[test]
    fn the_launcher_entry_takes_the_new_name_and_keeps_where_the_program_is() {
        let data = installed();
        assert!(migrate(data.path()).unwrap());
        assert_eq!(
            fs::read_to_string(entry(data.path(), "moe.scans.OsuScans")).unwrap(),
            NEW
        );
        assert!(!entry(data.path(), "kz.lemon4ik.LostScores").exists());
        for size in ["16x16", "512x512"] {
            let moved = icon(data.path(), size, "moe.scans.OsuScans");
            assert_eq!(fs::read_to_string(&moved).unwrap(), size);
            assert!(moved.with_file_name("other.png").exists());
            assert!(!icon(data.path(), size, "kz.lemon4ik.LostScores").exists());
        }
        assert!(!migrate(data.path()).unwrap());
    }

    #[test]
    fn an_entry_under_the_new_name_is_never_replaced() {
        let data = installed();
        fs::write(entry(data.path(), "moe.scans.OsuScans"), "mine").unwrap();
        assert!(!migrate(data.path()).unwrap());
        assert_eq!(
            fs::read_to_string(entry(data.path(), "moe.scans.OsuScans")).unwrap(),
            "mine"
        );
        assert!(entry(data.path(), "kz.lemon4ik.LostScores").exists());
    }

    #[test]
    fn without_an_entry_nothing_is_made() {
        let data = tempfile::tempdir().unwrap();
        assert!(!migrate(data.path()).unwrap());
        assert_eq!(fs::read_dir(data.path()).unwrap().count(), 0);
        assert!(!migrate(&data.path().join("missing")).unwrap());
    }

    #[test]
    fn an_entry_without_icons_moves_too() {
        let data = tempfile::tempdir().unwrap();
        fs::create_dir_all(data.path().join("applications")).unwrap();
        fs::write(entry(data.path(), "kz.lemon4ik.LostScores"), OLD).unwrap();
        assert!(migrate(data.path()).unwrap());
        assert_eq!(
            fs::read_to_string(entry(data.path(), "moe.scans.OsuScans")).unwrap(),
            NEW
        );
    }
}
