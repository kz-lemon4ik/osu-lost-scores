use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use lost_scores_core::files::write_atomic;
use lost_scores_core::timeline::RatedPlays;

use crate::setup;

const AVATARS: &str = "avatars";
const COVERS: &str = "covers";
const RATED: &str = "history-pp.json";

pub fn avatars_dir() -> Option<PathBuf> {
    setup::cache_root().map(|root| root.join(AVATARS))
}

pub fn covers_dir() -> Option<PathBuf> {
    setup::cache_root().map(|root| root.join(COVERS))
}

pub fn rated_file() -> Option<PathBuf> {
    setup::cache_root().map(|root| root.join(RATED))
}

pub fn load_rated(path: &Path) -> RatedPlays {
    fs::read(path)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default()
}

pub fn save_rated(path: &Path, rated: &RatedPlays) -> Result<()> {
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir).with_context(|| format!("cannot create {}", dir.display()))?;
    }
    write_atomic(path, &serde_json::to_vec(rated)?)
        .with_context(|| format!("cannot write {}", path.display()))
}

pub fn clear(cache_root: &Path) -> Result<usize> {
    let mut removed = 0;
    for name in [AVATARS, COVERS] {
        let dir = cache_root.join(name);
        removed += count_files(&dir).with_context(|| format!("cannot read {}", dir.display()))?;
        match fs::remove_dir_all(&dir) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(error).with_context(|| format!("cannot remove {}", dir.display()));
            }
        }
    }
    Ok(removed)
}

pub fn size(cache_root: &Path) -> u64 {
    [AVATARS, COVERS]
        .iter()
        .map(|name| bytes_in(&cache_root.join(name)))
        .sum()
}

fn bytes_in(dir: &Path) -> u64 {
    let Ok(entries) = fs::read_dir(dir) else {
        return 0;
    };
    entries
        .flatten()
        .map(|entry| match entry.metadata() {
            Ok(found) if found.is_dir() => bytes_in(&entry.path()),
            Ok(found) => found.len(),
            Err(_) => 0,
        })
        .sum()
}

fn count_files(dir: &Path) -> io::Result<usize> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error),
    };
    let mut files = 0;
    for entry in entries {
        let entry = entry?;
        files += if entry.file_type()?.is_dir() {
            count_files(&entry.path())?
        } else {
            1
        };
    }
    Ok(files)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use lost_scores_core::timeline::{RatedPlays, Rating};

    use super::{clear, load_rated, save_rated, size};

    #[test]
    fn rated_pp_survive_a_round_trip_and_a_broken_file_starts_over() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("nested").join("history-pp.json");
        assert_eq!(load_rated(&path), RatedPlays::default());
        let rated = RatedPlays {
            formulas: "two".into(),
            plays: [(
                "a.osr".to_owned(),
                Rating {
                    pp: vec![Some(1.5), None],
                    stars: vec![Some(4.5), None],
                    max_combo: 300,
                    two_b: true,
                },
            )]
            .into(),
        };
        save_rated(&path, &rated).unwrap();
        assert_eq!(load_rated(&path), rated);
        fs::write(&path, b"{not json").unwrap();
        assert_eq!(load_rated(&path), RatedPlays::default());
    }

    #[test]
    fn clear_keeps_the_catalog_history_and_osu_files() {
        let root = tempfile::tempdir().unwrap();
        let path = |name: &str| root.path().join(name);
        for file in [
            "avatars/1_40.png",
            "covers/2.jpg",
            "covers/sub/3.jpg",
            "osu/4.osu",
            "scans/2026-01-01_10-00-00/scan.json",
            "maps.json",
            "config.json",
            "credentials.json",
        ] {
            fs::create_dir_all(path(file).parent().unwrap()).unwrap();
            fs::write(path(file), b"x").unwrap();
        }
        assert_eq!(size(root.path()), 3);
        assert_eq!(clear(root.path()).unwrap(), 3);
        assert_eq!(size(root.path()), 0);
        assert!(!path("avatars").exists() && !path("covers").exists());
        for kept in [
            "osu/4.osu",
            "scans/2026-01-01_10-00-00/scan.json",
            "maps.json",
            "config.json",
            "credentials.json",
        ] {
            assert!(path(kept).is_file(), "{kept}");
        }
        assert_eq!(clear(root.path()).unwrap(), 0);
    }
}
