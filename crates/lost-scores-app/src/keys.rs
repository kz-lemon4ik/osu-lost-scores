use std::env;
use std::fs;
use std::io;
use std::path::Path;

use anyhow::{Context, Result};
use lost_scores_core::files::write_private_atomic;
use osu_api::Credentials;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct StoredKeys {
    client_id: String,
    client_secret: String,
}

const PREFIX: &str = "OSU_SCANS";
const EARLIER_PREFIX: &str = "LOST_SCORES";

pub fn from_env() -> Option<Credentials> {
    from_vars(|name| env::var(name).ok())
}

fn from_vars(var: impl Fn(&str) -> Option<String>) -> Option<Credentials> {
    let filled = |name: String| var(&name).filter(|value| !value.is_empty());
    [PREFIX, EARLIER_PREFIX].iter().find_map(|prefix| {
        Some(Credentials {
            client_id: filled(format!("{prefix}_CLIENT_ID"))?,
            client_secret: filled(format!("{prefix}_CLIENT_SECRET"))?,
        })
    })
}

pub fn load(path: &Path) -> Option<Credentials> {
    let stored: StoredKeys = serde_json::from_slice(&fs::read(path).ok()?).ok()?;
    Some(Credentials {
        client_id: stored.client_id,
        client_secret: stored.client_secret,
    })
}

pub fn save(path: &Path, credentials: &Credentials) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("cannot create {}", parent.display()))?;
    }
    let data = serde_json::to_vec_pretty(&StoredKeys {
        client_id: credentials.client_id.clone(),
        client_secret: credentials.client_secret.clone(),
    })?;
    write_private_atomic(path, &data).with_context(|| format!("cannot write {}", path.display()))
}

pub fn delete(path: &Path) -> Result<bool> {
    match fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error).with_context(|| format!("cannot delete {}", path.display())),
    }
}

#[cfg(test)]
mod tests {
    use osu_api::Credentials;

    use super::{delete, from_vars, load, save};

    fn keys() -> Credentials {
        Credentials {
            client_id: "123".into(),
            client_secret: "secret".into(),
        }
    }

    #[test]
    fn keys_come_from_the_variables_of_either_name_but_never_half_from_each() {
        let read = |vars: &[(&str, &str)]| {
            from_vars(|name| {
                vars.iter()
                    .find(|(known, _)| *known == name)
                    .map(|(_, value)| (*value).to_owned())
            })
            .map(|keys| (keys.client_id, keys.client_secret))
        };
        let pair = |id: &str, secret: &str| Some((id.to_owned(), secret.to_owned()));
        let new = [
            ("OSU_SCANS_CLIENT_ID", "1"),
            ("OSU_SCANS_CLIENT_SECRET", "a"),
        ];
        let earlier = [
            ("LOST_SCORES_CLIENT_ID", "2"),
            ("LOST_SCORES_CLIENT_SECRET", "b"),
        ];
        assert_eq!(read(&new), pair("1", "a"));
        assert_eq!(read(&earlier), pair("2", "b"));
        assert_eq!(read(&[new, earlier].concat()), pair("1", "a"));
        assert_eq!(read(&[new[0], earlier[1]]), None);
        assert_eq!(read(&[new[0], earlier[0], earlier[1]]), pair("2", "b"));
        assert_eq!(read(&[("OSU_SCANS_CLIENT_ID", ""), new[1]]), None);
        assert_eq!(read(&[]), None);
    }

    #[test]
    fn saved_keys_load_back() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nested").join("credentials.json");
        assert_eq!(load(&path), None);
        save(&path, &keys()).unwrap();
        assert_eq!(load(&path), Some(keys()));
    }

    #[cfg(unix)]
    #[test]
    fn keys_file_is_readable_only_by_its_owner() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("credentials.json");
        std::fs::write(&path, "{}").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        save(&path, &keys()).unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    #[test]
    fn delete_reports_whether_keys_existed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("credentials.json");
        save(&path, &keys()).unwrap();
        assert!(delete(&path).unwrap());
        assert!(!delete(&path).unwrap());
        assert_eq!(load(&path), None);
    }
}
