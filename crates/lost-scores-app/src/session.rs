use std::fs;
use std::path::Path;

use anyhow::{Context, Result};
use lost_scores_core::files::write_private_atomic;
use serde::{Deserialize, Serialize};

pub use crate::keys::delete;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Session {
    pub token: String,
    pub osu_id: u32,
    pub username: String,
    pub server: String,
}

const EARLIER_SERVER: &str = "https://lost.lemon4ik.kz";

pub fn server_now(saved: &str) -> &str {
    if saved.trim_end_matches('/') == EARLIER_SERVER {
        osu_api::SERVER_URL
    } else {
        saved
    }
}

pub fn load(path: &Path) -> Option<Session> {
    let mut session: Session = serde_json::from_slice(&fs::read(path).ok()?).ok()?;
    session.server = server_now(&session.server).to_owned();
    Some(session)
}

pub fn load_for(path: &Path, server: &str) -> Option<Session> {
    load(path).filter(|session| session.server == server.trim_end_matches('/'))
}

pub fn save(path: &Path, session: &Session) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("cannot create {}", parent.display()))?;
    }
    write_private_atomic(path, &serde_json::to_vec_pretty(session)?)
        .with_context(|| format!("cannot write {}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::{Session, delete, load, load_for, save};

    fn session() -> Session {
        Session {
            token: "tok".into(),
            osu_id: 7,
            username: "Some Name".into(),
            server: "https://api.test".into(),
        }
    }

    #[test]
    fn a_session_file_round_trips_and_is_private() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nested").join("session.json");
        assert_eq!(load(&path), None);
        save(&path, &session()).unwrap();
        assert_eq!(load(&path), Some(session()));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        assert!(delete(&path).unwrap());
        assert!(!delete(&path).unwrap());
        assert_eq!(load(&path), None);
    }

    #[test]
    fn a_session_for_another_server_is_not_loaded() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("session.json");
        save(&path, &session()).unwrap();
        assert_eq!(load_for(&path, "https://api.test/"), Some(session()));
        assert_eq!(load_for(&path, "https://elsewhere.test"), None);
    }

    #[test]
    fn a_login_at_the_earlier_address_of_the_server_stays_a_login() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("session.json");
        for address in ["https://lost.lemon4ik.kz", "https://lost.lemon4ik.kz/"] {
            let earlier = Session {
                server: address.into(),
                ..session()
            };
            save(&path, &earlier).unwrap();
            let loaded = load_for(&path, osu_api::SERVER_URL).unwrap();
            assert_eq!(loaded.server, osu_api::SERVER_URL);
            assert_eq!(loaded.token, "tok");
            assert_eq!(load(&path), Some(loaded));
        }
        for address in [
            "https://api.test",
            "http://lost.lemon4ik.kz",
            "https://lost.lemon4ik.kz.evil.test",
        ] {
            let other = Session {
                server: address.into(),
                ..session()
            };
            save(&path, &other).unwrap();
            assert_eq!(load(&path).unwrap().server, address);
            assert_eq!(load_for(&path, osu_api::SERVER_URL), None, "{address}");
        }
    }
}
