use crate::pipeline::Api;
use lost_scores_core::maps::{FetchedMap, MapInfo, MapSource, MapStatus};
use lost_scores_core::missing::OsuFiles;
use osu_api::{
    ApiError, Beatmap, Client, Credentials, Http, MonthlyPlaycount, Score, User, UserKey,
};

use crate::timeline::MonthPlays;

pub const USER_AGENT: &str = concat!("lost-scores/", env!("CARGO_PKG_VERSION"));

pub struct Online {
    client: Client<Http>,
}

#[derive(Debug)]
pub struct Player {
    pub id: u32,
    pub names: Vec<String>,
    pub pp: Option<f64>,
    pub accuracy: Option<f64>,
    pub global_rank: Option<u32>,
    pub playcounts: Vec<MonthPlays>,
}

impl Online {
    pub fn new(credentials: Credentials) -> Self {
        Self {
            client: Client::new(Http::new(USER_AGENT), credentials),
        }
    }

    pub fn account(&mut self, key: UserKey, value: &str) -> Result<Player, ApiError> {
        let user = self.client.user_by(key, value)?;
        let name = user.username.clone();
        Ok(player_from(&name, user))
    }

    pub fn check(&mut self) -> Result<(), ApiError> {
        self.client.check()
    }
}

impl Api for Online {
    fn player(&mut self, name: &str) -> Result<Player, ApiError> {
        let user = self.client.user(name)?;
        Ok(player_from(name, user))
    }

    fn top(&mut self, user_id: u32) -> Result<Vec<Score>, ApiError> {
        self.client.top_plays(user_id)
    }
}

impl MapSource for Online {
    type Error = ApiError;

    fn batch(&mut self, ids: &[u32]) -> Result<Vec<FetchedMap>, ApiError> {
        Ok(self
            .client
            .beatmaps(ids)?
            .into_iter()
            .map(fetched)
            .collect())
    }

    fn lookup(&mut self, md5: &str) -> Result<Option<FetchedMap>, ApiError> {
        Ok(self.client.lookup(md5)?.map(fetched))
    }
}

impl OsuFiles for Online {
    type Error = ApiError;

    fn download(&mut self, beatmap_id: u32) -> Result<Vec<u8>, ApiError> {
        self.client.osu_file(beatmap_id)
    }
}

pub(crate) fn player_from(name: &str, user: User) -> Player {
    let statistics = user.statistics;
    Player {
        id: user.id,
        names: all_names(name, user.username, user.previous_usernames),
        pp: statistics.as_ref().map(|s| s.pp),
        accuracy: statistics.as_ref().map(|s| s.hit_accuracy),
        global_rank: statistics.and_then(|s| s.global_rank),
        playcounts: months(&user.monthly_playcounts),
    }
}

fn months(counts: &[MonthlyPlaycount]) -> Vec<MonthPlays> {
    let mut months: Vec<MonthPlays> = counts
        .iter()
        .filter_map(|month| {
            let date: jiff::civil::Date = month.start_date.parse().ok()?;
            let time = date.to_zoned(jiff::tz::TimeZone::UTC).ok()?.timestamp();
            Some(MonthPlays {
                time: time.as_second(),
                count: month.count,
            })
        })
        .collect();
    months.sort_by_key(|month| month.time);
    months
}

fn all_names(player: &str, current: String, previous: Vec<String>) -> Vec<String> {
    let mut names = vec![player.to_owned()];
    for name in std::iter::once(current).chain(previous) {
        if !names
            .iter()
            .any(|known| known.to_lowercase() == name.to_lowercase())
        {
            names.push(name);
        }
    }
    names
}

pub(crate) fn fetched(beatmap: Beatmap) -> FetchedMap {
    let ranked_at = beatmap
        .beatmapset
        .as_ref()
        .and_then(|set| set.ranked_date.as_deref())
        .and_then(osu_api::unix_time);
    FetchedMap {
        checksum: beatmap.checksum,
        info: MapInfo {
            beatmap_id: Some(beatmap.id),
            beatmapset_id: beatmap.beatmapset_id,
            status: MapStatus::from_name(&beatmap.status),
            ranked_at,
            outdated: false,
            checked_at: None,
        },
    }
}

#[cfg(test)]
mod tests {
    use lost_scores_core::maps::{FetchedMap, MapInfo, MapStatus};
    use osu_api::{Beatmap, Beatmapset};

    use osu_api::{MonthlyPlaycount, User, UserStatistics};

    use crate::timeline::MonthPlays;

    use super::{all_names, fetched, player_from};

    #[test]
    fn a_player_without_statistics_has_no_pp_or_accuracy() {
        let user = |statistics| User {
            id: 1,
            username: "Name".into(),
            previous_usernames: Vec::new(),
            statistics,
            monthly_playcounts: Vec::new(),
        };
        let bare = player_from("Name", user(None));
        assert_eq!(
            (bare.pp, bare.accuracy, bare.global_rank),
            (None, None, None)
        );
        let ranked = player_from(
            "Name",
            user(Some(UserStatistics {
                pp: 0.0,
                hit_accuracy: 0.0,
                global_rank: Some(3),
            })),
        );
        assert_eq!((ranked.pp, ranked.accuracy), (Some(0.0), Some(0.0)));
    }

    #[test]
    fn a_players_plays_a_month_start_at_the_month_in_utc_and_unreadable_months_stay_out() {
        let month = |start_date: &str, count| MonthlyPlaycount {
            start_date: start_date.into(),
            count,
        };
        let player = player_from(
            "Name",
            User {
                id: 1,
                username: "Name".into(),
                previous_usernames: Vec::new(),
                statistics: None,
                monthly_playcounts: vec![
                    month("2016-08-01", 340),
                    month("not a date", 5),
                    month("2016-07-01", 12),
                ],
            },
        );
        assert_eq!(
            player.playcounts,
            [
                MonthPlays {
                    time: 1_467_331_200,
                    count: 12,
                },
                MonthPlays {
                    time: 1_470_009_600,
                    count: 340,
                },
            ]
        );
    }

    #[test]
    fn api_beatmap_becomes_a_catalog_entry() {
        let beatmap = Beatmap {
            id: 402752,
            beatmapset_id: Some(158023),
            checksum: Some("dd00049a".into()),
            status: "loved".into(),
            beatmapset: Some(Beatmapset {
                status: "loved".into(),
                ranked_date: Some("2014-08-05T13:02:24Z".into()),
            }),
        };
        assert_eq!(
            fetched(beatmap),
            FetchedMap {
                checksum: Some("dd00049a".into()),
                info: MapInfo {
                    beatmap_id: Some(402752),
                    beatmapset_id: Some(158023),
                    status: MapStatus::Loved,
                    ranked_at: Some(1_407_243_744),
                    outdated: false,
                    checked_at: None,
                },
            }
        );
    }

    #[test]
    fn player_names_include_the_current_and_previous_ones_once() {
        assert_eq!(
            all_names("lemon", "Lemon".into(), vec!["Old".into(), "old".into()]),
            ["lemon", "Old"]
        );
    }
}
