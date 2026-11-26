use std::path::Path;

use lost_scores_core::ScannedReplay;
use lost_scores_core::lost::SCORE_V1_END;
use lost_scores_core::maps::MapCatalog;
use lost_scores_core::timeline::{
    self, Eras, FirstPlay, RatedPlays, Rater, ReworkChange, TimelinePoint, TotalMark,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SavedSystem {
    pub start: i64,
    pub name: String,
    pub approximate: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SavedFirst {
    pub milestone: u32,
    pub time: i64,
    pub then: f64,
    pub now: f64,
    pub deleted: bool,
    #[serde(alias = "abused")]
    pub overweighted: bool,
    pub title: String,
    pub version: String,
    pub beatmap_id: u32,
    pub beatmapset_id: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub earlier: Option<SavedEarlier>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SavedEarlier {
    pub time: i64,
    pub pp: f64,
    pub title: String,
    pub version: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SavedTimeline {
    pub made_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_play: Option<i64>,
    pub systems: Vec<SavedSystem>,
    pub points: Vec<TimelinePoint>,
    pub reworks: Vec<ReworkChange>,
    pub firsts_then: Vec<SavedFirst>,
    pub firsts_now: Vec<SavedFirst>,
    pub totals_then: Vec<TotalMark>,
    pub totals_now: Vec<TotalMark>,
    pub formulas: Vec<f64>,
}

pub trait Formulas: Rater {
    fn systems(&self) -> Vec<SavedSystem>;

    fn breaks(&self) -> Vec<i64>;

    fn total(&self, best: &[f64], at: i64) -> f64;
}

pub fn history<F: Formulas>(
    osu_dir: &Path,
    replays: &[ScannedReplay],
    catalog: &MapCatalog,
    formulas: &F,
    now: i64,
    rated: &mut RatedPlays,
) -> Option<SavedTimeline> {
    let plays = timeline::plays(osu_dir, replays, catalog, formulas, rated);
    if plays.iter().all(|play| play.early) {
        return None;
    }
    let systems = formulas.systems();
    let starts: Vec<i64> = systems.iter().map(|system| system.start).collect();
    let breaks = formulas.breaks();
    let eras = Eras {
        starts: &starts,
        breaks: &breaks,
        cutoff: SCORE_V1_END,
        now,
    };
    let built = timeline::build(&plays, &eras, &|best, at| formulas.total(best, at));
    let named = |first: &FirstPlay, at: i64| {
        let replay = &replays[first.play];
        let info = catalog.get(&replay.header.beatmap_md5);
        let metadata = replay.beatmap.as_ref().map(|beatmap| &beatmap.metadata);
        let beatmap_id = info
            .and_then(|found| found.beatmap_id)
            .or(metadata.and_then(|found| found.beatmap_id))
            .unwrap_or(0);
        SavedFirst {
            milestone: first.milestone,
            time: first.time,
            then: first.then,
            now: first.now,
            deleted: first.deleted,
            overweighted: crate::overweighted::overweighted_at(beatmap_id, at),
            title: metadata
                .map(|found| found.title.clone())
                .unwrap_or_default(),
            version: metadata
                .map(|found| found.version.clone())
                .unwrap_or_default(),
            beatmap_id,
            beatmapset_id: info
                .and_then(|found| found.beatmapset_id)
                .or(metadata.and_then(|found| found.beatmapset_id))
                .unwrap_or(0),
            earlier: first.earlier.map(|earlier| {
                let metadata = replays[earlier.play]
                    .beatmap
                    .as_ref()
                    .map(|beatmap| &beatmap.metadata);
                SavedEarlier {
                    time: earlier.time,
                    pp: earlier.pp,
                    title: metadata
                        .map(|found| found.title.clone())
                        .unwrap_or_default(),
                    version: metadata
                        .map(|found| found.version.clone())
                        .unwrap_or_default(),
                }
            }),
        }
    };
    Some(SavedTimeline {
        made_at: now,
        first_play: plays
            .iter()
            .filter(|play| !play.early)
            .map(|play| play.time)
            .min(),
        systems,
        points: built.points,
        reworks: built.reworks,
        firsts_then: built
            .firsts_then
            .iter()
            .map(|first| named(first, first.time))
            .collect(),
        firsts_now: built
            .firsts_now
            .iter()
            .map(|first| named(first, now))
            .collect(),
        totals_then: built.totals_then,
        totals_now: built.totals_now,
        formulas: built.formulas,
    })
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use lost_scores_core::maps::{MapCatalog, MapInfo, MapStatus};
    use lost_scores_core::timeline::{RatedPlays, Rater, ReworkChange, TimelinePoint, TotalMark};
    use lost_scores_core::{LocalBeatmap, ScannedReplay};
    use osu_formats::{BeatmapMetadata, Mods, ReplayHeader};

    use super::{Formulas, SavedEarlier, SavedFirst, SavedSystem, SavedTimeline, history};
    use crate::history::SavedScan;

    pub(crate) fn sample() -> SavedTimeline {
        SavedTimeline {
            made_at: 1_795_478_400,
            first_play: None,
            systems: vec![
                SavedSystem {
                    start: 1_526_428_800,
                    name: "Hidden rework".to_owned(),
                    approximate: false,
                },
                SavedSystem {
                    start: 1_549_324_800,
                    name: "Angles and streams".to_owned(),
                    approximate: false,
                },
            ],
            points: vec![
                TimelinePoint {
                    time: 1_530_000_000,
                    kept: 4_000.0,
                    all: 4_100.0,
                },
                TimelinePoint {
                    time: 1_549_324_799,
                    kept: 5_078.1,
                    all: 5_200.0,
                },
                TimelinePoint {
                    time: 1_549_324_800,
                    kept: 5_215.5,
                    all: 5_330.0,
                },
            ],
            reworks: vec![ReworkChange {
                system: 1,
                time: 1_549_324_800,
                before: 5_078.1,
                after: 5_215.5,
            }],
            firsts_then: vec![SavedFirst {
                milestone: 300,
                time: 1_549_238_400,
                then: 318.2,
                now: 245.8,
                deleted: true,
                overweighted: false,
                title: "Lonely Go! (TV Size)".to_owned(),
                version: "Fiery's Extreme".to_owned(),
                beatmap_id: 1_860_433,
                beatmapset_id: 889_855,
                earlier: None,
            }],
            firsts_now: Vec::new(),
            totals_then: vec![TotalMark {
                milestone: 5_000,
                time: 1_548_892_800,
            }],
            totals_now: Vec::new(),
            formulas: vec![8_800.0, 9_053.0],
        }
    }

    struct TwoEras;

    impl Rater for TwoEras {
        type Map = ();

        fn formulas(&self) -> String {
            "two eras".to_owned()
        }

        fn load(&self, _: &Path) -> Option<()> {
            Some(())
        }

        fn rate(&self, _: &(), header: &ReplayHeader) -> Vec<Option<f64>> {
            let pp = f64::from(header.score) / 1_000.0;
            vec![Some(pp), Some(pp / 2.0)]
        }
    }

    impl Formulas for TwoEras {
        fn systems(&self) -> Vec<SavedSystem> {
            vec![
                SavedSystem {
                    start: 0,
                    name: "Old".to_owned(),
                    approximate: true,
                },
                SavedSystem {
                    start: 10_000,
                    name: "New".to_owned(),
                    approximate: false,
                },
            ]
        }

        fn breaks(&self) -> Vec<i64> {
            Vec::new()
        }

        fn total(&self, best: &[f64], _: i64) -> f64 {
            best.iter().sum()
        }
    }

    fn played(md5: &str, score: u32, unix_time: i64, title: &str) -> ScannedReplay {
        ScannedReplay {
            file_name: format!("{md5}.osr"),
            header: ReplayHeader {
                mode: 0,
                version: 20190906,
                beatmap_md5: md5.into(),
                player_name: "Someone".into(),
                replay_md5: String::new(),
                count_300: 100,
                count_100: 0,
                count_50: 0,
                count_geki: 0,
                count_katu: 0,
                count_miss: 0,
                score,
                max_combo: 100,
                perfect: false,
                mods: Mods::from_bits(0),
                timestamp_ticks: unix_time * 10_000_000 + 621_355_968_000_000_000,
            },
            beatmap: Some(LocalBeatmap {
                path: PathBuf::from("Songs").join(md5),
                metadata: BeatmapMetadata {
                    title: title.to_owned(),
                    version: "Insane".to_owned(),
                    ..BeatmapMetadata::default()
                },
            }),
            pp: Some(1.0),
        }
    }

    fn ranked(md5: &str, beatmap_id: u32, beatmapset_id: u32) -> MapCatalog {
        let mut catalog = MapCatalog::default();
        catalog.insert(
            md5.to_owned(),
            MapInfo {
                beatmap_id: Some(beatmap_id),
                beatmapset_id: Some(beatmapset_id),
                status: MapStatus::Ranked,
                ranked_at: Some(0),
                outdated: false,
                checked_at: None,
            },
        );
        catalog
    }

    #[test]
    fn a_scan_becomes_a_history_that_names_its_maps() {
        let replays = [played("m", 150_000, 5_000, "Kimi no Shiranai Monogatari")];
        let saved = history(
            Path::new("/osu"),
            &replays,
            &ranked("m", 11, 22),
            &TwoEras,
            20_000,
            &mut RatedPlays::default(),
        )
        .unwrap();
        assert_eq!(saved.made_at, 20_000);
        assert_eq!(saved.first_play, Some(5_000));
        assert_eq!(saved.systems, TwoEras.systems());
        assert_eq!(saved.firsts_then.len(), 1);
        let first = &saved.firsts_then[0];
        assert_eq!((first.milestone, first.time), (100, 5_000));
        assert_eq!((first.then, first.now), (150.0, 75.0));
        assert_eq!(first.title, "Kimi no Shiranai Monogatari");
        assert_eq!(first.version, "Insane");
        assert_eq!((first.beatmap_id, first.beatmapset_id), (11, 22));
        assert!(!first.deleted && !first.overweighted);
        assert!(saved.firsts_now.is_empty());
        assert_eq!(saved.formulas, [150.0, 75.0]);
        assert_eq!(saved.reworks.len(), 1);
    }

    #[test]
    fn a_milestone_names_the_earlier_play_made_before_its_map_was_ranked() {
        let replays = [
            played("q", 180_000, 4_000, "Qualified Song"),
            played("m", 150_000, 5_000, "Kimi no Shiranai Monogatari"),
        ];
        let mut catalog = ranked("m", 11, 22);
        catalog.insert(
            "q".to_owned(),
            MapInfo {
                beatmap_id: Some(33),
                beatmapset_id: Some(44),
                status: MapStatus::Ranked,
                ranked_at: Some(4_500),
                outdated: false,
                checked_at: None,
            },
        );
        let saved = history(
            Path::new("/osu"),
            &replays,
            &catalog,
            &TwoEras,
            20_000,
            &mut RatedPlays::default(),
        )
        .unwrap();
        assert_eq!(saved.first_play, Some(5_000));
        assert_eq!(saved.formulas, [150.0, 75.0]);
        assert_eq!(saved.firsts_then.len(), 1);
        let first = &saved.firsts_then[0];
        assert_eq!((first.milestone, first.time), (100, 5_000));
        assert_eq!(first.title, "Kimi no Shiranai Monogatari");
        assert_eq!(
            first.earlier,
            Some(SavedEarlier {
                time: 4_000,
                pp: 180.0,
                title: "Qualified Song".to_owned(),
                version: "Insane".to_owned(),
            })
        );
        assert!(
            history(
                Path::new("/osu"),
                &replays[..1],
                &catalog,
                &TwoEras,
                20_000,
                &mut RatedPlays::default(),
            )
            .is_none()
        );
    }

    #[test]
    fn a_first_on_a_listed_map_is_marked_while_the_map_was_broken() {
        let replays = [played("h", 300_000, 1_593_302_400, "Hidamari no Uta")];
        let saved = history(
            Path::new("/osu"),
            &replays,
            &ranked("h", 1_945_175, 931_596),
            &TwoEras,
            1_795_000_000,
            &mut RatedPlays::default(),
        )
        .unwrap();
        assert!(saved.firsts_then[0].overweighted);
        assert!(!saved.firsts_now[0].overweighted);
    }

    #[test]
    fn firsts_saved_with_the_old_mark_still_read_as_overweighted() {
        let old = r#"{"milestone":500,"time":1593302400,"then":510.0,"now":300.0,"deleted":false,"abused":true,"title":"Hidamari no Uta","version":"Expert","beatmap_id":1945175,"beatmapset_id":931596}"#;
        let first: SavedFirst = serde_json::from_str(old).unwrap();
        assert!(first.overweighted);
        assert_eq!(first.earlier, None);
        let saved = serde_json::to_value(&first).unwrap();
        assert_eq!(saved["overweighted"], true);
        assert!(saved.get("abused").is_none());
        assert!(saved.get("earlier").is_none());
    }

    #[test]
    fn a_scan_without_rated_plays_has_no_history() {
        let replays = [played("m", 150_000, 5_000, "Song")];
        let saved = history(
            Path::new("/osu"),
            &replays,
            &MapCatalog::default(),
            &TwoEras,
            20_000,
            &mut RatedPlays::default(),
        );
        assert_eq!(saved, None);
    }

    #[test]
    fn a_scan_keeps_its_timeline() {
        let mut scan: SavedScan = serde_json::from_str(OLD_SCAN).unwrap();
        scan.timeline = Some(sample());
        let text = serde_json::to_string(&scan).unwrap();
        let back: SavedScan = serde_json::from_str(&text).unwrap();
        assert_eq!(back.timeline, Some(sample()));
    }

    #[test]
    fn an_old_scan_without_a_timeline_still_loads() {
        let scan: SavedScan = serde_json::from_str(OLD_SCAN).unwrap();
        assert_eq!(scan.timeline, None);
    }

    const OLD_SCAN: &str = r#"{"version":1,"made_at":1795478400,"player_id":7,"player_name":"Someone","include_all":false,"check_missing":false,"lost":[],"lost_total":0,"lost_ranked":0,"potential":null}"#;
}
