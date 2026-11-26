use std::path::Path;

use lost_scores_core::timeline::Rater;
use losu_pp::{BONUS_CHANGE, Map, Score, System, VERSION, performance, total_pp};
use osu_formats::ReplayHeader;

use crate::timeline::{Formulas, SavedSystem};

pub struct Losu;

impl Rater for Losu {
    type Map = Map;

    fn formulas(&self) -> String {
        format!("losu-pp {VERSION}, {} systems", System::ALL.len())
    }

    fn load(&self, path: &Path) -> Option<Map> {
        Map::from_path(path).ok()
    }

    fn rate(&self, map: &Map, header: &ReplayHeader) -> Vec<Option<f64>> {
        let score = Score {
            mods: header.mods.bits(),
            max_combo: u32::from(header.max_combo),
            n300: u32::from(header.count_300),
            n100: u32::from(header.count_100),
            n50: u32::from(header.count_50),
            misses: u32::from(header.count_miss),
            legacy_total_score: Some(header.score),
        };
        System::ALL
            .iter()
            .map(|system| Some(performance(*system, map, &score)))
            .collect()
    }
}

impl Formulas for Losu {
    fn systems(&self) -> Vec<SavedSystem> {
        System::ALL
            .iter()
            .map(|system| SavedSystem {
                start: system.start(),
                name: system.name().to_owned(),
                approximate: system.approximate(),
            })
            .collect()
    }

    fn breaks(&self) -> Vec<i64> {
        vec![BONUS_CHANGE]
    }

    fn total(&self, best: &[f64], at: i64) -> f64 {
        total_pp(best, at)
    }
}

#[cfg(test)]
mod tests {
    use losu_pp::{BONUS_CHANGE, bonus_pp};

    use super::Losu;
    use crate::timeline::Formulas;

    #[test]
    fn the_total_counts_the_bonus_of_its_date() {
        let best = vec![100.0; 1_000];
        let before = Losu.total(&best, BONUS_CHANGE - 1);
        let after = Losu.total(&best, BONUS_CHANGE);
        let gained = bonus_pp(1_000, BONUS_CHANGE) - bonus_pp(1_000, BONUS_CHANGE - 1);
        assert!(gained > 100.0, "{gained}");
        assert!((after - before - gained).abs() < 1e-9, "{before} {after}");
        assert_eq!(Losu.breaks(), [BONUS_CHANGE]);
    }
}
