use losu_pp::System;

pub struct OverweightedMap {
    pub beatmap_id: u32,
    pub from: i64,
    pub until: i64,
    pub reason: &'static str,
    pub source: &'static str,
}

const SEPTEMBER_2022_NEWS: &str =
    "https://osu.ppy.sh/home/news/2022-09-30-changes-to-osu-sr-and-pp";

pub const OVERWEIGHTED_MAPS: &[OverweightedMap] = &[
    OverweightedMap {
        beatmap_id: 1_945_175,
        from: i64::MIN,
        until: System::September2022.start(),
        reason: "Hidamari no Uta [Expert] by -Keitaro: difficulty spike sections",
        source: SEPTEMBER_2022_NEWS,
    },
    OverweightedMap {
        beatmap_id: 1_741_498,
        from: i64::MIN,
        until: System::September2022.start(),
        reason: "Hidamari no Uta [Expert] by Seto Kousuke: difficulty spike sections",
        source: SEPTEMBER_2022_NEWS,
    },
    OverweightedMap {
        beatmap_id: 2_067_473,
        from: i64::MIN,
        until: System::September2022.start(),
        reason: "Hidamari no Uta remake ver. [Cellina x Satellite's Bittersweet Memories]: difficulty spike sections",
        source: SEPTEMBER_2022_NEWS,
    },
    OverweightedMap {
        beatmap_id: 3_601_629,
        from: System::November2021.start(),
        until: System::September2022.start(),
        reason: "Zan'ei [Illusion]: the velocity change bonus",
        source: SEPTEMBER_2022_NEWS,
    },
    OverweightedMap {
        beatmap_id: 2_844_649,
        from: System::October2024.start(),
        until: System::March2025.start(),
        reason: "Oshama Scramble! (IOException Edit) [Special]: missed slider ends",
        source: "https://osu.ppy.sh/home/news/2025-03-06-performance-points-star-rating-updates",
    },
    OverweightedMap {
        beatmap_id: 2_992_705,
        from: System::November2021.start(),
        until: System::July2026.start(),
        reason: "Lost Umbrella [________]: repeated acute-angle jumps",
        source: "https://osu.ppy.sh/home/news/2026-07-03-performance-points-star-rating-updates",
    },
];

pub fn overweighted_at(beatmap_id: u32, at: i64) -> bool {
    OVERWEIGHTED_MAPS
        .iter()
        .any(|map| map.beatmap_id == beatmap_id && (map.from..map.until).contains(&at))
}

#[cfg(test)]
mod tests {
    use losu_pp::System;

    use super::overweighted_at;

    #[test]
    fn a_listed_map_is_overweighted_only_while_it_was_broken() {
        let zanei = 3_601_629;
        assert!(!overweighted_at(zanei, System::November2021.start() - 1));
        assert!(overweighted_at(zanei, System::November2021.start()));
        assert!(overweighted_at(zanei, System::September2022.start() - 1));
        assert!(!overweighted_at(zanei, System::September2022.start()));
        assert!(overweighted_at(1_945_175, 1_593_302_400));
        assert!(!overweighted_at(1_945_175, System::September2022.start()));
        assert!(overweighted_at(2_844_649, System::October2024.start()));
        assert!(!overweighted_at(2_844_649, System::March2025.start()));
        assert!(overweighted_at(2_067_473, System::November2021.start()));
        assert!(!overweighted_at(2_067_473, System::September2022.start()));
        let lost_umbrella = 2_992_705;
        assert!(!overweighted_at(
            lost_umbrella,
            System::November2021.start() - 1
        ));
        assert!(overweighted_at(lost_umbrella, 1_659_691_870));
        assert!(overweighted_at(lost_umbrella, System::July2026.start() - 1));
        assert!(!overweighted_at(lost_umbrella, System::July2026.start()));
        assert!(!overweighted_at(1, 1_593_302_400));
    }
}
