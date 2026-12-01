const LONG_NUMBERS_SINCE: i64 = 1_405_900_800;
const LEAST_OF_OSU: i64 = 1_000_000_000;
const JULY_2016: i64 = 1_467_331_200;
const KEPT_BEFORE_JULY_2016: i64 = 2_200_000_000;
const KEPT_IN_JULY_2016: i64 = 3_200_000_000;
const KEPT_PER_SECOND: i64 = 21;

pub fn from_another_server(id: i64, unix_time: i64) -> bool {
    unix_time >= LONG_NUMBERS_SINCE && id > 0 && id < LEAST_OF_OSU
}

pub fn page(id: i64, unix_time: i64) -> Option<String> {
    let kept = id > 0 && id < kept_until(unix_time) && !from_another_server(id, unix_time);
    kept.then(|| format!("osu/{id}"))
}

fn kept_until(unix_time: i64) -> i64 {
    if unix_time < LONG_NUMBERS_SINCE {
        i64::MAX
    } else if unix_time < JULY_2016 {
        KEPT_BEFORE_JULY_2016
    } else {
        (unix_time - JULY_2016)
            .saturating_mul(KEPT_PER_SECOND)
            .saturating_add(KEPT_IN_JULY_2016)
    }
}

#[cfg(test)]
mod tests {
    use super::{from_another_server, page};

    const JULY_2014: i64 = 1_405_900_800;
    const JULY_2016: i64 = 1_468_066_021;
    const DECEMBER_2017: i64 = 1_512_345_600;
    const MAY_2020: i64 = 1_590_364_800;
    const OCTOBER_2024: i64 = 1_728_518_400;
    const JULY_2025: i64 = 1_753_142_400;
    const OCTOBER_2026: i64 = 1_792_000_000;

    #[test]
    fn a_number_far_below_the_numbers_of_osu_comes_from_another_server() {
        for (id, time) in [
            (1, JULY_2014),
            (6_104_387, DECEMBER_2017),
            (49_009_091, MAY_2020),
            (85_412_347, JULY_2025),
            (999_999_999, OCTOBER_2026),
        ] {
            assert!(from_another_server(id, time), "{id} at {time}");
            assert_eq!(page(id, time), None, "{id} at {time}");
        }
    }

    #[test]
    fn the_numbers_of_osu_and_plays_without_a_number_stay() {
        for (id, time) in [
            (1_000_000_000, JULY_2014),
            (2_142_215_437, JULY_2016),
            (4_860_971_815, JULY_2016),
            (3_060_000_000, MAY_2020),
            (11_795_144_401, MAY_2020),
            (5_088_410_659, OCTOBER_2026),
            (27_395_268_262, OCTOBER_2026),
            (0, MAY_2020),
            (-1, MAY_2020),
        ] {
            assert!(!from_another_server(id, time), "{id} at {time}");
        }
    }

    #[test]
    fn before_replays_carried_long_numbers_a_small_one_says_nothing() {
        assert!(!from_another_server(6_104_387, JULY_2014 - 1));
        assert_eq!(
            page(6_104_387, JULY_2014 - 1).as_deref(),
            Some("osu/6104387")
        );
    }

    #[test]
    fn only_a_score_osu_kept_has_a_page() {
        for (id, time) in [
            (1_760_000_000, JULY_2014),
            (2_142_215_437, JULY_2016),
            (3_060_000_000, MAY_2020),
            (4_700_000_000, OCTOBER_2024),
            (5_088_410_659, OCTOBER_2026),
        ] {
            assert_eq!(page(id, time), Some(format!("osu/{id}")), "{id} at {time}");
        }
        for (id, time) in [
            (4_807_167_612, JULY_2016),
            (6_091_272_902, DECEMBER_2017),
            (11_795_144_401, MAY_2020),
            (25_138_850_089, OCTOBER_2024),
            (27_395_268_262, OCTOBER_2026),
            (0, MAY_2020),
            (-1, MAY_2020),
        ] {
            assert_eq!(page(id, time), None, "{id} at {time}");
        }
    }

    #[test]
    fn the_line_between_kept_and_passing_scores_never_falls() {
        let mut last = 0;
        for month in 0..240 {
            let time = JULY_2014 + month * 2_629_746;
            let end = super::kept_until(time);
            assert!(end >= last, "{time}");
            last = end;
        }
        assert_eq!(super::kept_until(i64::MAX), i64::MAX);
    }
}
