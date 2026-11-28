use losu_pp::{BONUS_CHANGE, Map, Score, System, bonus_pp, performance, total_pp};

const MAP: &str = "osu file format v14

[General]
Mode: 0

[Difficulty]
HPDrainRate:5
CircleSize:4
OverallDifficulty:8
ApproachRate:9
SliderMultiplier:1.4
SliderTickRate:1

[TimingPoints]
0,400,4,2,0,100,1,0

[HitObjects]
100,100,1000,1,0,0:0:0:0:
400,100,1400,1,0,0:0:0:0:
400,300,1800,1,0,0:0:0:0:
100,300,2200,1,0,0:0:0:0:
256,192,2600,2,0,L|456:192,1,200
";

const TOUCH_DEVICE: u32 = 1 << 2;

fn map() -> Map {
    Map::from_bytes(MAP.as_bytes()).unwrap()
}

fn score(mods: u32) -> Score {
    Score {
        mods,
        max_combo: 7,
        n300: 5,
        ..Score::default()
    }
}

#[test]
fn systems_start_in_the_order_of_their_reworks() {
    for pair in System::ALL.windows(2) {
        assert!(
            pair[0].start() < pair[1].start(),
            "{:?} {:?}",
            pair[0],
            pair[1]
        );
        assert_eq!(System::at(pair[1].start()), Some(pair[1]));
        assert_eq!(System::at(pair[1].start() - 1), Some(pair[0]));
    }
    assert_eq!(System::ALL.last(), Some(&System::live()));
}

#[test]
fn there_is_no_pp_system_before_ppv2() {
    assert_eq!(System::at(System::Launch2014.start() - 1), None);
    assert_eq!(
        System::at(System::Launch2014.start()),
        Some(System::Launch2014)
    );
}

#[test]
fn only_the_systems_before_the_open_source_formula_are_approximate() {
    let approximate: Vec<System> = System::ALL
        .into_iter()
        .filter(|system| system.approximate())
        .collect();
    assert_eq!(
        approximate,
        [
            System::Launch2014,
            System::July2014,
            System::February2015,
            System::April2015
        ]
    );
}

#[test]
fn every_system_gives_pp_for_a_ranked_play() {
    let map = map();
    for system in System::ALL {
        let pp = performance(system, &map, &score(0));
        assert!(pp > 0.0, "{system:?} gave {pp}");
    }
}

#[test]
fn relax_autoplay_and_autopilot_give_no_pp_in_any_system() {
    let map = map();
    for system in System::ALL {
        for mods in [1 << 7, 1 << 11, 1 << 13] {
            assert_eq!(
                performance(system, &map, &score(mods)),
                0.0,
                "{system:?} mods {mods}"
            );
        }
    }
}

#[test]
fn the_touch_device_penalty_starts_in_december_2017() {
    let map = map();
    let before = performance(System::April2015, &map, &score(TOUCH_DEVICE));
    let after = performance(System::December2017, &map, &score(TOUCH_DEVICE));
    assert_ne!(after, before);
    assert_eq!(
        performance(System::April2015, &map, &score(0)),
        performance(System::December2017, &map, &score(0))
    );
}

#[test]
fn the_live_system_is_the_formula_the_program_uses() {
    let live_map = rosu_pp_live::Beatmap::from_bytes(MAP.as_bytes()).unwrap();
    let direct = rosu_pp_live::Performance::new(&live_map)
        .mods(0)
        .lazer(false)
        .combo(7)
        .n300(5)
        .n100(0)
        .n50(0)
        .misses(0)
        .calculate()
        .pp();
    assert_eq!(performance(System::live(), &map(), &score(0)), direct);
}

#[test]
fn bonus_pp_follows_the_formula_of_its_time() {
    let before = bonus_pp(100, BONUS_CHANGE - 1);
    let after = bonus_pp(100, BONUS_CHANGE);
    assert!((before - 24.27).abs() < 0.01, "{before}");
    assert!((after - 164.26).abs() < 0.01, "{after}");
    assert_eq!(bonus_pp(5000, BONUS_CHANGE), bonus_pp(1000, BONUS_CHANGE));
    assert_eq!(bonus_pp(0, BONUS_CHANGE), 0.0);
}

#[test]
fn total_pp_weights_the_best_plays_first() {
    let total = total_pp(&[100.0, 200.0], BONUS_CHANGE);
    assert!(
        (total - (200.0 + 95.0 + bonus_pp(2, BONUS_CHANGE))).abs() < 1e-9,
        "{total}"
    );
}

#[test]
fn a_rating_gives_the_pp_and_the_stars_of_every_system_from_one_count() {
    let map = map();
    for mods in [0, 64 | 16] {
        let play = score(mods);
        for system in System::ALL {
            let rated = losu_pp::rated(system, &map, &play);
            assert_eq!(rated.pp, performance(system, &map, &play), "{system:?}");
            assert_eq!(
                rated.stars,
                losu_pp::stars(system, &map, mods),
                "{system:?}"
            );
        }
    }
    let live = losu_pp::rated(System::July2026, &map, &score(0));
    assert_eq!(live.max_combo, Some(7));
    assert_eq!(
        losu_pp::rated(System::Launch2014, &map, &score(0)).max_combo,
        None
    );
}

#[test]
fn a_play_with_mods_osu_does_not_rank_still_has_stars_but_no_pp() {
    let rated = losu_pp::rated(System::July2026, &map(), &score(128));
    assert_eq!(rated.pp, 0.0);
    assert!(rated.stars > 0.0);
}

#[test]
fn every_system_says_what_it_changed_rather_than_its_month() {
    let months = [
        "January",
        "February",
        "March",
        "April",
        "May",
        "June",
        "July",
        "August",
        "September",
        "October",
        "November",
        "December",
    ];
    for system in System::ALL {
        let name = system.name();
        assert!(!months.iter().any(|month| name.contains(month)), "{name}");
    }
    assert_eq!(System::October2024.name(), "Combo scaling removal");
    assert_eq!(System::July2026.name(), "Reading skill");
}
