use std::path::PathBuf;

use losu_pp::{Map, System, stars};

fn mods(text: &str) -> u32 {
    text.as_bytes()
        .chunks(2)
        .map(|pair| match pair {
            b"EZ" => 2,
            b"HD" => 8,
            b"HR" => 16,
            b"DT" => 64,
            b"HT" => 256,
            b"NC" => 512 | 64,
            b"FL" => 1024,
            _ => 0,
        })
        .fold(0, |all, bit| all | bit)
}

fn systems(news: &str) -> Option<(System, System, f64, f64)> {
    Some(match news {
        "2019-02-05" => (System::May2018, System::February2019, 0.02, 0.01),
        "2021-11-09" => (System::July2021, System::November2021, 0.15, 0.35),
        "2024-10-28" => (System::September2022, System::October2024, 0.01, 0.02),
        "2025-03-06" => (System::October2024, System::March2025, 0.01, 0.01),
        "2025-10-29" => (System::March2025, System::October2025, 0.01, 0.02),
        "2026-07-03" => (System::October2025, System::July2026, 0.02, 0.06),
        _ => return None,
    })
}

#[test]
#[ignore = "needs the news examples in LOSU_NEWS_EXAMPLES and their maps in LOSU_NEWS_MAPS"]
fn star_ratings_match_the_examples_in_the_osu_news() {
    let (Some(list), Some(maps)) = (
        std::env::var_os("LOSU_NEWS_EXAMPLES"),
        std::env::var_os("LOSU_NEWS_MAPS").map(PathBuf::from),
    ) else {
        return;
    };
    let examples: Vec<serde_json::Value> =
        serde_json::from_str(&std::fs::read_to_string(list).unwrap()).unwrap();
    let mut checked = 0;
    for example in &examples {
        let news = example["news"].as_str().unwrap();
        let Some((before, after, before_slack, after_slack)) = systems(news) else {
            continue;
        };
        let id = example["beatmap_id"].as_u64().unwrap();
        let map = Map::from_path(maps.join(format!("{id}.osu"))).unwrap();
        let bits = mods(example["mods"].as_str().unwrap());
        let got_before = stars(before, &map, bits);
        let got_after = stars(after, &map, bits);
        let want_before = example["before"].as_f64().unwrap();
        let want_after = example["after"].as_f64().unwrap();
        println!(
            "{news} {id} before {got_before:.3} ({want_before}) after {got_after:.3} ({want_after})"
        );
        assert!(
            (got_before - want_before).abs() <= before_slack,
            "{news} {id} before {got_before} vs {want_before}"
        );
        assert!(
            (got_after - want_after).abs() <= after_slack,
            "{news} {id} after {got_after} vs {want_after}"
        );
        checked += 1;
    }
    assert_eq!(checked, examples.len());
}
