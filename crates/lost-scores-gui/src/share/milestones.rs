use jiff::Timestamp;
use jiff::civil::date;
use jiff::tz::TimeZone;
use lost_scores_app::rows::thousands;
use lost_scores_app::timeline::{SavedFirst, SavedTimeline};

use crate::table::when_short;

pub const CHART_WIDTH: f32 = 924.0;
pub const CHART_HEIGHT: f32 = 190.0;
const VIEW_WIDTH: f64 = 1000.0;
const VIEW_HEIGHT: f64 = 190.0;
const LEFT: f64 = 20.0;
const RIGHT: f64 = 20.0;
const TOP: f64 = 34.0;
const BOTTOM: f64 = 8.0;
const SHOWN_REWORKS: usize = 2;

#[derive(Clone, Debug, PartialEq)]
pub struct Mark {
    pub x: f32,
    pub y: f32,
    pub label: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct MilestoneLine {
    pub pp: String,
    pub map: String,
    pub date: String,
    pub then: String,
    pub now: String,
    pub mark: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct MilestonesCard {
    pub subtitle: String,
    pub kept_path: String,
    pub all_path: String,
    pub dots: Vec<Mark>,
    pub years: Vec<Mark>,
    pub rows: Vec<MilestoneLine>,
    pub summary: String,
}

fn year_of(unix: i64) -> i16 {
    Timestamp::from_second(unix)
        .map(|time| time.to_zoned(TimeZone::UTC).year())
        .unwrap_or_default()
}

fn signed(value: f64) -> String {
    if value < 0.0 {
        format!("\u{2212}{}", thousands(-value))
    } else {
        format!("+{}", thousands(value))
    }
}

fn mark_of(first: &SavedFirst) -> String {
    [
        (first.deleted, "deleted by osu!"),
        (first.overweighted, "overweighted map"),
        (first.from_profile, "from your osu! profile"),
    ]
    .into_iter()
    .filter(|(on, _)| *on)
    .map(|(_, text)| text)
    .collect::<Vec<_>>()
    .join("  \u{b7}  ")
}

pub fn milestones_card(timeline: &SavedTimeline, zone: &TimeZone) -> Option<MilestonesCard> {
    let points = &timeline.points;
    let (first, last) = (points.first()?, points.last()?);
    if points.len() < 2 {
        return None;
    }
    let (start, end) = (first.time, last.time);
    let high = points.iter().map(|point| point.all).fold(1.0, f64::max) * 1.08;
    let vx = |at: i64| {
        LEFT + (at - start) as f64 / (end - start).max(1) as f64 * (VIEW_WIDTH - LEFT - RIGHT)
    };
    let vy = |pp: f64| TOP + (1.0 - pp / high) * (VIEW_HEIGHT - TOP - BOTTOM);
    let path = |pick: fn(&lost_scores_core::timeline::TimelinePoint) -> f64| {
        points
            .iter()
            .enumerate()
            .map(|(index, point)| {
                let command = if index == 0 { "M" } else { "L" };
                format!("{command} {:.1} {:.1}", vx(point.time), vy(pick(point)))
            })
            .collect::<Vec<_>>()
            .join(" ")
    };
    let px = |value: f64| (value / VIEW_WIDTH * f64::from(CHART_WIDTH)) as f32;
    let py = |value: f64| (value / VIEW_HEIGHT * f64::from(CHART_HEIGHT)) as f32;
    let dots = timeline
        .firsts_then
        .iter()
        .map(|milestone| {
            let near = points
                .iter()
                .min_by_key(|point| (point.time - milestone.time).abs())
                .unwrap_or(first);
            Mark {
                x: px(vx(milestone.time)),
                y: py(vy(near.kept)),
                label: milestone.milestone.to_string(),
            }
        })
        .collect();
    let years = (year_of(start) + 1..=year_of(end))
        .filter_map(|year| {
            let at = date(year, 1, 1).to_zoned(TimeZone::UTC).ok()?.timestamp();
            Some(Mark {
                x: px(vx(at.as_second())),
                y: 0.0,
                label: year.to_string(),
            })
        })
        .collect();
    let rows = timeline
        .firsts_then
        .iter()
        .map(|milestone| MilestoneLine {
            pp: milestone.milestone.to_string(),
            map: format!("{} [{}]", milestone.title, milestone.version),
            date: when_short(milestone.time, zone),
            then: thousands(milestone.then),
            now: thousands(milestone.now),
            mark: mark_of(milestone),
        })
        .collect();
    let since = year_of(timeline.first_play.unwrap_or(start));
    let peak = points.iter().map(|point| point.kept).fold(0.0, f64::max);
    let mut summary = format!("Playing since {since}  \u{b7}  peak {} pp", thousands(peak));
    if !timeline.reworks.is_empty() {
        let net: f64 = timeline
            .reworks
            .iter()
            .map(|rework| rework.after - rework.before)
            .sum();
        let mut biggest: Vec<_> = timeline.reworks.iter().collect();
        biggest.sort_by(|a, b| {
            (b.after - b.before)
                .abs()
                .total_cmp(&(a.after - a.before).abs())
        });
        let named: Vec<String> = biggest
            .iter()
            .take(SHOWN_REWORKS)
            .map(|rework| {
                let name = timeline
                    .systems
                    .get(rework.system)
                    .map_or("", |system| system.name.as_str());
                format!("{name} {}", signed(rework.after - rework.before))
            })
            .collect();
        summary.push_str(&format!(
            "  \u{b7}  reworks {} pp: {}",
            signed(net),
            named.join(", ")
        ));
    }
    Some(MilestonesCard {
        subtitle: format!("pp over time, {since} to {}", year_of(end)),
        kept_path: path(|point| point.kept),
        all_path: path(|point| point.all),
        dots,
        years,
        rows,
        summary,
    })
}

#[cfg(test)]
mod tests {
    use jiff::tz::TimeZone;
    use lost_scores_app::timeline::{SavedFirst, SavedSystem, SavedTimeline};
    use lost_scores_core::timeline::{ReworkChange, TimelinePoint};

    use super::{CHART_WIDTH, milestones_card};

    const JAN_2017: i64 = 1_483_228_800;
    const JAN_2019: i64 = 1_546_300_800;

    fn first(milestone: u32, time: i64, deleted: bool, from_profile: bool) -> SavedFirst {
        SavedFirst {
            milestone,
            time,
            then: f64::from(milestone) + 12.5,
            now: f64::from(milestone) - 20.0,
            deleted,
            overweighted: false,
            title: format!("Song {milestone}"),
            version: "Insane".to_owned(),
            beatmap_id: milestone,
            beatmapset_id: milestone * 10,
            earlier: None,
            from_profile,
        }
    }

    fn timeline() -> SavedTimeline {
        SavedTimeline {
            made_at: JAN_2019,
            first_play: Some(JAN_2017 - 100),
            systems: vec![
                SavedSystem {
                    start: 0,
                    name: "Old".to_owned(),
                    approximate: false,
                },
                SavedSystem {
                    start: JAN_2019 - 1_000,
                    name: "New".to_owned(),
                    approximate: false,
                },
            ],
            points: vec![
                TimelinePoint {
                    time: JAN_2017,
                    kept: 100.0,
                    all: 120.0,
                },
                TimelinePoint {
                    time: JAN_2019,
                    kept: 4_000.0,
                    all: 4_100.0,
                },
            ],
            reworks: vec![ReworkChange {
                system: 1,
                time: JAN_2019 - 1_000,
                before: 4_200.0,
                after: 4_000.0,
                moved: Vec::new(),
            }],
            firsts_then: vec![
                first(100, JAN_2017, false, false),
                first(200, JAN_2019, true, true),
            ],
            firsts_now: Vec::new(),
            totals_then: Vec::new(),
            totals_now: Vec::new(),
            formulas: vec![4_000.0, 3_900.0],
            fair: None,
        }
    }

    #[test]
    fn the_milestones_picture_draws_both_lines_the_firsts_and_the_years() {
        let card = milestones_card(&timeline(), &TimeZone::UTC).unwrap();
        assert!(card.kept_path.starts_with("M 20.0 "), "{}", card.kept_path);
        assert_eq!(card.kept_path.matches(" L ").count(), 1);
        assert_ne!(card.kept_path, card.all_path);
        let dots: Vec<(String, bool)> = card
            .dots
            .iter()
            .map(|dot| (dot.label.clone(), (0.0..=CHART_WIDTH).contains(&dot.x)))
            .collect();
        assert_eq!(dots, [("100".into(), true), ("200".into(), true)]);
        assert!(card.dots[0].y > card.dots[1].y);
        let years: Vec<&str> = card.years.iter().map(|year| year.label.as_str()).collect();
        assert_eq!(years, ["2018", "2019"]);
        assert_eq!(card.subtitle, "pp over time, 2016 to 2019");
    }

    #[test]
    fn the_milestones_picture_lists_each_first_with_its_marks_and_sums_up_the_reworks() {
        let card = milestones_card(&timeline(), &TimeZone::UTC).unwrap();
        let rows: Vec<(&str, &str, &str, &str, &str)> = card
            .rows
            .iter()
            .map(|row| {
                (
                    row.pp.as_str(),
                    row.map.as_str(),
                    row.then.as_str(),
                    row.now.as_str(),
                    row.mark.as_str(),
                )
            })
            .collect();
        assert_eq!(
            rows,
            [
                ("100", "Song 100 [Insane]", "113", "80", ""),
                (
                    "200",
                    "Song 200 [Insane]",
                    "213",
                    "180",
                    "deleted by osu!  \u{b7}  from your osu! profile"
                ),
            ]
        );
        assert_eq!(card.rows[0].date, "1 Jan 2017");
        assert_eq!(
            card.summary,
            "Playing since 2016  \u{b7}  peak 4,000 pp  \u{b7}  reworks \u{2212}200 pp: New \u{2212}200"
        );
    }

    #[test]
    fn a_history_of_one_point_has_no_milestones_picture() {
        let mut short = timeline();
        short.points.truncate(1);
        assert_eq!(milestones_card(&short, &TimeZone::UTC), None);
    }
}
