use jiff::Timestamp;
use jiff::civil::date;
use jiff::tz::TimeZone;
use lost_scores_app::rows::thousands;
use lost_scores_app::timeline::{SavedFirst, SavedTimeline};

use crate::table::when_short;
use crate::timeline_view::medals;

pub const CHART_WIDTH: f32 = 924.0;
pub const CHART_HEIGHT: f32 = 190.0;
const LEFT: f64 = 20.0;
const RIGHT: f64 = 20.0;
const TOP: f64 = 34.0;
const BOTTOM: f64 = 8.0;
const SHOWN_REWORKS: usize = 2;
const LABEL_GAP: f32 = 44.0;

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
    if value.abs() < 0.5 {
        "0".to_owned()
    } else if value < 0.0 {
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
        LEFT + (at - start) as f64 / (end - start).max(1) as f64
            * (f64::from(CHART_WIDTH) - LEFT - RIGHT)
    };
    let vy = |pp: f64| TOP + (1.0 - pp / high) * (f64::from(CHART_HEIGHT) - TOP - BOTTOM);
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
    let kept_at = |time: i64| {
        let after = points.partition_point(|point| point.time <= time);
        match (
            after.checked_sub(1).map(|index| &points[index]),
            points.get(after),
        ) {
            (Some(before), Some(next)) => {
                let share = (time - before.time) as f64 / (next.time - before.time) as f64;
                before.kept + (next.kept - before.kept) * share
            }
            (Some(before), None) => before.kept,
            (None, _) => first.kept,
        }
    };
    let place = |time: i64| (vx(time) as f32, vy(kept_at(time)) as f32);
    let mut dots: Vec<Mark> = Vec::new();
    for medal in medals(&timeline.firsts_then, &place).0 {
        let mark = Mark {
            x: medal.x,
            y: medal.y,
            label: medal.text,
        };
        match dots.last_mut() {
            Some(last) if mark.x - last.x < LABEL_GAP => *last = mark,
            _ => dots.push(mark),
        }
    }
    let years = (year_of(start) + 1..=year_of(end))
        .filter_map(|year| {
            let at = date(year, 1, 1).to_zoned(TimeZone::UTC).ok()?.timestamp();
            Some(Mark {
                x: vx(at.as_second()) as f32,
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
    let mut biggest: Vec<_> = timeline
        .reworks
        .iter()
        .filter(|rework| (rework.after - rework.before).abs() >= 0.5)
        .collect();
    if !biggest.is_empty() {
        let net: f64 = timeline
            .reworks
            .iter()
            .map(|rework| rework.after - rework.before)
            .sum();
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
        subtitle: format!("pp over time, {} to {}", year_of(start), year_of(end)),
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
            regains: Vec::new(),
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
        assert_eq!(card.subtitle, "pp over time, 2017 to 2019");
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
    fn reworks_that_moved_less_than_half_a_pp_stay_out_of_the_summary() {
        let mut history = timeline();
        history.reworks[0].after = history.reworks[0].before - 0.3;
        let card = milestones_card(&history, &TimeZone::UTC).unwrap();
        assert_eq!(card.summary, "Playing since 2016  \u{b7}  peak 4,000 pp");
        let mut even = timeline();
        let mut gain = even.reworks[0].clone();
        gain.after = gain.before + 99.9;
        even.reworks[0].after = even.reworks[0].before - 100.2;
        even.reworks.push(gain);
        let card = milestones_card(&even, &TimeZone::UTC).unwrap();
        assert_eq!(
            card.summary,
            "Playing since 2016  \u{b7}  peak 4,000 pp  \u{b7}  reworks 0 pp: New \u{2212}100, New +100"
        );
    }

    #[test]
    fn a_history_of_one_point_has_no_milestones_picture() {
        let mut short = timeline();
        short.points.truncate(1);
        assert_eq!(milestones_card(&short, &TimeZone::UTC), None);
    }

    fn labels(card: &super::MilestonesCard) -> Vec<&str> {
        card.dots.iter().map(|dot| dot.label.as_str()).collect()
    }

    #[test]
    fn firsts_reached_on_one_day_share_one_dot_with_the_highest_milestone() {
        let mut history = timeline();
        history.firsts_then = vec![
            first(100, JAN_2017 + 1_000, false, false),
            first(200, JAN_2017 + 1_000, false, false),
            first(300, JAN_2017 + 1_000, false, false),
        ];
        let card = milestones_card(&history, &TimeZone::UTC).unwrap();
        assert_eq!(labels(&card), ["300"]);
        assert_eq!(card.rows.len(), 3);
    }

    #[test]
    fn dots_too_close_to_read_keep_the_later_milestone() {
        let mut history = timeline();
        history.firsts_then = vec![
            first(100, JAN_2017, false, false),
            first(200, JAN_2017 + 3 * 86_400, false, false),
            first(300, JAN_2019, false, false),
        ];
        let card = milestones_card(&history, &TimeZone::UTC).unwrap();
        assert_eq!(labels(&card), ["200", "300"]);
    }

    #[test]
    fn a_dot_between_two_points_sits_on_the_segment_joining_them() {
        let mut history = timeline();
        history.firsts_then = vec![first(100, (JAN_2017 + JAN_2019) / 2, false, false)];
        let card = milestones_card(&history, &TimeZone::UTC).unwrap();
        let high = 4_100.0 * 1.08;
        let middle = super::TOP
            + (1.0 - 2_050.0 / high)
                * (f64::from(super::CHART_HEIGHT) - super::TOP - super::BOTTOM);
        assert!(
            (f64::from(card.dots[0].y) - middle).abs() < 0.01,
            "{} against {middle}",
            card.dots[0].y
        );
    }
}
