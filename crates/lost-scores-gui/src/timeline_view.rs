use jiff::Timestamp;
use jiff::tz::TimeZone;
use lost_scores_app::rows::thousands;
use lost_scores_app::timeline::{MonthPlays, SavedFirst, SavedSystem, SavedTimeline};
use lost_scores_core::lost::SCORE_V1_END;
use lost_scores_core::timeline::{Moved, ReworkChange, TotalMark};

use crate::share::milestones::{AGAIN_LETTER, FIRST_LETTER, Taken, place as share_place};
use crate::table::{month_year, when_short};

pub const VIEW_WIDTH: f64 = 1000.0;
const MONTH: i64 = 31 * 86_400;
const MONTH_MIDDLE: i64 = 15 * 86_400;
pub const CHART_HEIGHT: f64 = 350.0;
pub const LOST_HEIGHT: f64 = 90.0;
const PLOT_PX: f64 = 680.0;
const PLOT_RATIO: f64 = 0.35;
const BEFORE_PLAYS: &str = "Before your first play";
const EARLIER_FORMULA: &str = "Before your first play: the change is what this formula does to your plays of today, against the formula before it";
const APPROXIMATE: &str =
    "\u{2248} This formula is rebuilt from what is known about it; no open code of it exists";
const YEAR: f64 = 365.25 * 86_400.0;

#[derive(Clone, Debug, PartialEq)]
pub struct Tick {
    pub at: f32,
    pub text: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Mark {
    pub x: f32,
    pub up: bool,
    pub text: String,
    pub left: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Medal {
    pub x: f32,
    pub y: f32,
    pub text: String,
    pub side: i32,
    pub again: bool,
    pub first: Option<usize>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct HoverPoint {
    pub x: f32,
    pub kept_y: f32,
    pub lost_y: f32,
    pub head: String,
    pub lost: String,
    pub all: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Kpi {
    pub label: String,
    pub value: String,
    pub note: String,
    pub tone: i32,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Bar {
    pub label: String,
    pub value: f32,
    pub up: bool,
    pub text: String,
    pub tone: i32,
    pub tip: String,
    pub pp: String,
    pub best: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct FirstRow {
    pub pp: String,
    pub map: String,
    pub date: String,
    pub values: String,
    pub gap: String,
    pub deleted: bool,
    pub overweighted: bool,
    pub beatmap_id: u32,
    pub beatmapset_id: u32,
    pub earlier: String,
    pub earlier_tip: String,
    pub from_profile: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TotalRow {
    pub label: String,
    pub date: String,
    pub gap: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ChartView {
    pub kept: String,
    pub plays: String,
    pub lost_line: String,
    pub lost_area: String,
    pub has_lost: bool,
    pub lost_now: String,
    pub lost_now_y: f32,
    pub y_ticks: Vec<Tick>,
    pub x_ticks: Vec<Tick>,
    pub reworks: Vec<Mark>,
    pub cutoff: f32,
    pub stub: String,
    pub medals: Vec<Medal>,
    pub hover: Vec<HoverPoint>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TimelineView {
    pub chart: ChartView,
    pub spark: String,
    pub since: String,
    pub summary_pp: String,
    pub summary_lost: String,
    pub kpis: Vec<Kpi>,
    pub rework_title: String,
    pub rework_note: String,
    pub rework_bars: Vec<Bar>,
    pub firsts_then: Vec<FirstRow>,
    pub firsts_now: Vec<FirstRow>,
    pub totals_then: Vec<TotalRow>,
    pub totals_now: Vec<TotalRow>,
}

pub fn signed(value: f64) -> String {
    let rounded = value.round();
    if rounded > 0.0 {
        format!("+{}", thousands(rounded))
    } else if rounded < 0.0 {
        format!("\u{2212}{}", thousands(-rounded))
    } else {
        "0".to_owned()
    }
}

pub fn gap_text(previous: Option<i64>, at: i64) -> String {
    let Some(previous) = previous else {
        return String::new();
    };
    let days = (at - previous) as f64 / 86_400.0;
    if days < 1.0 {
        return "same day".to_owned();
    }
    if days < 45.0 {
        return format!("+{days:.0} d");
    }
    let months = (days / 30.44).round() as i64;
    match (months / 12, months % 12) {
        (0, months) => format!("+{months} mo"),
        (years, 0) => format!("+{years} y"),
        (years, months) => format!("+{years} y {months} mo"),
    }
}

pub fn y_axis(peak: f64, first: f64) -> (f64, f64, Vec<Tick>) {
    let mut floor = if first > 0.35 * peak {
        first * 0.92
    } else {
        0.0
    };
    let steps = [1.0, 2.0, 2.5, 5.0];
    let step = (1..6)
        .flat_map(|power| steps.iter().map(move |m| m * 10f64.powi(power)))
        .find(|step| (peak - (floor / step).floor() * step) / step <= 3.0)
        .unwrap_or(100_000.0);
    floor = (floor / step).floor() * step;
    let count = ((peak - floor) / step).ceil().max(1.0) as usize;
    let top = floor + count as f64 * step;
    let compact = top >= 10_000.0;
    let label = |value: f64| {
        if value == 0.0 {
            "0".to_owned()
        } else if compact {
            let thousands_of = value / 1000.0;
            if thousands_of.fract() == 0.0 {
                format!("{thousands_of:.0}K")
            } else {
                format!("{thousands_of}K")
            }
        } else {
            thousands(value)
        }
    };
    let ticks = (0..=count)
        .map(|index| Tick {
            at: (1.0 - index as f64 / count as f64) as f32,
            text: label(floor + index as f64 * step),
        })
        .collect();
    (floor, top, ticks)
}

fn rework_label(time: i64, name: &str) -> String {
    let month = Timestamp::from_second(time)
        .map(|at| at.to_zoned(TimeZone::UTC).strftime("%B %Y").to_string())
        .unwrap_or_default();
    if name.is_empty() || name == month {
        month_year(time, &TimeZone::UTC)
    } else {
        format!("{} \u{b7} {name}", month_year(time, &TimeZone::UTC))
    }
}

fn year_start(year: i64) -> i64 {
    civil_to_unix(year, 1, 1)
}

fn civil_to_unix(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let shifted = if month > 2 { month - 3 } else { month + 9 };
    let day_of_year = (153 * shifted + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    (era * 146_097 + day_of_era - 719_468) * 86_400
}

fn year_of(unix: i64) -> i64 {
    Timestamp::from_second(unix).map_or(1970, |time| i64::from(time.to_zoned(TimeZone::UTC).year()))
}

pub fn x_ticks(from: i64, to: i64) -> Vec<Tick> {
    let span = (to - from) as f64;
    let at = |unix: i64| ((unix - from) as f64 / span) as f32;
    let mut raw = Vec::new();
    if span / YEAR >= 3.0 {
        let every = if span / YEAR >= 13.0 { 2 } else { 1 };
        let mut year = year_of(from) + 1;
        while year_start(year) < to {
            if year % every == 0 {
                raw.push((at(year_start(year)), year.to_string()));
            }
            year += 1;
        }
    } else {
        let mut year = year_of(from);
        let mut month = 1;
        while civil_to_unix(year, month, 1) <= from {
            month += 1;
            if month == 13 {
                year += 1;
                month = 1;
            }
        }
        let mut shown_year = None;
        while civil_to_unix(year, month, 1) < to {
            if matches!(month, 1 | 4 | 7 | 10) {
                let name = month_year(civil_to_unix(year, month, 1), &TimeZone::UTC);
                let mut parts = name.split(' ');
                let short = parts.next().unwrap_or_default().to_owned();
                let text = if shown_year == Some(year) {
                    short
                } else {
                    name
                };
                shown_year = Some(year);
                raw.push((at(civil_to_unix(year, month, 1)), text));
            }
            month += 1;
            if month == 13 {
                year += 1;
                month = 1;
            }
        }
    }
    let mut ticks: Vec<Tick> = Vec::new();
    for (position, text) in raw {
        if !(0.02..=0.98).contains(&position) {
            continue;
        }
        if ticks
            .last()
            .is_some_and(|last| f64::from(position - last.at) * PLOT_PX < 56.0)
        {
            continue;
        }
        ticks.push(Tick { at: position, text });
    }
    ticks
}

fn path(points: &[(f64, f64)]) -> String {
    points
        .iter()
        .enumerate()
        .map(|(index, (x, y))| format!("{} {x:.1} {y:.1}", if index == 0 { "M" } else { "L" }))
        .collect::<Vec<_>>()
        .join(" ")
}

fn closed(points: &[(f64, f64)], bottom: f64) -> String {
    match (points.first(), points.last()) {
        (Some(first), Some(last)) => format!(
            "{} L {:.1} {bottom:.1} L {:.1} {bottom:.1} Z",
            path(points),
            last.0,
            first.0
        ),
        _ => String::new(),
    }
}

fn approximate_at(systems: &[SavedSystem], at: i64) -> bool {
    let index = systems
        .iter()
        .rposition(|system| at >= system.start)
        .unwrap_or(0);
    systems.get(index).is_some_and(|system| system.approximate)
}

fn about(approximate: bool) -> &'static str {
    if approximate { "\u{2248}" } else { "" }
}

pub fn first_rows(
    firsts: &[SavedFirst],
    systems: &[SavedSystem],
    zone: &TimeZone,
) -> Vec<FirstRow> {
    let mut previous = None;
    firsts
        .iter()
        .map(|first| {
            let row = FirstRow {
                pp: first.milestone.to_string(),
                map: format!("{} [{}]", first.title, first.version),
                date: when_short(first.time, zone),
                values: format!(
                    "{}{} then \u{b7} {} now",
                    about(approximate_at(systems, first.time)),
                    thousands(first.then),
                    thousands(first.now)
                ),
                gap: gap_text(previous, first.time),
                deleted: first.deleted,
                overweighted: first.overweighted,
                beatmap_id: first.beatmap_id,
                beatmapset_id: first.beatmapset_id,
                earlier: first.earlier.as_ref().map_or_else(String::new, |earlier| {
                    format!("earlier: {}", when_short(earlier.time, zone))
                }),
                earlier_tip: first.earlier.as_ref().map_or_else(String::new, |earlier| {
                    format!(
                        "{} pp on {} [{}] on {}. The map was not ranked yet, so osu! did not count it.",
                        thousands(earlier.pp),
                        earlier.title,
                        earlier.version,
                        when_short(earlier.time, zone)
                    )
                }),
                from_profile: first.from_profile,
            };
            previous = Some(first.time);
            row
        })
        .collect()
}

pub fn total_rows(
    marks: &[TotalMark],
    approximate: &dyn Fn(i64) -> bool,
    zone: &TimeZone,
) -> Vec<TotalRow> {
    let mut previous = None;
    marks
        .iter()
        .map(|mark| {
            let row = TotalRow {
                label: format!("{}K", mark.milestone / 1000),
                date: format!(
                    "{}{}",
                    about(approximate(mark.time)),
                    when_short(mark.time, zone)
                ),
                gap: gap_text(previous, mark.time),
            };
            previous = Some(mark.time);
            row
        })
        .collect()
}

fn moved_tip(moved: &[Moved]) -> String {
    if moved.is_empty() {
        return String::new();
    }
    let lines: String = moved
        .iter()
        .map(|play| {
            format!(
                "\n{}: {} \u{2192} {}",
                moved_name(play, moved),
                thousands(play.before),
                thousands(play.after)
            )
        })
        .collect();
    format!("Moved most:{lines}")
}

fn moved_name(play: &Moved, all: &[Moved]) -> String {
    let namesakes = all
        .iter()
        .filter(|other| other.title == play.title && other.version == play.version)
        .count();
    if namesakes > 1 && !play.creator.is_empty() {
        format!("{} ({}) [{}]", play.title, play.creator, play.version)
    } else {
        format!("{} [{}]", play.title, play.version)
    }
}

pub fn chart_marks(
    firsts: &[SavedFirst],
    regains: &[SavedFirst],
    place: &dyn Fn(i64) -> (f32, f32),
) -> Vec<Medal> {
    let height = PLOT_PX * PLOT_RATIO;
    let mut taken = Taken::default();
    let mut out = Vec::new();
    for (list, again) in [(firsts, false), (regains, true)] {
        let mut order: Vec<usize> = (0..list.len()).collect();
        order.sort_by_key(|index| std::cmp::Reverse(list[*index].milestone));
        let mut moments = std::collections::HashSet::new();
        for index in order {
            let first = &list[index];
            if !moments.insert(first.time) {
                continue;
            }
            let (x, y) = place(first.time);
            let text = if again {
                format!("{} again", first.milestone)
            } else {
                first.milestone.to_string()
            };
            let letter = if again { AGAIN_LETTER } else { FIRST_LETTER };
            let width = letter * text.chars().count() as f64;
            let at = (f64::from(x) * PLOT_PX, f64::from(y) * height);
            let side = share_place(&mut taken, at, width, height, 0.0);
            out.push(Medal {
                x,
                y,
                text: if side.is_some() { text } else { String::new() },
                side: side.unwrap_or_default() as i32,
                again,
                first: (!again).then_some(index),
            });
        }
    }
    out.sort_by(|a, b| a.x.total_cmp(&b.x));
    out
}

pub fn view(timeline: &SavedTimeline, zone: &TimeZone) -> Option<TimelineView> {
    let first_replay = timeline.first_play;
    let first = timeline.points.first()?;
    let last = timeline.points.last()?;
    let from = first.time;
    let to = timeline.made_at.max(last.time + 1);
    let peak_kept = timeline
        .points
        .iter()
        .map(|point| point.kept)
        .fold(0.0, f64::max);
    let months: Vec<&MonthPlays> = timeline
        .playcounts
        .iter()
        .filter(|month| month.time + MONTH > from && month.time <= to)
        .collect();
    let busiest = months
        .iter()
        .map(|month| f64::from(month.count))
        .fold(0.0, f64::max);
    let base = if busiest > 0.0 { 0.0 } else { first.kept };
    let (floor, top, y_ticks) = y_axis(peak_kept.max(busiest) * 1.03, base);
    let fx = |unix: i64| (unix - from) as f64 / (to - from) as f64 * VIEW_WIDTH;
    let fy = |value: f64| CHART_HEIGHT - (value - floor) / (top - floor) * CHART_HEIGHT;
    let kept: Vec<(f64, f64)> = timeline
        .points
        .iter()
        .map(|point| (fx(point.time), fy(point.kept)))
        .collect();
    let plays: Vec<(f64, f64)> = months
        .iter()
        .map(|month| {
            (
                fx((month.time + MONTH_MIDDLE).clamp(from, to)),
                fy(f64::from(month.count)),
            )
        })
        .collect();
    let lost: Vec<(i64, f64)> = timeline
        .points
        .iter()
        .map(|point| (point.time, (point.all - point.kept).max(0.0)))
        .collect();
    let lost_peak = lost.iter().map(|(_, value)| *value).fold(0.0, f64::max);
    let has_lost = lost_peak > 0.5;
    let lost_top = (lost_peak * 1.1).max(1.0);
    let fl = |value: f64| LOST_HEIGHT - value / lost_top * (LOST_HEIGHT - 6.0);
    let lost_points: Vec<(f64, f64)> = lost
        .iter()
        .map(|(time, value)| (fx(*time), fl(*value)))
        .collect();
    let lost_now = lost.last().map_or(0.0, |(_, value)| *value);
    let on_line = |unix: i64| {
        let x = fx(unix.max(from));
        let after = kept.partition_point(|point| point.0 < x);
        let y = match (
            after.checked_sub(1).map(|index| kept[index]),
            kept.get(after),
        ) {
            (Some((x0, y0)), Some(&(x1, y1))) if x1 > x0 => y0 + (y1 - y0) * (x - x0) / (x1 - x0),
            (_, Some(&(_, y1))) => y1,
            (Some((_, y0)), None) => y0,
            (None, None) => CHART_HEIGHT,
        };
        ((x / VIEW_WIDTH) as f32, (y / CHART_HEIGHT) as f32)
    };
    let medals = chart_marks(&timeline.firsts_then, &timeline.regains, &on_line);
    let changes: Vec<(f64, f64, bool, String, i64, bool)> = timeline
        .reworks
        .iter()
        .filter(|change| (change.after - change.before).abs() >= 0.5)
        .map(|change| {
            let name = timeline
                .systems
                .get(change.system)
                .map_or_else(String::new, |system| system.name.clone());
            let approximate = change
                .system
                .checked_sub(1)
                .and_then(|before| timeline.systems.get(before))
                .is_some_and(|system| system.approximate);
            (
                fx(change.time) / VIEW_WIDTH,
                change.after - change.before,
                change.after > change.before,
                name,
                change.time,
                approximate,
            )
        })
        .collect();
    let mut merged: Vec<(f64, f64, bool)> = Vec::new();
    for (x, delta, up, _, _, _) in &changes {
        match merged.last_mut() {
            Some(last) if (x - last.0) * PLOT_PX < 8.0 => {
                if delta.abs() > last.1.abs() {
                    *last = (*x, *delta, *up);
                }
            }
            _ => merged.push((*x, *delta, *up)),
        }
    }
    let biggest = merged
        .iter()
        .enumerate()
        .max_by(|a, b| a.1.1.abs().total_cmp(&b.1.1.abs()))
        .map(|(index, _)| index);
    let reworks = merged
        .iter()
        .enumerate()
        .map(|(index, (x, delta, up))| {
            let mut mark = Mark {
                x: *x as f32,
                up: *up,
                text: String::new(),
                left: false,
            };
            if Some(index) == biggest {
                let label = signed(*delta);
                let need = (label.chars().count() as f64 * 6.5 + 12.0) / PLOT_PX;
                let right_free =
                    merged.get(index + 1).is_none_or(|next| next.0 - x > need) && x + need < 1.0;
                let left_free = (index == 0 || x - merged[index - 1].0 > need) && x - need > 0.0;
                if right_free {
                    mark.text = label;
                } else if left_free {
                    mark.text = label;
                    mark.left = true;
                }
            }
            mark
        })
        .collect();
    let names: Vec<(i64, &str)> = timeline
        .systems
        .iter()
        .map(|system| (system.start, system.name.as_str()))
        .collect();
    let hover = timeline
        .points
        .iter()
        .zip(&lost)
        .map(|(point, (_, lost_value))| {
            let mut head = when_short(point.time, &TimeZone::UTC);
            if let Some((_, name)) = names.iter().find(|(start, _)| *start == point.time) {
                head = format!("{head} \u{b7} {name}");
            }
            let mark = about(approximate_at(&timeline.systems, point.time));
            HoverPoint {
                x: (fx(point.time) / VIEW_WIDTH) as f32,
                kept_y: (fy(point.kept) / CHART_HEIGHT) as f32,
                lost_y: (fl(*lost_value) / LOST_HEIGHT) as f32,
                head: format!("{head} \u{b7} {mark}{} pp", thousands(point.kept)),
                lost: if has_lost {
                    format!("{mark}{} lost", thousands(*lost_value))
                } else {
                    String::new()
                },
                all: if has_lost {
                    format!("without deletions {mark}{}", thousands(point.all))
                } else {
                    String::new()
                },
            }
        })
        .collect();
    let stub = match first_replay {
        Some(replay) if replay < from && year_of(replay) < year_of(from) => {
            year_of(replay).to_string()
        }
        _ => String::new(),
    };
    let peak = timeline
        .points
        .iter()
        .map(|point| point.kept)
        .fold(0.0, f64::max);
    let peak_at = timeline
        .points
        .iter()
        .find(|point| point.kept >= peak - 0.5)
        .map_or(last.time, |point| point.time);
    let net: f64 = changes.iter().map(|change| change.1).sum();
    let net_mark = about(changes.iter().any(|change| change.5));
    let mut kpis = vec![
        Kpi {
            label: "Now".to_owned(),
            value: thousands(last.kept),
            note: "pp".to_owned(),
            tone: 0,
        },
        Kpi {
            label: "Peak".to_owned(),
            value: format!(
                "{}{}",
                about(approximate_at(&timeline.systems, peak_at)),
                thousands(peak)
            ),
            note: month_year(peak_at, &TimeZone::UTC),
            tone: 0,
        },
        Kpi {
            label: "Reworks".to_owned(),
            value: format!("{net_mark}{}", signed(net)),
            note: "pp".to_owned(),
            tone: if net > 0.0 { 1 } else { 3 },
        },
    ];
    if has_lost {
        kpis.push(Kpi {
            label: "Lost".to_owned(),
            value: thousands(lost_now),
            note: "pp".to_owned(),
            tone: 2,
        });
    }
    let formulas = (timeline.formulas.len() == timeline.systems.len()
        && !timeline.formulas.is_empty())
    .then_some(timeline.formulas.as_slice());
    let earlier_shift = |system: usize| {
        let totals = formulas?;
        let before = system.checked_sub(1)?;
        timeline
            .reworks
            .iter()
            .all(|change| change.system != system)
            .then(|| totals[system] - totals[before])
    };
    let largest = changes
        .iter()
        .map(|change| change.1.abs())
        .chain((0..timeline.systems.len()).filter_map(|system| earlier_shift(system).map(f64::abs)))
        .fold(0.0, f64::max)
        .max(1.0);
    let mut rows: Vec<(usize, Option<&ReworkChange>)> = (0..timeline.systems.len())
        .map(|system| {
            (
                system,
                timeline
                    .reworks
                    .iter()
                    .find(|change| change.system == system),
            )
        })
        .collect();
    rows.sort_by_key(|(system, _)| std::cmp::Reverse(timeline.systems[*system].start));
    let today_total = formulas.and_then(|totals| totals.last().copied());
    let best = formulas.and_then(|totals| {
        rows.iter()
            .map(|(system, _)| *system)
            .filter(|system| !timeline.systems[*system].approximate)
            .max_by(|a, b| totals[*a].total_cmp(&totals[*b]))
    });
    let rework_bars = rows
        .iter()
        .map(|(system, change)| {
            let known = &timeline.systems[*system];
            let pp = formulas.map_or_else(String::new, |totals| {
                format!(
                    "{}{} pp",
                    about(known.approximate),
                    thousands(totals[*system])
                )
            });
            let best = Some(*system) == best
                && today_total
                    .zip(formulas)
                    .is_some_and(|(today, totals)| totals[*system] - today >= 0.5);
            let Some(change) = change else {
                if let Some(shift) = earlier_shift(*system).filter(|shift| shift.abs() >= 0.5) {
                    let approximate =
                        known.approximate || timeline.systems[*system - 1].approximate;
                    return Bar {
                        label: rework_label(known.start, &known.name),
                        value: (shift.abs() / largest) as f32,
                        up: shift > 0.0,
                        text: format!("{}{}", about(approximate), signed(shift)),
                        tone: 4,
                        tip: if approximate {
                            format!("{EARLIER_FORMULA}\n{APPROXIMATE}")
                        } else {
                            EARLIER_FORMULA.to_owned()
                        },
                        pp,
                        best,
                    };
                }
                return Bar {
                    label: rework_label(known.start, &known.name),
                    value: 0.0,
                    up: false,
                    text: String::new(),
                    tone: 0,
                    tip: if known.approximate {
                        format!("{BEFORE_PLAYS}\n{APPROXIMATE}")
                    } else {
                        BEFORE_PLAYS.to_owned()
                    },
                    pp,
                    best,
                };
            };
            let delta = change.after - change.before;
            let approximate = change
                .system
                .checked_sub(1)
                .and_then(|before| timeline.systems.get(before))
                .is_some_and(|system| system.approximate);
            let zero = delta.abs() < 0.5;
            Bar {
                label: rework_label(change.time, &known.name),
                value: if zero {
                    0.0
                } else {
                    (delta.abs() / largest) as f32
                },
                up: delta > 0.0,
                text: if zero {
                    "0".to_owned()
                } else {
                    format!("{}{}", about(approximate), signed(delta))
                },
                tone: if zero {
                    0
                } else if delta > 0.0 {
                    1
                } else {
                    3
                },
                tip: moved_tip(&change.moved),
                pp,
                best,
            }
        })
        .collect();
    let helped = changes.iter().filter(|change| change.2).count();
    let worst = changes.iter().min_by(|a, b| a.1.total_cmp(&b.1));
    let rework_title = if net < 0.0 {
        format!("Reworks took {net_mark}{} pp from you", thousands(-net))
    } else {
        format!("Reworks gave you {net_mark}{} pp", thousands(net))
    };
    let mut rework_note = format!("{helped} helped, {} hurt", changes.len() - helped);
    if let Some(worst) = worst.filter(|worst| worst.1 < 0.0) {
        rework_note.push_str(&format!(
            " \u{b7} worst: {} {}{}",
            worst.3,
            about(worst.5),
            signed(worst.1)
        ));
    }
    if let (Some(best), Some(totals), Some(today)) = (best, formulas, today_total) {
        let more = totals[best] - today;
        if more >= 0.5 {
            let system = &timeline.systems[best];
            rework_note.push_str(&format!(
                "\nYour plays would score most by the {} formula ({}): {} pp, {} more than by today's",
                system.name,
                month_year(system.start, &TimeZone::UTC),
                thousands(totals[best]),
                thousands(more)
            ));
        } else {
            rework_note.push_str(&format!(
                "\nToday's formula gives your plays the most: {} pp",
                thousands(today)
            ));
        }
    }
    let spark_top = peak.max(1.0);
    let spark_points: Vec<(f64, f64)> = timeline
        .points
        .iter()
        .map(|point| {
            (
                (point.time - from) as f64 / (last.time - from).max(1) as f64 * 100.0,
                32.0 - point.kept / spark_top * 30.0,
            )
        })
        .collect();
    Some(TimelineView {
        spark: path(&spark_points),
        since: format!(
            "since {}",
            year_of(first_replay.map_or(from, |replay| replay.min(from)))
        ),
        chart: ChartView {
            kept: path(&kept),
            plays: if busiest > 0.0 {
                closed(&plays, CHART_HEIGHT)
            } else {
                String::new()
            },
            lost_line: if has_lost {
                path(&lost_points)
            } else {
                String::new()
            },
            lost_area: if has_lost {
                closed(&lost_points, LOST_HEIGHT)
            } else {
                String::new()
            },
            has_lost,
            lost_now: thousands(lost_now),
            lost_now_y: (fl(lost_now) / LOST_HEIGHT) as f32,
            y_ticks,
            x_ticks: x_ticks(from, to),
            reworks,
            cutoff: if (from..to).contains(&SCORE_V1_END) {
                (fx(SCORE_V1_END) / VIEW_WIDTH) as f32
            } else {
                0.0
            },
            stub,
            medals,
            hover,
        },
        summary_pp: format!("{} pp", thousands(last.kept)),
        summary_lost: if has_lost {
            format!("{} lost", thousands(lost_now))
        } else {
            String::new()
        },
        kpis,
        rework_title,
        rework_note,
        rework_bars,
        firsts_then: first_rows(&timeline.firsts_then, &timeline.systems, zone),
        firsts_now: first_rows(&timeline.firsts_now, &timeline.systems, zone),
        totals_then: total_rows(
            &timeline.totals_then,
            &|at| approximate_at(&timeline.systems, at),
            zone,
        ),
        totals_now: total_rows(&timeline.totals_now, &|_| false, zone),
    })
}

#[cfg(test)]
mod tests {
    use jiff::tz::TimeZone;
    use lost_scores_app::timeline::{SavedEarlier, SavedFirst, SavedSystem, SavedTimeline};
    use lost_scores_core::timeline::{ReworkChange, TimelinePoint, TotalMark};

    use super::{
        APPROXIMATE, EARLIER_FORMULA, chart_marks, civil_to_unix, first_rows, gap_text,
        rework_label, signed, view, x_ticks, y_axis,
    };

    const DAY: i64 = 86_400;

    fn first(milestone: u32, time: i64) -> SavedFirst {
        SavedFirst {
            milestone,
            time,
            then: f64::from(milestone) + 5.0,
            now: f64::from(milestone) - 20.0,
            deleted: false,
            overweighted: false,
            title: "Map".to_owned(),
            version: "Insane".to_owned(),
            beatmap_id: 1,
            beatmapset_id: 2,
            earlier: None,
            from_profile: false,
            mods: String::new(),
        }
    }

    fn texts(ticks: &[super::Tick]) -> Vec<&str> {
        ticks.iter().map(|tick| tick.text.as_str()).collect()
    }

    #[test]
    fn plays_a_month_fill_the_chart_on_its_pp_scale_from_zero() {
        let mut shown_timeline = timeline();
        shown_timeline.playcounts = vec![
            lost_scores_app::timeline::MonthPlays {
                time: civil_to_unix(2018, 3, 1),
                count: 5_000,
            },
            lost_scores_app::timeline::MonthPlays {
                time: civil_to_unix(2018, 4, 1),
                count: 900,
            },
        ];
        let shown = view(&shown_timeline, &TimeZone::UTC).unwrap();
        let four = shown
            .chart
            .y_ticks
            .iter()
            .find(|tick| tick.text == "5K")
            .expect("a 5K tick")
            .at;
        let numbers: Vec<f64> = shown
            .chart
            .plays
            .split(|c: char| c == ' ' || c.is_ascii_alphabetic())
            .filter_map(|number| number.parse().ok())
            .collect();
        let ys: Vec<f64> = numbers.chunks(2).map(|pair| pair[1]).collect();
        let top = ys.iter().copied().fold(f64::MAX, f64::min);
        assert!(
            (top / super::CHART_HEIGHT - f64::from(four)).abs() < 0.002,
            "{top} {four}"
        );
        let bottom = ys.iter().copied().fold(0.0, f64::max);
        assert!((bottom - super::CHART_HEIGHT).abs() < 0.5, "{bottom}");
        let old = view(&timeline(), &TimeZone::UTC).unwrap();
        assert!(old.chart.plays.is_empty());
    }

    #[test]
    fn a_rework_named_after_its_month_is_not_named_twice() {
        assert_eq!(
            rework_label(civil_to_unix(2021, 1, 14), "January 2021"),
            "Jan 2021"
        );
        assert_eq!(
            rework_label(civil_to_unix(2017, 12, 1), "Touch device nerf"),
            "Dec 2017 \u{b7} Touch device nerf"
        );
    }

    #[test]
    fn the_y_axis_has_three_or_four_round_ticks() {
        assert_eq!(texts(&y_axis(8_964.0, 0.0).2), ["0", "5K", "10K"]);
        assert_eq!(texts(&y_axis(3_090.0, 0.0).2), ["0", "2,000", "4,000"]);
        assert_eq!(
            texts(&y_axis(11_700.0, 7_700.0).2),
            ["6K", "8K", "10K", "12K"]
        );
    }

    #[test]
    fn gaps_read_the_way_people_say_them() {
        let start = civil_to_unix(2017, 6, 18);
        assert_eq!(gap_text(None, start), "");
        assert_eq!(gap_text(Some(start), start + 3_600), "same day");
        assert_eq!(gap_text(Some(start), start + 12 * DAY), "+12 d");
        assert_eq!(gap_text(Some(start), civil_to_unix(2018, 2, 8)), "+8 mo");
        assert_eq!(gap_text(Some(start), civil_to_unix(2018, 6, 18)), "+1 y");
        assert_eq!(
            gap_text(Some(start), civil_to_unix(2018, 8, 20)),
            "+1 y 2 mo"
        );
    }

    #[test]
    fn short_spans_get_months_and_long_ones_years() {
        let months = x_ticks(civil_to_unix(2025, 8, 15), civil_to_unix(2026, 11, 24));
        assert_eq!(texts(&months)[..2], ["Oct 2025", "Jan 2026"]);
        let years = x_ticks(civil_to_unix(2016, 8, 1), civil_to_unix(2026, 11, 24));
        assert_eq!(texts(&years).first(), Some(&"2017"));
        assert_eq!(texts(&years).last(), Some(&"2026"));
        let sparse = x_ticks(civil_to_unix(2008, 4, 20), civil_to_unix(2026, 11, 24));
        assert!(
            texts(&sparse)
                .iter()
                .all(|text| text.parse::<i64>().unwrap() % 2 == 0)
        );
    }

    #[test]
    fn a_first_beaten_by_a_play_before_ranking_names_it() {
        let mut marked = first(300, civil_to_unix(2024, 8, 25));
        marked.earlier = Some(SavedEarlier {
            time: civil_to_unix(2024, 8, 18),
            pp: 1_269.4,
            title: "Qualified Song".to_owned(),
            version: "Extra".to_owned(),
        });
        let rows = first_rows(
            &[first(200, civil_to_unix(2024, 1, 2)), marked],
            &[],
            &TimeZone::UTC,
        );
        assert_eq!(
            (rows[0].earlier.as_str(), rows[0].earlier_tip.as_str()),
            ("", "")
        );
        assert_eq!(rows[1].earlier, "earlier: 18 Aug 2024");
        assert_eq!(
            rows[1].earlier_tip,
            "1,269 pp on Qualified Song [Extra] on 18 Aug 2024. The map was not ranked yet, so osu! did not count it."
        );
    }

    #[test]
    fn a_first_from_the_profile_is_marked() {
        let mut online = first(400, civil_to_unix(2023, 5, 1));
        online.from_profile = true;
        let rows = first_rows(
            &[first(300, civil_to_unix(2023, 1, 2)), online],
            &[],
            &TimeZone::UTC,
        );
        assert_eq!((rows[0].from_profile, rows[1].from_profile), (false, true));
    }

    #[test]
    fn every_first_and_return_gets_a_dot_named_on_the_line_and_one_moment_one_dot() {
        let firsts = [first(100, DAY), first(200, DAY), first(300, 200 * DAY)];
        let regains = [first(300, 400 * DAY)];
        let placed = chart_marks(&firsts, &regains, &|time| {
            ((time / DAY) as f32 / 500.0, 0.5)
        });
        let shown: Vec<(&str, bool, Option<usize>)> = placed
            .iter()
            .map(|mark| (mark.text.as_str(), mark.again, mark.first))
            .collect();
        assert_eq!(
            shown,
            [
                ("200", false, Some(1)),
                ("300", false, Some(2)),
                ("300 again", true, None)
            ]
        );
    }

    #[test]
    fn every_dot_sits_on_the_drawn_line() {
        let mut shown_timeline = timeline();
        shown_timeline.firsts_then = vec![
            first(100, civil_to_unix(2017, 6, 18)),
            first(200, civil_to_unix(2018, 2, 8)),
            first(400, civil_to_unix(2020, 6, 1)),
        ];
        let shown = view(&shown_timeline, &TimeZone::UTC).unwrap();
        let numbers: Vec<f64> = shown
            .chart
            .kept
            .split(|c: char| c == ' ' || c.is_ascii_alphabetic())
            .filter_map(|number| number.parse().ok())
            .collect();
        let line: Vec<(f64, f64)> = numbers.chunks(2).map(|pair| (pair[0], pair[1])).collect();
        for mark in &shown.chart.medals {
            let x = f64::from(mark.x) * super::VIEW_WIDTH;
            let y = f64::from(mark.y) * super::CHART_HEIGHT;
            let after = line.iter().position(|point| point.0 >= x).unwrap();
            let (x1, y1) = line[after];
            let (x0, y0) = line[after.saturating_sub(1)];
            let on = if x1 > x0 {
                y0 + (y1 - y0) * (x - x0) / (x1 - x0)
            } else {
                y1
            };
            assert!((y - on).abs() < 0.5, "{}: {y} vs {on}", mark.text);
        }
        assert_eq!(shown.chart.medals.len(), 3);
    }

    #[test]
    fn crowded_firsts_keep_their_dots_and_lose_only_the_labels_that_do_not_fit() {
        let firsts: Vec<SavedFirst> = (1..=19)
            .map(|n| first(n * 100, i64::from(n) * DAY))
            .collect();
        let placed = chart_marks(&firsts, &[], &|time| ((time / DAY) as f32 / 1_000.0, 0.9));
        assert_eq!(placed.len(), 19);
        assert!(placed.iter().any(|mark| mark.text.is_empty()));
        assert!(placed.iter().any(|mark| mark.text == "1900"));
    }

    #[test]
    fn signed_numbers_use_a_real_minus() {
        assert_eq!(signed(-444.4), "\u{2212}444");
        assert_eq!(signed(235.2), "+235");
        assert_eq!(signed(0.2), "0");
    }

    fn timeline() -> SavedTimeline {
        let system = |start: i64, name: &str, approximate: bool| SavedSystem {
            start,
            name: name.to_owned(),
            approximate,
        };
        SavedTimeline {
            made_at: civil_to_unix(2026, 11, 24),
            first_play: None,
            systems: vec![
                system(civil_to_unix(2014, 1, 27), "ppv2 launch", true),
                system(civil_to_unix(2018, 5, 16), "Hidden rework", false),
                system(civil_to_unix(2019, 2, 5), "Angles and streams", false),
                system(civil_to_unix(2021, 11, 9), "The big rework", false),
            ],
            points: vec![
                TimelinePoint {
                    time: civil_to_unix(2017, 1, 1),
                    kept: 500.0,
                    all: 500.0,
                    today: 0.0,
                },
                TimelinePoint {
                    time: civil_to_unix(2019, 2, 5) - 1,
                    kept: 5_000.0,
                    all: 5_100.0,
                    today: 0.0,
                },
                TimelinePoint {
                    time: civil_to_unix(2019, 2, 5),
                    kept: 5_200.0,
                    all: 5_300.0,
                    today: 0.0,
                },
                TimelinePoint {
                    time: civil_to_unix(2021, 11, 9) - 1,
                    kept: 7_100.0,
                    all: 7_150.0,
                    today: 0.0,
                },
                TimelinePoint {
                    time: civil_to_unix(2021, 11, 9),
                    kept: 6_700.0,
                    all: 6_760.0,
                    today: 0.0,
                },
                TimelinePoint {
                    time: civil_to_unix(2026, 11, 24),
                    kept: 8_400.0,
                    all: 8_460.0,
                    today: 0.0,
                },
            ],
            reworks: vec![
                ReworkChange {
                    system: 1,
                    time: civil_to_unix(2018, 5, 16),
                    before: 4_000.0,
                    after: 4_000.0,
                    moved: Vec::new(),
                },
                ReworkChange {
                    system: 2,
                    time: civil_to_unix(2019, 2, 5),
                    before: 5_000.0,
                    after: 5_200.0,
                    moved: Vec::new(),
                },
                ReworkChange {
                    system: 3,
                    time: civil_to_unix(2021, 11, 9),
                    before: 7_100.0,
                    after: 6_700.0,
                    moved: Vec::new(),
                },
            ],
            firsts_then: vec![first(100, civil_to_unix(2017, 6, 18))],
            firsts_now: Vec::new(),
            regains: Vec::new(),
            totals_then: Vec::new(),
            totals_now: Vec::new(),
            stars: Default::default(),
            formulas: vec![9_800.0, 8_800.0, 9_050.0, 8_460.0],
            fair: None,
            playcounts: Vec::new(),
        }
    }

    #[test]
    fn a_saved_timeline_becomes_a_history_view() {
        let shown = view(&timeline(), &TimeZone::UTC).unwrap();
        let labels: Vec<&str> = shown.kpis.iter().map(|kpi| kpi.label.as_str()).collect();
        assert_eq!(labels, ["Now", "Peak", "Reworks", "Lost"]);
        assert_eq!(shown.kpis[2].value, "\u{2212}200");
        assert_eq!(shown.rework_title, "Reworks took 200 pp from you");
        assert_eq!(
            shown.rework_bars.len(),
            4,
            "every pp system gets its row, from before the first play too"
        );
        assert_eq!(shown.summary_pp, "8,400 pp");
        assert_eq!(shown.summary_lost, "60 lost");
    }

    #[test]
    fn every_rework_is_a_row_from_the_newest_with_the_pp_of_all_plays_by_its_formula() {
        let shown = view(&timeline(), &TimeZone::UTC).unwrap();
        let rows: Vec<(&str, &str, &str, bool)> = shown
            .rework_bars
            .iter()
            .map(|bar| {
                (
                    bar.label.as_str(),
                    bar.text.as_str(),
                    bar.pp.as_str(),
                    bar.best,
                )
            })
            .collect();
        assert_eq!(
            rows,
            [
                (
                    "Nov 2021 \u{b7} The big rework",
                    "\u{2212}400",
                    "8,460 pp",
                    false
                ),
                (
                    "Feb 2019 \u{b7} Angles and streams",
                    "+200",
                    "9,050 pp",
                    true
                ),
                ("May 2018 \u{b7} Hidden rework", "0", "8,800 pp", false),
                ("Jan 2014 \u{b7} ppv2 launch", "", "\u{2248}9,800 pp", false),
            ]
        );
        assert!(
            shown.rework_note.ends_with(
                "\nYour plays would score most by the Angles and streams formula (Feb 2019): 9,050 pp, 590 more than by today's"
            ),
            "{}",
            shown.rework_note
        );
    }

    #[test]
    fn a_formula_from_before_the_first_play_shows_how_it_moves_the_plays_of_today() {
        let mut shown_timeline = timeline();
        shown_timeline.systems.insert(
            1,
            SavedSystem {
                start: civil_to_unix(2014, 7, 1),
                name: "Length bonus".to_owned(),
                approximate: true,
            },
        );
        for change in &mut shown_timeline.reworks {
            change.system += 1;
        }
        shown_timeline.formulas.insert(1, 9_300.0);
        let shown = view(&shown_timeline, &TimeZone::UTC).unwrap();
        let early: Vec<(&str, &str, i32, bool)> = shown.rework_bars[3..]
            .iter()
            .map(|bar| (bar.label.as_str(), bar.text.as_str(), bar.tone, bar.up))
            .collect();
        assert_eq!(
            early,
            [
                (
                    "Jul 2014 \u{b7} Length bonus",
                    "\u{2248}\u{2212}500",
                    4,
                    false
                ),
                ("Jan 2014 \u{b7} ppv2 launch", "", 0, false),
            ]
        );
        assert!((shown.rework_bars[3].value - 1.0).abs() < 1e-6);
        assert!((shown.rework_bars[0].value - 0.8).abs() < 1e-6);
        assert_eq!(
            shown.rework_bars[3].tip,
            format!("{EARLIER_FORMULA}\n{APPROXIMATE}")
        );
        assert_eq!(shown.rework_title, "Reworks took 200 pp from you");
    }

    #[test]
    fn numbers_from_reconstructed_eras_carry_an_approximate_mark() {
        let mut shown_timeline = timeline();
        shown_timeline.reworks[0].after = 4_100.0;
        shown_timeline.firsts_now = vec![first(200, civil_to_unix(2019, 3, 1))];
        shown_timeline.totals_then = vec![
            TotalMark {
                milestone: 1_000,
                time: civil_to_unix(2017, 3, 1),
            },
            TotalMark {
                milestone: 2_000,
                time: civil_to_unix(2018, 6, 1),
            },
        ];
        shown_timeline.totals_now = shown_timeline.totals_then.clone();
        let shown = view(&shown_timeline, &TimeZone::UTC).unwrap();
        assert_eq!(
            shown.firsts_then[0].values,
            "\u{2248}105 then \u{b7} 80 now"
        );
        assert_eq!(shown.firsts_now[0].values, "205 then \u{b7} 180 now");
        assert_eq!(shown.totals_then[0].date, "\u{2248}1 Mar 2017");
        assert_eq!(shown.totals_then[1].date, "1 Jun 2018");
        assert_eq!(shown.totals_now[0].date, "1 Mar 2017");
        assert!(shown.chart.hover[0].head.ends_with("\u{2248}500 pp"));
        assert!(!shown.chart.hover[1].head.contains('\u{2248}'));
        assert_eq!(shown.rework_bars[2].text, "\u{2248}+100");
        assert_eq!(shown.rework_bars[1].text, "+200");
        assert_eq!(shown.rework_title, "Reworks took \u{2248}100 pp from you");
    }

    #[test]
    fn a_rework_bar_names_the_plays_it_moved_most() {
        let mut shown_timeline = timeline();
        shown_timeline.reworks[1].moved = vec![
            lost_scores_core::timeline::Moved {
                play: 0,
                title: "Hidamari no Uta".to_owned(),
                version: "Expert".to_owned(),
                creator: String::new(),
                before: 527.4,
                after: 219.0,
            },
            lost_scores_core::timeline::Moved {
                play: 1,
                title: "Lonely Go!".to_owned(),
                version: "Fiery's Extreme".to_owned(),
                creator: String::new(),
                before: 318.2,
                after: 345.8,
            },
        ];
        let shown = view(&shown_timeline, &TimeZone::UTC).unwrap();
        assert_eq!(
            shown.rework_bars[1].tip,
            "Moved most:\nHidamari no Uta [Expert]: 527 \u{2192} 219\nLonely Go! [Fiery's Extreme]: 318 \u{2192} 346"
        );
        assert_eq!(
            view(&timeline(), &TimeZone::UTC).unwrap().rework_bars[1].tip,
            ""
        );
    }

    #[test]
    fn maps_of_one_name_in_a_rework_are_told_apart_by_their_mapper() {
        let moved = |play: usize, title: &str, creator: &str, before: f64, after: f64| {
            lost_scores_core::timeline::Moved {
                play,
                title: title.to_owned(),
                version: "Expert".to_owned(),
                creator: creator.to_owned(),
                before,
                after,
            }
        };
        let mut shown_timeline = timeline();
        shown_timeline.reworks[1].moved = vec![
            moved(0, "Hidamari no Uta", "-Keitaro", 446.0, 254.0),
            moved(1, "Hidamari no Uta", "Seto Kousuke", 296.0, 188.0),
            moved(2, "Zan'ei", "Someone", 316.0, 255.0),
        ];
        let shown = view(&shown_timeline, &TimeZone::UTC).unwrap();
        assert_eq!(
            shown.rework_bars[1].tip,
            "Moved most:\nHidamari no Uta (-Keitaro) [Expert]: 446 \u{2192} 254\nHidamari no Uta (Seto Kousuke) [Expert]: 296 \u{2192} 188\nZan'ei [Expert]: 316 \u{2192} 255"
        );
    }

    #[test]
    fn era_starts_read_the_same_month_everywhere() {
        let mut shown_timeline = timeline();
        shown_timeline.systems[1].start = civil_to_unix(2018, 5, 1);
        shown_timeline.reworks[0].time = civil_to_unix(2018, 5, 1);
        shown_timeline.reworks[0].after = 4_100.0;
        let west = TimeZone::fixed(jiff::tz::offset(-5));
        let shown = view(&shown_timeline, &west).unwrap();
        assert_eq!(shown.rework_bars[2].label, "May 2018 \u{b7} Hidden rework");
        let boundary = shown_timeline.points[1].time;
        let point = shown_timeline
            .points
            .iter()
            .position(|point| point.time == boundary)
            .unwrap();
        assert!(shown.chart.hover[point].head.starts_with("4 Feb 2019"));
    }

    #[test]
    fn plays_from_before_the_chart_start_leave_a_year_stub() {
        let mut veteran = timeline();
        veteran.first_play = Some(civil_to_unix(2008, 4, 20));
        assert_eq!(view(&veteran, &TimeZone::UTC).unwrap().chart.stub, "2008");
        let mut recent = timeline();
        recent.first_play = Some(civil_to_unix(2017, 1, 1));
        assert_eq!(view(&recent, &TimeZone::UTC).unwrap().chart.stub, "");
    }
}
