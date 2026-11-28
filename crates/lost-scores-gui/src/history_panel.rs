use std::cell::RefCell;
use std::collections::HashMap;
use std::path::Path;

use jiff::tz::TimeZone;
use lost_scores_app::timeline::SavedTimeline;

use slint::{Image, ModelRc, SharedString, VecModel};

use crate::share::account::{self, account_card};
use crate::share::art::{MODS_SMALL, buffer};
use crate::share::milestones::{Chart, Mark, Scale, chart_in, lanes_of, moments, size_for};
use crate::share::rasters::{self, CoverKey};
use crate::share::render::{lane_items, share_marks};
use crate::share::stars::stars_card;
use crate::timeline_view::{Bar, TimelineView};
use crate::{AccountItem, BarItem, ChartMedal, ChartTick, KpiItem, State};

const PLOT_RATIO: f64 = 160.0 / 888.0;

thread_local! {
    static ICONS: RefCell<Option<HashMap<&'static str, Image>>> = const { RefCell::new(None) };
}

fn icon(acronym: &str) -> Option<Image> {
    ICONS.with(|slot| {
        slot.borrow_mut()
            .get_or_insert_with(|| {
                MODS_SMALL
                    .iter()
                    .map(|(name, png)| (*name, Image::from_rgba8(buffer(png))))
                    .collect()
            })
            .get(acronym)
            .cloned()
    })
}

fn tile(
    covers: Option<&Path>,
    key: &CoverKey,
    made: &RefCell<HashMap<CoverKey, Option<Image>>>,
) -> Option<Image> {
    made.borrow_mut()
        .entry(key.clone())
        .or_insert_with(|| {
            let CoverKey::Set(set_id) = key else {
                return None;
            };
            let bytes = std::fs::read(covers?.join(format!("{set_id}.jpg"))).ok()?;
            rasters::cover_tile(&bytes).ok().map(Image::from_rgba8)
        })
        .clone()
}

pub fn milestones(
    state: &State,
    timeline: Option<&SavedTimeline>,
    covers: Option<&Path>,
    zone: &TimeZone,
) {
    let made = RefCell::new(HashMap::new());
    let cover = |key: &CoverKey| tile(covers, key, &made);
    let Some(timeline) = timeline else {
        state.set_history_lanes(ModelRc::default());
        state.set_history_account(ModelRc::default());
        state.set_history_account_years(ModelRc::default());
        state.set_history_star_kinds(ModelRc::default());
        state.set_history_star_lanes(ModelRc::default());
        state.set_history_star_best(ModelRc::default());
        return;
    };
    let lanes = lanes_of(
        &timeline.firsts_then,
        &timeline.regains,
        &timeline.firsts_now,
        Scale::Pp,
        zone,
    );
    state.set_history_lanes(lane_items(&lanes, &cover, &icon, &|milestone| {
        milestone.to_string()
    }));
    let track = account::TRACK as f32;
    let card = account_card(timeline, zone);
    state.set_history_account(ModelRc::new(VecModel::from(
        card.iter()
            .flat_map(|card| &card.rows)
            .map(|row| AccountItem {
                label: row.label.as_str().into(),
                then_at: row.then_x / track,
                now_at: row.now_x.unwrap_or(row.then_x) / track,
                has_now: row.now_x.is_some(),
                then_text: row.then_text.as_str().into(),
                now_text: row.now_text.as_str().into(),
                gap: row.gap.as_str().into(),
            })
            .collect::<Vec<_>>(),
    )));
    state.set_history_account_years(ModelRc::new(VecModel::from(
        card.iter()
            .flat_map(|card| &card.years)
            .map(|year| ChartTick {
                at: year.x / track,
                text: year.label.as_str().into(),
            })
            .collect::<Vec<_>>(),
    )));
    let stars = stars_card(timeline, zone);
    let sections = stars
        .as_ref()
        .map(|card| card.sections.as_slice())
        .unwrap_or_default();
    let kind = usize::try_from(state.get_history_star_kind())
        .unwrap_or_default()
        .min(sections.len().saturating_sub(1));
    state.set_history_star_kind(i32::try_from(kind).unwrap_or_default());
    state.set_history_star_kinds(ModelRc::new(VecModel::from(
        sections
            .iter()
            .map(|section| SharedString::from(section.title))
            .collect::<Vec<_>>(),
    )));
    state.set_history_star_lanes(sections.get(kind).map_or_else(ModelRc::default, |section| {
        lane_items(&section.lanes, &cover, &icon, &|level| {
            format!("{level}\u{2605}")
        })
    }));
    state.set_history_star_best(ModelRc::new(VecModel::from(
        stars
            .iter()
            .flat_map(|card| {
                [
                    ("best pass", card.best_pass.clone()),
                    ("best full combo", card.best_full_combo.clone()),
                    ("best perfect", card.best_perfect.clone()),
                ]
            })
            .filter(|(_, value)| !value.is_empty())
            .map(|(label, value)| KpiItem {
                label: label.into(),
                value: value.into(),
                note: SharedString::new(),
                tone: 0,
            })
            .collect::<Vec<_>>(),
    )));
}

pub fn cover_keys(timeline: &SavedTimeline) -> Vec<CoverKey> {
    let fair = timeline.fair.iter().flat_map(|fair| {
        fair.firsts_then
            .iter()
            .chain(&fair.firsts_now)
            .chain(&fair.regains)
    });
    let stars = &timeline.stars;
    let stars = [
        &stars.then,
        &stars.now,
        &stars.then_strict,
        &stars.now_strict,
    ]
    .into_iter()
    .flat_map(|kind| {
        kind.pass
            .iter()
            .chain(&kind.full_combo)
            .chain(&kind.perfect)
    });
    let mut keys: Vec<CoverKey> = timeline
        .firsts_then
        .iter()
        .chain(&timeline.firsts_now)
        .chain(&timeline.regains)
        .chain(fair)
        .chain(stars)
        .filter(|first| first.beatmapset_id > 0)
        .map(|first| CoverKey::Set(first.beatmapset_id))
        .collect();
    keys.sort_unstable();
    keys.dedup();
    keys
}

fn cover(covers: Option<&Path>, set_id: u32) -> (Image, bool) {
    covers
        .map(|dir| dir.join(format!("{set_id}.jpg")))
        .and_then(|path| Image::load_from_path(&path).ok())
        .map_or_else(|| (Image::default(), false), |image| (image, true))
}

fn bars(items: &[Bar]) -> ModelRc<BarItem> {
    ModelRc::new(VecModel::from(
        items
            .iter()
            .map(|bar| BarItem {
                label: bar.label.as_str().into(),
                value: bar.value,
                up: bar.up,
                text: bar.text.as_str().into(),
                tone: bar.tone,
                tip: bar.tip.as_str().into(),
                pp: bar.pp.as_str().into(),
                best: bar.best,
            })
            .collect::<Vec<_>>(),
    ))
}

pub fn show(state: &State, view: Option<&TimelineView>) {
    let Some(view) = view else {
        state.set_history_ready(false);
        state.set_tile_spark("".into());
        state.set_tile_spark_caption("".into());
        return;
    };
    state.set_history_ready(true);
    state.set_tile_spark(view.spark.as_str().into());
    state.set_tile_spark_caption(view.since.as_str().into());
    state.set_history_pp(view.summary_pp.as_str().into());
    state.set_history_lost(view.summary_lost.as_str().into());
    state.set_history_kpis(ModelRc::new(VecModel::from(
        view.kpis
            .iter()
            .map(|kpi| KpiItem {
                label: kpi.label.as_str().into(),
                value: kpi.value.as_str().into(),
                note: kpi.note.as_str().into(),
                tone: kpi.tone,
            })
            .collect::<Vec<_>>(),
    )));
    state.set_rework_title(view.rework_title.as_str().into());
    state.set_rework_note(view.rework_note.as_str().into());
    state.set_rework_bars(bars(&view.rework_bars));
}

pub fn chart_size(width: f32) -> (f64, f64) {
    let (width, height) = size_for(f64::from(width).max(360.0), PLOT_RATIO);
    (width, height.clamp(150.0, 300.0))
}

pub fn chart(
    state: &State,
    timeline: Option<&SavedTimeline>,
    view: Option<&TimelineView>,
    covers: Option<&Path>,
    width: f32,
) -> Option<Chart> {
    let size = chart_size(width);
    let plays = state.get_history_view() == 0;
    let shown = timeline.and_then(|timeline| match state.get_history_view() {
        0 => chart_in(
            timeline,
            &moments(&timeline.firsts_then),
            &|milestone| milestone.to_string(),
            &moments(&timeline.regains),
            size,
        ),
        1 => {
            let reached: Vec<(i64, u32)> = timeline
                .totals_then
                .iter()
                .map(|total| (total.time, total.milestone))
                .collect();
            chart_in(timeline, &reached, &account::kilo, &[], size)
        }
        _ => None,
    });
    state.set_chart_hover_x(-1.0);
    state.set_medal_card_show(false);
    let empty = || share_marks(&[]);
    let Some(shown) = shown else {
        state.set_chart_path("".into());
        state.set_chart_plays("".into());
        state.set_chart_ticks(empty());
        state.set_chart_firsts(empty());
        state.set_chart_again(empty());
        state.set_chart_years(empty());
        state.set_chart_medals(ModelRc::new(VecModel::from(Vec::<ChartMedal>::new())));
        return None;
    };
    state.set_chart_path(shown.path.as_str().into());
    state.set_chart_plays(shown.plays_path.as_str().into());
    state.set_chart_ticks(share_marks(&shown.ticks));
    state.set_chart_firsts(share_marks(&shown.firsts));
    state.set_chart_again(share_marks(&shown.again));
    state.set_chart_years(share_marks(&shown.years));
    state.set_chart_plot_height(shown.height as f32);
    let medals: Vec<ChartMedal> = match (timeline, view) {
        (Some(timeline), Some(view)) if plays => shown
            .firsts
            .iter()
            .filter_map(|mark| medal(mark, timeline, view, covers))
            .collect(),
        _ => Vec::new(),
    };
    state.set_chart_medals(ModelRc::new(VecModel::from(medals)));
    Some(shown)
}

fn medal(
    mark: &Mark,
    timeline: &SavedTimeline,
    view: &TimelineView,
    covers: Option<&Path>,
) -> Option<ChartMedal> {
    let firsts = &timeline.firsts_then;
    let index = (0..firsts.len())
        .filter(|index| firsts[*index].time == mark.at)
        .max_by_key(|index| firsts[*index].milestone)?;
    let row = view.firsts_then.get(index)?;
    let (image, has_cover) = cover(covers, row.beatmapset_id);
    Some(ChartMedal {
        x: mark.x,
        y: mark.y,
        text: firsts[index].milestone.to_string().into(),
        map: row.map.as_str().into(),
        when: row.date.as_str().into(),
        values: row.values.as_str().into(),
        cover: image,
        has_cover,
        beatmap_id: row.beatmap_id as i32,
    })
}

pub fn hover(state: &State, view: &TimelineView, chart: &Chart, x: f32) {
    let time = chart.time_at(f64::from(x));
    let Some(point) = view
        .hover
        .iter()
        .min_by_key(|point| (point.time - time).abs())
    else {
        return;
    };
    let (at, on) = chart.on_line(point.time);
    state.set_chart_hover_x(at as f32);
    state.set_chart_hover_y(on as f32);
    state.set_history_hover_pp(point.head.as_str().into());
    state.set_history_hover_lost(point.lost.as_str().into());
    state.set_history_hover_all(point.all.as_str().into());
}

#[cfg(test)]
mod tests {
    use lost_scores_app::timeline::{FairHistory, SavedFirst, SavedTimeline};

    use super::cover_keys;
    use crate::share::rasters::CoverKey;

    fn first(beatmapset_id: u32) -> SavedFirst {
        SavedFirst {
            milestone: 100,
            time: 1_500_000_000,
            then: 110.0,
            now: 90.0,
            deleted: false,
            overweighted: false,
            title: "Song".to_owned(),
            version: "Insane".to_owned(),
            beatmap_id: beatmapset_id * 10,
            beatmapset_id,
            earlier: None,
            from_profile: false,
            mods: String::new(),
        }
    }

    #[test]
    fn covers_are_fetched_for_the_firsts_returns_and_star_milestones_of_both_histories() {
        let timeline = SavedTimeline {
            made_at: 1_600_000_000,
            first_play: Some(1_500_000_000),
            systems: Vec::new(),
            points: Vec::new(),
            reworks: Vec::new(),
            firsts_then: vec![first(1)],
            firsts_now: vec![first(2)],
            regains: vec![first(5)],
            totals_then: Vec::new(),
            totals_now: Vec::new(),
            stars: lost_scores_app::timeline::StarMilestones {
                then: lost_scores_app::timeline::SavedStars {
                    pass: vec![first(7)],
                    full_combo: vec![first(8)],
                    perfect: Vec::new(),
                },
                now: lost_scores_app::timeline::SavedStars {
                    pass: vec![first(7)],
                    full_combo: Vec::new(),
                    perfect: vec![first(9)],
                },
                ..Default::default()
            },
            formulas: Vec::new(),
            fair: Some(FairHistory {
                points: Vec::new(),
                firsts_then: vec![first(3)],
                firsts_now: vec![first(4), first(1)],
                regains: vec![first(6), first(5)],
                totals_then: Vec::new(),
                totals_now: Vec::new(),
                reworks: Vec::new(),
                formulas: Vec::new(),
            }),
            playcounts: Vec::new(),
        };
        assert_eq!(
            cover_keys(&timeline),
            [1, 2, 3, 4, 5, 6, 7, 8, 9].map(CoverKey::Set).to_vec()
        );
    }
}
