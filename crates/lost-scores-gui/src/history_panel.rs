use std::cell::RefCell;
use std::collections::HashMap;
use std::path::Path;

use jiff::tz::TimeZone;
use lost_scores_app::timeline::SavedTimeline;

use slint::{Image, ModelRc, SharedString, VecModel};

use crate::share::account::{self, account_card};
use crate::share::art::{MODS_SMALL, buffer};
use crate::share::milestones::{Scale, lanes_of};
use crate::share::rasters::{self, CoverKey};
use crate::share::render::lane_items;
use crate::share::stars::stars_card;
use crate::timeline_view::{Bar, FirstRow, Medal, Tick, TimelineView};
use crate::{AccountItem, BarItem, ChartMark, ChartMedal, ChartTick, KpiItem, State};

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
    let mut keys: Vec<CoverKey> = timeline
        .firsts_then
        .iter()
        .chain(&timeline.firsts_now)
        .chain(&timeline.regains)
        .chain(fair)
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

fn ticks(items: &[Tick]) -> ModelRc<ChartTick> {
    ModelRc::new(VecModel::from(
        items
            .iter()
            .map(|tick| ChartTick {
                at: tick.at,
                text: tick.text.as_str().into(),
            })
            .collect::<Vec<_>>(),
    ))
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

pub fn show(state: &State, view: Option<&TimelineView>, covers: Option<&Path>) {
    let Some(view) = view else {
        state.set_history_ready(false);
        state.set_tile_spark("".into());
        state.set_tile_spark_caption("".into());
        return;
    };
    let chart = &view.chart;
    state.set_history_ready(true);
    state.set_tile_spark(view.spark.as_str().into());
    state.set_tile_spark_caption(view.since.as_str().into());
    state.set_history_pp(view.summary_pp.as_str().into());
    state.set_history_lost(view.summary_lost.as_str().into());
    state.set_chart_kept(chart.kept.as_str().into());
    state.set_chart_plays(chart.plays.as_str().into());
    state.set_chart_lost_line(chart.lost_line.as_str().into());
    state.set_chart_lost_area(chart.lost_area.as_str().into());
    state.set_chart_has_lost(chart.has_lost);
    state.set_chart_lost_now(chart.lost_now.as_str().into());
    state.set_chart_lost_now_y(chart.lost_now_y);
    state.set_chart_y_ticks(ticks(&chart.y_ticks));
    state.set_chart_x_ticks(ticks(&chart.x_ticks));
    state.set_chart_reworks(ModelRc::new(VecModel::from(
        chart
            .reworks
            .iter()
            .map(|mark| ChartMark {
                x: mark.x,
                up: mark.up,
                text: mark.text.as_str().into(),
                left: mark.left,
            })
            .collect::<Vec<_>>(),
    )));
    state.set_chart_cutoff(chart.cutoff);
    state.set_chart_stub(chart.stub.as_str().into());
    state.set_chart_dense(chart.dense);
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
    state.set_chart_hover_x(-1.0);
    state.set_medal_card_show(false);
    medals(state, view, covers);
}

pub fn medals(state: &State, view: &TimelineView, covers: Option<&Path>) {
    let rows = &view.firsts_then;
    let medal = |medal: &Medal| {
        let row: Option<&FirstRow> = rows.get(medal.first);
        let (image, has_cover) = row.map_or((Image::default(), false), |row| {
            cover(covers, row.beatmapset_id)
        });
        ChartMedal {
            x: medal.x,
            y: medal.y,
            text: medal.text.as_str().into(),
            kind: medal.kind,
            stack: medal.stack,
            map: row.map_or_else(Default::default, |row| row.map.as_str().into()),
            when: row.map_or_else(Default::default, |row| row.date.as_str().into()),
            values: row.map_or_else(Default::default, |row| row.values.as_str().into()),
            cover: image,
            has_cover,
            beatmap_id: row.map_or(0, |row| row.beatmap_id as i32),
        }
    };
    state.set_firsts_have_deleted(rows.iter().any(|row| row.deleted));
    state.set_firsts_have_overweighted(rows.iter().any(|row| row.overweighted));
    state.set_chart_medals(ModelRc::new(VecModel::from(
        view.chart.medals_then.iter().map(medal).collect::<Vec<_>>(),
    )));
}

pub fn hover(state: &State, view: &TimelineView, x: f32) {
    let Some(point) = view
        .chart
        .hover
        .iter()
        .min_by(|a, b| (a.x - x).abs().total_cmp(&(b.x - x).abs()))
    else {
        return;
    };
    state.set_chart_hover_x(point.x);
    state.set_chart_hover_kept(point.kept_y);
    state.set_chart_hover_lost(point.lost_y);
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
    fn covers_are_fetched_for_the_firsts_and_returns_of_both_histories() {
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
            stars: Default::default(),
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
            [1, 2, 3, 4, 5, 6].map(CoverKey::Set).to_vec()
        );
    }
}
