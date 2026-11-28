use std::path::Path;

use lost_scores_app::timeline::SavedTimeline;

use slint::{Image, ModelRc, VecModel};

use crate::share::rasters::CoverKey;
use crate::timeline_view::{Bar, FirstRow, Medal, Tick, TimelineView};
use crate::{BarItem, ChartMark, ChartMedal, ChartTick, FirstItem, KpiItem, State, TotalItem};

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
    state.set_chart_area(chart.area.as_str().into());
    state.set_chart_all(chart.all.as_str().into());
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
    state.set_formula_title(view.formula_title.as_str().into());
    state.set_formula_note(view.formula_note.as_str().into());
    state.set_formula_bars(bars(&view.formula_bars));
    state.set_chart_hover_x(-1.0);
    state.set_medal_card_show(false);
    firsts(state, view, state.get_firsts_now(), covers);
}

pub fn firsts(state: &State, view: &TimelineView, now: bool, covers: Option<&Path>) {
    let (rows, medals, totals) = if now {
        (&view.firsts_now, &view.chart.medals_now, &view.totals_now)
    } else {
        (
            &view.firsts_then,
            &view.chart.medals_then,
            &view.totals_then,
        )
    };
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
        medals.iter().map(medal).collect::<Vec<_>>(),
    )));
    state.set_firsts(ModelRc::new(VecModel::from(
        rows.iter()
            .map(|row| {
                let (image, has_cover) = cover(covers, row.beatmapset_id);
                FirstItem {
                    pp: row.pp.as_str().into(),
                    map: row.map.as_str().into(),
                    date: row.date.as_str().into(),
                    values: row.values.as_str().into(),
                    gap: row.gap.as_str().into(),
                    deleted: row.deleted,
                    overweighted: row.overweighted,
                    earlier: row.earlier.as_str().into(),
                    earlier_tip: row.earlier_tip.as_str().into(),
                    from_profile: row.from_profile,
                    beatmap_id: row.beatmap_id as i32,
                    cover: image,
                    has_cover,
                }
            })
            .collect::<Vec<_>>(),
    )));
    state.set_totals(ModelRc::new(VecModel::from(
        totals
            .iter()
            .map(|total| TotalItem {
                label: total.label.as_str().into(),
                date: total.date.as_str().into(),
                gap: total.gap.as_str().into(),
            })
            .collect::<Vec<_>>(),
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
