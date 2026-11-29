use std::cell::{Cell, RefCell};
use std::rc::Rc;

use lost_scores_app::rows::{thousands, weight_percent};
use lost_scores_core::grade::Grade;
use lost_scores_core::maps::MapStatus;
use slint::{Color, Model, ModelNotify, ModelRc, ModelTracker, VecModel};

use crate::table::{Detail, Item, Tab, Table, mod_acronyms};
use crate::{FootItem, ModPill, ScoreInfo, ScoreRow};

const MOD_FALLBACK: u32 = 0x9aa0aa;

pub fn rank_style(grade: Grade) -> (&'static str, u32) {
    match grade {
        Grade::XH => ("SS", 0xdfe6ee),
        Grade::X => ("SS", 0xde31ae),
        Grade::SH => ("S", 0xc8d3dd),
        Grade::S => ("S", 0x02b5c3),
        Grade::A => ("A", 0x88da20),
        Grade::B => ("B", 0xe3b130),
        Grade::C => ("C", 0xff8e5d),
        Grade::D => ("D", 0xff5a5a),
    }
}

pub fn mod_color(acronym: &str) -> u32 {
    match acronym {
        "HD" | "DT" | "NC" | "HR" | "FL" | "SD" | "PF" => 0xff6666,
        "EZ" | "NF" | "HT" => 0xb3ff66,
        "SO" | "AP" | "RX" => 0x66ccff,
        "TD" => 0xffcc22,
        _ => MOD_FALLBACK,
    }
}

pub fn mod_name(acronym: &str) -> &str {
    match acronym {
        "HD" => "Hidden",
        "DT" => "Double Time",
        "NC" => "Nightcore",
        "HR" => "Hard Rock",
        "FL" => "Flashlight",
        "SD" => "Sudden Death",
        "PF" => "Perfect",
        "EZ" => "Easy",
        "NF" => "No Fail",
        "HT" => "Half Time",
        "SO" => "Spun Out",
        "AP" => "Autopilot",
        "RX" => "Relax",
        "TD" => "Touch Device",
        other => other,
    }
}

pub struct Chip {
    pub text: &'static str,
    pub background: u32,
    pub ink: u32,
}

pub fn status_chip(status: Option<MapStatus>) -> Option<Chip> {
    let (text, background, ink) = match status? {
        MapStatus::Loved => ("loved", 0xff66ab, 0x1b1825),
        MapStatus::Qualified => ("qualified", 0x66ccff, 0x1b1825),
        MapStatus::Graveyard => ("graveyard", 0x55535c, 0xe5e2ec),
        MapStatus::Unknown => ("unknown", 0x3a3743, 0x9f9aac),
        _ => return None,
    };
    Some(Chip {
        text,
        background,
        ink,
    })
}

pub fn beatmap_link(id: Option<u32>) -> String {
    id.map_or_else(String::new, |id| format!("b/{id}"))
}

pub fn weighted_text(weight: f64, weighted: f64) -> String {
    format!("{} · {weighted:.1}", weight_percent(weight))
}

pub fn lost_text(pp: f64, kept: f64) -> String {
    format!("\u{2212}{:.1} pp", (pp - kept).max(0.0))
}

fn counts_today(kept: f64, counted: f64) -> String {
    if counted - kept >= 0.05 {
        format!(" \u{b7} counts {counted:.1} pp today")
    } else {
        String::new()
    }
}

fn kept_tip(kept: f64, counted: f64) -> String {
    format!("osu! kept {kept:.1} pp{}", counts_today(kept, counted))
}

fn weight_tip(weight: f64, weighted: f64) -> String {
    format!(
        "weighted {} \u{2192} {weighted:.1} pp",
        weight_percent(weight)
    )
}

pub const MOD_PILL_WIDTH: f32 = 30.0;
pub const MOD_PILL_GAP: f32 = 2.0;

thread_local! {
    static MOD_ICONS: std::collections::HashMap<&'static str, slint::Image> = crate::share::art::MODS
        .iter()
        .map(|(name, png)| (*name, slint::Image::from_rgba8(crate::share::art::buffer(png))))
        .collect();
}

pub fn status_mark(status: Option<MapStatus>, lost: bool) -> (i32, &'static str) {
    match (status, lost) {
        (Some(MapStatus::Loved), true) => (
            2,
            "Lost play on a Loved map: osu! gives no pp there, so the loss counts as if it did",
        ),
        (_, true) => (3, "Lost play"),
        (Some(MapStatus::Ranked), _) => (1, "Ranked"),
        (Some(MapStatus::Approved), _) => (1, "Approved"),
        (Some(MapStatus::Loved), _) => (2, "Loved"),
        (Some(MapStatus::Qualified), _) => (0, "Qualified"),
        (Some(MapStatus::Pending), _) => (0, "Pending"),
        (Some(MapStatus::Wip), _) => (0, "Work in progress"),
        (Some(MapStatus::Graveyard), _) => (0, "Graveyard"),
        (Some(MapStatus::Unknown) | None, _) => (0, "Unknown status"),
    }
}

pub fn mods_width(items: &[Item]) -> f32 {
    let longest = items
        .iter()
        .map(|item| mod_acronyms(&item.mods).len())
        .max()
        .unwrap_or(0);
    if longest == 0 {
        return 0.0;
    }
    longest as f32 * MOD_PILL_WIDTH + (longest - 1) as f32 * MOD_PILL_GAP
}

pub(crate) fn color(rgb: u32) -> Color {
    Color::from_rgb_u8((rgb >> 16) as u8, (rgb >> 8) as u8, rgb as u8)
}

fn mod_pills(mods: &str) -> ModelRc<ModPill> {
    let pills: Vec<ModPill> = mod_acronyms(mods)
        .into_iter()
        .map(|acronym| {
            let icon = MOD_ICONS.with(|icons| icons.get(acronym).cloned());
            ModPill {
                text: acronym.into(),
                name: mod_name(acronym).into(),
                color: color(mod_color(acronym)),
                has_icon: icon.is_some(),
                icon: icon.unwrap_or_default(),
            }
        })
        .collect();
    ModelRc::new(VecModel::from(pills))
}

fn marked_lost(item: &Item) -> bool {
    match &item.detail {
        Detail::Lost { .. } => item.status == Some(MapStatus::Loved),
        Detail::Weighted { lost, .. } => *lost,
    }
}

pub fn row(item: &Item) -> ScoreRow {
    let (rank, rank_color) = rank_style(item.grade);
    let (place, sub_red, pp_tip, lost) = match &item.detail {
        Detail::Lost {
            kept_pp,
            counted_pp,
        } => (
            String::new(),
            lost_text(item.pp, *counted_pp),
            kept_tip(*kept_pp, *counted_pp),
            false,
        ),
        Detail::Weighted {
            place,
            weight,
            weighted,
            lost,
        } => (
            place.to_string(),
            String::new(),
            weight_tip(*weight, *weighted),
            *lost,
        ),
    };
    let mark = status_mark(item.status, marked_lost(item));
    ScoreRow {
        rank: rank.into(),
        rank_color: color(rank_color),
        place: place.into(),
        title: item.title.as_str().into(),
        artist: item.artist.as_str().into(),
        version: item.version.as_str().into(),
        creator: item.creator.as_str().into(),
        date: item.date.as_str().into(),
        date_short: item.date_short.as_str().into(),
        link: beatmap_link(item.beatmap_id).into(),
        beatmap_id: item.beatmap_id.map_or(0, |id| id as i32),
        mods: mod_pills(&item.mods),
        acc: format!("{:.2}%", item.accuracy).into(),
        pp: format!("{:.0}", item.pp).into(),
        sub: "".into(),
        sub_red: sub_red.into(),
        pp_tip: pp_tip.into(),
        lost,
        fresh: item.fresh,
        replay: item.replay,
        status_icon: mark.0,
        status_tip: mark.1.into(),
    }
}

pub fn score_info(item: &Item) -> ScoreInfo {
    let (rank, rank_color) = rank_style(item.grade);
    let by = (!item.artist.is_empty()).then(|| format!("by {}", item.artist));
    let mapper = (!item.creator.is_empty()).then(|| format!("mapped by {}", item.creator));
    let byline: Vec<String> = [by, mapper].into_iter().flatten().collect();
    let (loss, weight, kept) = match &item.detail {
        Detail::Lost {
            kept_pp,
            counted_pp,
        } => (
            lost_text(item.pp, *counted_pp),
            String::new(),
            match item.kept_score {
                Some(score) => format!(
                    "osu! kept a play with a score of {} and {kept_pp:.1} pp{}",
                    thousands(f64::from(score)),
                    counts_today(*kept_pp, *counted_pp)
                ),
                None => kept_tip(*kept_pp, *counted_pp),
            },
        ),
        Detail::Weighted {
            weight, weighted, ..
        } => (
            String::new(),
            weight_tip(*weight, *weighted),
            item.kept_pp
                .map_or_else(String::new, |kept| kept_tip(kept, kept)),
        ),
    };
    let mark = status_mark(item.status, false);
    ScoreInfo {
        rank: rank.into(),
        rank_color: color(rank_color),
        title: item.title.as_str().into(),
        byline: byline.join(" \u{b7} ").into(),
        version: item.version.as_str().into(),
        mods: mod_pills(&item.mods),
        score: thousands(item.score as f64).into(),
        accuracy: format!("{:.2}%", item.accuracy).into(),
        combo: item
            .combo
            .map_or_else(String::new, |combo| {
                format!("{}x", thousands(f64::from(combo)))
            })
            .into(),
        n100: item.hits.n100.to_string().into(),
        n50: item.hits.n50.to_string().into(),
        misses: item.hits.misses.to_string().into(),
        pp: format!("{:.0}", item.pp).into(),
        loss: loss.into(),
        weight: weight.into(),
        kept: kept.into(),
        date: item.date.as_str().into(),
        status_icon: mark.0,
        status_tip: mark.1.into(),
        beatmap_id: item.beatmap_id.map_or(0, |id| id as i32),
    }
}

pub fn foot(table: &Table, tab: Tab) -> ModelRc<FootItem> {
    let items: Vec<FootItem> = table
        .footer(tab)
        .into_iter()
        .zip(table.footer_tones(tab))
        .map(|((label, value), tone)| match value.split_once(" → ") {
            Some((now, potential)) => FootItem {
                tone,
                label: label.into(),
                value: format!("{now} →").into(),
                tail: potential.into(),
            },
            None => FootItem {
                tone,
                label: label.into(),
                value: value.into(),
                tail: "".into(),
            },
        })
        .collect();
    ModelRc::new(VecModel::from(items))
}

pub struct RowsModel {
    table: Rc<RefCell<Table>>,
    tab: Cell<Tab>,
    shown: RefCell<Option<Vec<usize>>>,
    notify: ModelNotify,
}

impl RowsModel {
    pub fn new(table: Rc<RefCell<Table>>) -> Self {
        Self {
            table,
            tab: Cell::new(Tab::Lost),
            shown: RefCell::new(None),
            notify: ModelNotify::default(),
        }
    }

    pub fn show(&self, tab: Tab) {
        self.tab.set(tab);
        *self.shown.borrow_mut() = None;
        self.notify.reset();
    }

    pub fn narrow(&self, rows: Option<Vec<usize>>) {
        *self.shown.borrow_mut() = rows;
        self.notify.reset();
    }

    pub fn source(&self, row: usize) -> Option<usize> {
        match &*self.shown.borrow() {
            Some(rows) => rows.get(row).copied(),
            None => Some(row),
        }
    }

    pub fn refresh(&self) {
        self.notify.reset();
    }
}

impl Model for RowsModel {
    type Data = ScoreRow;

    fn row_count(&self) -> usize {
        match &*self.shown.borrow() {
            Some(rows) => rows.len(),
            None => self.table.borrow().rows(self.tab.get()).len(),
        }
    }

    fn row_data(&self, row_index: usize) -> Option<ScoreRow> {
        let index = self.source(row_index)?;
        let tab = self.tab.get();
        let mut shown = self.table.borrow().rows(tab).get(index).map(row)?;
        if tab == Tab::Lost {
            shown.place = (index + 1).to_string().into();
        }
        Some(shown)
    }

    fn model_tracker(&self) -> &dyn ModelTracker {
        &self.notify
    }
}

#[cfg(test)]
mod tests {
    use jiff::tz::TimeZone;
    use lost_scores_app::history::{SavedScan, VERSION};
    use lost_scores_app::rows::{Hits, LostRow};
    use lost_scores_core::grade::Grade;
    use lost_scores_core::maps::MapStatus;
    use slint::Model;

    use super::{
        beatmap_link, foot, lost_text, mod_acronyms, mod_color, mods_width, rank_style, row,
        score_info, status_chip, weighted_text,
    };
    use crate::table::{Tab, Table};

    fn potential_foot() -> Vec<crate::FootItem> {
        let mut scan = SavedScan {
            version: VERSION,
            made_at: 1_794_649_471,
            player_id: 1,
            player_name: "Player".into(),
            include_all: false,
            check_missing: false,
            lost: Vec::new(),
            lost_total: 0,
            lost_ranked: 0,
            before_cutoff: None,
            timeline: None,
            potential: None,
        };
        scan.potential = Some(lost_scores_app::pipeline::PotentialResult {
            current_pp: 8479.0,
            potential_pp: 8668.0,
            current_accuracy: 98.38,
            potential_accuracy: 97.95,
            global_rank: Some(14_856),
            lost_in_top: 2,
            rows: Vec::new(),
            online: Vec::new(),
            unranked: None,
        });
        let table = Table::in_zone(&scan, &TimeZone::UTC);
        foot(&table, Tab::Top).iter().collect()
    }

    #[test]
    fn only_the_potential_accuracy_takes_the_tone_in_the_potential_foot() {
        let items = potential_foot();
        let accuracy = &items[3];
        assert_eq!(accuracy.label, "Accuracy");
        assert_eq!(accuracy.value, "98.38% →");
        assert_eq!(accuracy.tail, "97.95%");
        assert_eq!(accuracy.tone, -1);
        assert_eq!(items[0].value, "8,479 pp");
        assert_eq!(items[0].tone, 0);
        assert_eq!(items[0].tail, "");
    }

    #[test]
    fn the_lost_plays_number_in_the_top_is_red() {
        let items = potential_foot();
        assert_eq!(items[4].label, "Lost plays in your top");
        assert_eq!(items[4].value, "2");
        assert_eq!(items[4].tone, -1);
    }

    #[test]
    fn grades_use_the_osu_colours() {
        assert_eq!(rank_style(Grade::X), ("SS", 0xde31ae));
        assert_eq!(rank_style(Grade::S), ("S", 0x02b5c3));
        assert_eq!(rank_style(Grade::A), ("A", 0x88da20));
        assert_eq!(rank_style(Grade::B), ("B", 0xe3b130));
        assert_eq!(rank_style(Grade::C), ("C", 0xff8e5d));
        assert_eq!(rank_style(Grade::D), ("D", 0xff5a5a));
        assert_eq!(rank_style(Grade::XH).0, "SS");
        assert_eq!(rank_style(Grade::SH).0, "S");
        assert_ne!(rank_style(Grade::SH).1, rank_style(Grade::S).1);
    }

    #[test]
    fn mods_are_split_in_pairs_and_coloured_by_type() {
        assert_eq!(mod_acronyms("HDDT"), ["HD", "DT"]);
        assert!(mod_acronyms("").is_empty());
        assert_eq!(mod_color("HD"), 0xff6666);
        assert_eq!(mod_color("EZ"), 0xb3ff66);
        assert_eq!(mod_color("SO"), 0x66ccff);
        assert_eq!(mod_color("TD"), 0xffcc22);
    }

    #[test]
    fn only_special_statuses_get_a_chip() {
        assert_eq!(
            status_chip(Some(MapStatus::Loved)).unwrap().background,
            0xff66ab
        );
        assert_eq!(
            status_chip(Some(MapStatus::Qualified)).unwrap().background,
            0x66ccff
        );
        assert_eq!(
            status_chip(Some(MapStatus::Graveyard)).unwrap().text,
            "graveyard"
        );
        assert_eq!(
            status_chip(Some(MapStatus::Unknown)).unwrap().text,
            "unknown"
        );
        assert!(status_chip(Some(MapStatus::Ranked)).is_none());
        assert!(status_chip(None).is_none());
    }

    #[test]
    fn sub_texts_follow_the_spec() {
        assert_eq!(weighted_text(0.95, 440.84), "95% · 440.8");
        assert_eq!(weighted_text(0.95_f64.powi(104), 1.9), "0.48% · 1.9");
        assert_eq!(weighted_text(0.95_f64.powi(199), 0.0), "<0.01% · 0.0");
        assert_eq!(lost_text(411.87, 400.0), "\u{2212}11.9 pp");
        assert_eq!(beatmap_link(Some(77)), "b/77");
        assert_eq!(beatmap_link(None), "");
    }

    #[test]
    fn a_row_keeps_cyrillic_and_japanese_titles_whole() {
        let lost = LostRow {
            pp: 111.87,
            kept_pp: 100.0,
            counted_pp: None,
            score: 1_234_567,
            kept_score: 1_000_000,
            mods: "HDDT".into(),
            unix_time: 1_725_406_740,
            played: "2024-09-03".into(),
            status: MapStatus::Loved,
            beatmap_md5: "0b577cbe9bc774600d20cfa17c0aa94c".into(),
            beatmap_id: Some(5),
            beatmapset_id: None,
            artist: "Кино".into(),
            title: "ようこそジャパリパークへ".into(),
            version: "Insane".into(),
            file: "a.osr".into(),
            creator: "Mapper".into(),
            hits: Hits {
                n300: 400,
                n100: 12,
                n50: 3,
                misses: 1,
            },
            accuracy: 98.5,
            grade: Grade::A,
            max_combo: 500,
        };
        let scan = SavedScan {
            version: VERSION,
            made_at: 1_725_406_740,
            player_id: 1,
            player_name: "Player".into(),
            include_all: false,
            check_missing: false,
            lost: vec![lost],
            lost_total: 1,
            lost_ranked: 0,
            before_cutoff: None,
            timeline: None,
            potential: None,
        };
        let table = Table::in_zone(&scan, &TimeZone::UTC);
        let shown = row(&table.rows(Tab::Lost)[0]);
        assert_eq!(shown.artist, "Кино");
        assert_eq!(shown.title, "ようこそジャパリパークへ");
        assert_eq!(shown.sub_red, "\u{2212}11.9 pp");
        assert_eq!(shown.pp_tip, "osu! kept 100.0 pp");
        assert_eq!(shown.status_icon, 2);
        assert_eq!(shown.link, "b/5");
        assert_eq!(shown.mods.row_count(), 2);
    }

    #[test]
    fn rows_mark_their_status_with_the_icons_of_the_site() {
        use super::status_mark;

        assert_eq!(status_mark(Some(MapStatus::Ranked), false), (1, "Ranked"));
        assert_eq!(
            status_mark(Some(MapStatus::Approved), false),
            (1, "Approved")
        );
        assert_eq!(status_mark(Some(MapStatus::Loved), false), (2, "Loved"));
        assert_eq!(
            status_mark(Some(MapStatus::Graveyard), false),
            (0, "Graveyard")
        );
        assert_eq!(status_mark(None, false), (0, "Unknown status"));
        assert_eq!(status_mark(Some(MapStatus::Ranked), true), (3, "Lost play"));
        assert_eq!(
            status_mark(Some(MapStatus::Loved), true),
            (
                2,
                "Lost play on a Loved map: osu! gives no pp there, so the loss counts as if it did"
            )
        );
        let lost_ranked = LostRow {
            status: MapStatus::Ranked,
            ..lost_row()
        };
        let lost_loved = LostRow {
            status: MapStatus::Loved,
            ..lost_row()
        };
        let scan = SavedScan {
            version: VERSION,
            made_at: 1_725_406_740,
            player_id: 1,
            player_name: "Player".into(),
            include_all: true,
            check_missing: false,
            lost: vec![lost_ranked, lost_loved],
            lost_total: 2,
            lost_ranked: 1,
            before_cutoff: None,
            timeline: None,
            potential: None,
        };
        let table = Table::in_zone(&scan, &TimeZone::UTC);
        let marks: Vec<i32> = table
            .rows(Tab::Lost)
            .iter()
            .map(|item| row(item).status_icon)
            .collect();
        assert_eq!(marks, [1, 2]);
    }

    #[test]
    fn lost_plays_are_numbered_in_the_order_they_are_listed() {
        let lost: Vec<LostRow> = [300.0, 100.0, 200.0]
            .map(|pp| LostRow {
                pp,
                title: format!("T{pp}"),
                ..lost_row()
            })
            .to_vec();
        let scan = SavedScan {
            version: VERSION,
            made_at: 1_725_406_740,
            player_id: 1,
            player_name: "Player".into(),
            include_all: false,
            check_missing: false,
            lost,
            lost_total: 3,
            lost_ranked: 3,
            before_cutoff: None,
            timeline: None,
            potential: None,
        };
        let table = std::rc::Rc::new(std::cell::RefCell::new(Table::in_zone(
            &scan,
            &TimeZone::UTC,
        )));
        let model = super::RowsModel::new(table);
        model.show(Tab::Lost);
        let places: Vec<String> = (0..3)
            .map(|index| model.row_data(index).unwrap().place.to_string())
            .collect();
        assert_eq!(places, ["1", "2", "3"]);
        model.narrow(Some(vec![2]));
        assert_eq!(model.row_data(0).unwrap().place, "3");
    }

    #[test]
    fn a_lost_row_is_measured_against_what_osu_counts_now() {
        let lost = LostRow {
            pp: 356.0,
            kept_pp: 240.0,
            counted_pp: Some(320.0),
            score: 9_000_000,
            kept_score: 9_500_000,
            mods: "HD".into(),
            unix_time: 1_700_000_000,
            played: "2023-11-14".into(),
            status: MapStatus::Ranked,
            beatmap_md5: "0b577cbe9bc774600d20cfa17c0aa94c".into(),
            beatmap_id: Some(6),
            beatmapset_id: None,
            artist: "A".into(),
            title: "T".into(),
            version: "V".into(),
            file: "b.osr".into(),
            creator: "M".into(),
            hits: Hits {
                n300: 400,
                n100: 2,
                n50: 0,
                misses: 0,
            },
            accuracy: 99.6,
            grade: Grade::S,
            max_combo: 600,
        };
        let scan = SavedScan {
            version: VERSION,
            made_at: 1_725_406_740,
            player_id: 1,
            player_name: "Player".into(),
            include_all: false,
            check_missing: false,
            lost: vec![lost],
            lost_total: 1,
            lost_ranked: 1,
            before_cutoff: None,
            timeline: None,
            potential: None,
        };
        let table = Table::in_zone(&scan, &TimeZone::UTC);
        let shown = row(&table.rows(Tab::Lost)[0]);
        assert_eq!(shown.sub_red, "\u{2212}36.0 pp");
        assert_eq!(
            shown.pp_tip,
            "osu! kept 240.0 pp \u{b7} counts 320.0 pp today"
        );
        assert!(
            table
                .footer(Tab::Lost)
                .contains(&("Average loss".to_owned(), "36.0 pp".to_owned()))
        );
    }

    fn one_row_table(lost: LostRow) -> Table {
        let scan = SavedScan {
            version: VERSION,
            made_at: 1_725_406_740,
            player_id: 1,
            player_name: "Player".into(),
            include_all: true,
            check_missing: false,
            lost: vec![lost],
            lost_total: 1,
            lost_ranked: 1,
            before_cutoff: None,
            timeline: None,
            potential: None,
        };
        Table::in_zone(&scan, &TimeZone::UTC)
    }

    #[test]
    fn the_score_of_a_lost_play_tells_everything_about_it() {
        let table = one_row_table(LostRow {
            pp: 415.04,
            kept_pp: 331.8,
            counted_pp: Some(340.0),
            score: 871_349,
            kept_score: 942_801,
            mods: "HDDT".into(),
            unix_time: 1_725_406_740,
            beatmap_id: Some(42),
            accuracy: 98.654,
            max_combo: 774,
            hits: Hits {
                n300: 500,
                n100: 12,
                n50: 3,
                misses: 1,
            },
            ..lost_row()
        });
        let shown = score_info(&table.rows(Tab::Lost)[0]);
        assert_eq!(shown.title, "T");
        assert_eq!(shown.byline, "by A \u{b7} mapped by C");
        assert_eq!(shown.version, "V");
        assert_eq!(shown.score, "871,349");
        assert_eq!(shown.accuracy, "98.65%");
        assert_eq!(shown.combo, "774x");
        assert_eq!(shown.n100, "12");
        assert_eq!(shown.n50, "3");
        assert_eq!(shown.misses, "1");
        assert_eq!(shown.pp, "415");
        assert_eq!(shown.loss, "\u{2212}75.0 pp");
        assert_eq!(
            shown.kept,
            "osu! kept a play with a score of 942,801 and 331.8 pp \u{b7} counts 340.0 pp today"
        );
        assert_eq!(shown.date, "3 September 2024 \u{b7} 23:39");
        assert_eq!(shown.beatmap_id, 42);
        assert_eq!(
            (shown.status_icon, shown.status_tip.as_str()),
            (1, "Ranked")
        );
        assert_eq!(shown.mods.row_count(), 2);
        assert!(shown.weight.is_empty());
    }

    #[test]
    fn the_score_of_a_top_play_tells_its_weight_and_hides_what_is_not_known() {
        let item = crate::table::Item::weighted_for_tests(1, 440.0, 0.95, 418.0);
        let shown = score_info(&item);
        assert_eq!(shown.weight, "weighted 95% \u{2192} 418.0 pp");
        assert_eq!(row(&item).pp_tip, "weighted 95% \u{2192} 418.0 pp");
        assert!(row(&item).sub.is_empty());
        assert!(shown.combo.is_empty());
        assert!(shown.kept.is_empty());
        assert!(shown.loss.is_empty());
    }

    #[test]
    fn mods_are_named_in_full() {
        let table = one_row_table(LostRow {
            mods: "EZHDDTFL".into(),
            ..lost_row()
        });
        let shown = row(&table.rows(Tab::Lost)[0]);
        let names: Vec<_> = shown.mods.iter().map(|one| one.name.to_string()).collect();
        assert_eq!(names, ["Easy", "Hidden", "Double Time", "Flashlight"]);
        assert_eq!(super::mod_name("XX"), "XX");
    }

    #[test]
    fn mods_column_fits_the_longest_list() {
        let with = |mods: &str| {
            let mut row = lost_row();
            row.mods = mods.into();
            row
        };
        let scan = |rows| SavedScan {
            version: VERSION,
            made_at: 0,
            player_id: 1,
            player_name: "Player".into(),
            include_all: true,
            check_missing: false,
            lost: rows,
            lost_total: 0,
            lost_ranked: 0,
            before_cutoff: None,
            timeline: None,
            potential: None,
        };
        let table = Table::in_zone(
            &scan(vec![with(""), with("HD"), with("HDHRDTFL")]),
            &TimeZone::UTC,
        );
        assert_eq!(mods_width(table.rows(Tab::Lost)), 4.0 * 30.0 + 3.0 * 2.0);
        let table = Table::in_zone(&scan(vec![with(""), with("DT")]), &TimeZone::UTC);
        assert_eq!(mods_width(table.rows(Tab::Lost)), 30.0);
        let table = Table::in_zone(&scan(vec![with("")]), &TimeZone::UTC);
        assert_eq!(mods_width(table.rows(Tab::Lost)), 0.0);
        assert_eq!(mods_width(&[]), 0.0);
    }

    fn lost_row() -> LostRow {
        LostRow {
            pp: 1.0,
            kept_pp: 0.0,
            counted_pp: None,
            score: 1,
            kept_score: 0,
            mods: String::new(),
            unix_time: 0,
            played: String::new(),
            status: MapStatus::Ranked,
            beatmap_md5: String::new(),
            beatmap_id: None,
            beatmapset_id: None,
            artist: "A".into(),
            title: "T".into(),
            version: "V".into(),
            file: "a.osr".into(),
            creator: "C".into(),
            hits: Hits {
                n300: 1,
                n100: 0,
                n50: 0,
                misses: 0,
            },
            accuracy: 100.0,
            grade: Grade::A,
            max_combo: 1,
        }
    }
}
