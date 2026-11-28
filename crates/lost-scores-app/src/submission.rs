use anyhow::Result;
use lost_scores_core::pp::FORMULA;
use serde::Serialize;

use crate::history::SavedScan;

#[derive(Serialize)]
struct Body<'a> {
    app: &'a str,
    formula: &'a str,
    scan: &'a SavedScan,
}

pub fn body(scan: &SavedScan) -> Result<Vec<u8>> {
    let mut sent = scan.clone();
    if let Some(top) = sent.potential.as_mut() {
        top.unranked = None;
    }
    if let Some(timeline) = sent.timeline.as_mut() {
        timeline.fair = None;
    }
    Ok(serde_json::to_vec(&Body {
        app: env!("CARGO_PKG_VERSION"),
        formula: FORMULA,
        scan: &sent,
    })?)
}

#[cfg(test)]
mod tests {
    use lost_scores_core::pp::FORMULA;

    use super::body;
    use crate::history::{SavedScan, VERSION};
    use crate::pipeline::{PotentialResult, UnrankedTop};
    use crate::timeline::SavedTimeline;

    fn scan() -> SavedScan {
        SavedScan {
            version: VERSION,
            made_at: 1_800_000_000,
            player_id: 7,
            player_name: "Lemon".into(),
            include_all: false,
            check_missing: true,
            lost: Vec::new(),
            lost_total: 3,
            lost_ranked: 2,
            before_cutoff: None,
            timeline: None,
            potential: None,
        }
    }

    #[test]
    fn the_body_carries_the_scan_and_both_versions() {
        let scan = scan();
        let sent: serde_json::Value = serde_json::from_slice(&body(&scan).unwrap()).unwrap();
        assert_eq!(FORMULA, "2026.1026.0");
        assert_eq!(sent["app"], env!("CARGO_PKG_VERSION"));
        assert_eq!(sent["formula"], FORMULA);
        assert_eq!(sent["scan"], serde_json::to_value(&scan).unwrap());
        assert_eq!(sent.as_object().unwrap().len(), 3);
    }

    #[test]
    fn the_history_goes_with_the_scan_and_the_unranked_top_stays() {
        let mut kept = scan();
        kept.timeline = Some(SavedTimeline {
            made_at: 1_800_000_000,
            first_play: Some(1_500_000_000),
            systems: Vec::new(),
            points: Vec::new(),
            reworks: Vec::new(),
            firsts_then: Vec::new(),
            firsts_now: Vec::new(),
            regains: Vec::new(),
            totals_then: Vec::new(),
            totals_now: Vec::new(),
            stars: Default::default(),
            formulas: vec![8_000.0],
            fair: None,
            playcounts: Vec::new(),
        });
        kept.potential = Some(PotentialResult {
            current_pp: 8_000.0,
            potential_pp: 8_100.0,
            current_accuracy: 98.0,
            potential_accuracy: 98.0,
            global_rank: None,
            lost_in_top: 1,
            rows: Vec::new(),
            online: Vec::new(),
            unranked: Some(UnrankedTop {
                pp: 8_300.0,
                accuracy: 97.9,
                lost_in_top: 2,
                rows: Vec::new(),
            }),
        });
        let sent: serde_json::Value = serde_json::from_slice(&body(&kept).unwrap()).unwrap();
        let mut expected = kept.clone();
        expected.potential.as_mut().unwrap().unranked = None;
        assert_eq!(sent["scan"], serde_json::to_value(&expected).unwrap());
        assert_eq!(
            sent["scan"]["timeline"]["formulas"],
            serde_json::json!([8_000.0])
        );
        assert!(sent["scan"]["potential"].get("unranked").is_none());
    }

    #[test]
    fn the_history_without_overweighted_maps_stays_on_the_computer() {
        let mut kept = scan();
        kept.timeline = Some(SavedTimeline {
            made_at: 1_800_000_000,
            first_play: Some(1_500_000_000),
            systems: Vec::new(),
            points: Vec::new(),
            reworks: Vec::new(),
            firsts_then: Vec::new(),
            firsts_now: Vec::new(),
            regains: Vec::new(),
            totals_then: Vec::new(),
            totals_now: Vec::new(),
            stars: Default::default(),
            formulas: vec![8_000.0],
            fair: Some(crate::timeline::FairHistory {
                points: Vec::new(),
                firsts_then: Vec::new(),
                firsts_now: Vec::new(),
                regains: Vec::new(),
                totals_then: Vec::new(),
                totals_now: Vec::new(),
                reworks: Vec::new(),
                formulas: vec![7_900.0],
            }),
            playcounts: Vec::new(),
        });
        let sent: serde_json::Value = serde_json::from_slice(&body(&kept).unwrap()).unwrap();
        assert_eq!(
            sent["scan"]["timeline"]["formulas"],
            serde_json::json!([8_000.0])
        );
        assert!(sent["scan"]["timeline"].get("fair").is_none());
        assert!(kept.timeline.unwrap().fair.is_some());
    }
}
