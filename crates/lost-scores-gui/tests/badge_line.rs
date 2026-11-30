use lost_scores_gui::ShareBadge;
use lost_scores_gui::share::render::use_offscreen_platform;

#[test]
fn the_player_summary_fits_with_the_longest_values() {
    use_offscreen_platform().unwrap();
    let badge = ShareBadge::new().unwrap();
    badge.set_nick("Player".into());
    badge.set_rank("#123,456".into());
    badge.set_pp("12,345".into());
    badge.set_date("17 Sep 2026".into());
    badge.set_lost("\u{2212}12,345.6".into());
    badge.set_reworks("\u{2248}\u{2212}1,234".into());
    badge.set_peak("\u{2248}12,345".into());
    assert!(badge.get_summary_fits());
}
