pub mod account;
pub mod app;
pub mod avatar;
pub mod clipboard;
pub mod history_panel;
pub mod layout;
pub mod log;
pub mod newest;
pub mod previews;
pub mod scan;
pub mod scans;
pub mod send;
pub mod share;
pub mod table;
pub mod timeline_view;
pub mod update;
pub mod view;
pub mod worker;

use std::path::Path;

use anyhow::Result;
use lost_scores_app::setup;

slint::include_modules!();

pub const APP_ID: &str = "kz.lemon4ik.LostScores";

pub fn show_path(path: &Path) -> String {
    path.display().to_string()
}

pub fn choose_folder(dir: &Path) -> Result<String> {
    setup::resolve_osu_dir(Some(dir)).map(|chosen| show_path(&chosen))
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::rc::Rc;

    use i_slint_backend_testing::{AccessibleRole, ElementHandle};
    use slint::platform::{Key, PointerEventButton, WindowEvent};
    use slint::{ComponentHandle, LogicalPosition, LogicalSize, ModelRc, SharedString, VecModel};

    use super::{
        BarItem, ChartMedal, FootItem, LogEntry, MainWindow, Preview, ShareMilestoneLane,
        ShareMilestonePlay, State, choose_folder,
    };

    fn click_start_scan(window: &MainWindow) {
        ElementHandle::find_by_element_type_name(window, "StartScan")
            .next()
            .unwrap()
            .mock_single_click(PointerEventButton::Left);
    }

    #[test]
    fn clicks_do_not_reach_the_controls_under_the_results_overlay() {
        i_slint_backend_testing::init_integration_test_with_mock_time();
        let window = MainWindow::new().unwrap();
        window.show().unwrap();
        window.window().set_size(LogicalSize::new(650.0, 800.0));
        let started = Rc::new(Cell::new(0));
        let counter = started.clone();
        window
            .global::<State>()
            .on_start_scan(move || counter.set(counter.get() + 1));

        window.window().dispatch_event(WindowEvent::PointerMoved {
            position: LogicalPosition::new(1.0, 1.0),
        });
        click_start_scan(&window);
        assert_eq!(started.get(), 1);

        window.global::<State>().set_show_results(true);
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(250));
        click_start_scan(&window);
        assert_eq!(started.get(), 1);
    }

    #[test]
    fn the_log_opens_from_the_icon_by_the_status() {
        let (window, _calls) = keyboard_window();
        window
            .global::<State>()
            .set_log(ModelRc::new(VecModel::from(vec![LogEntry {
                time: "21:40".into(),
                text: "14982 replays read in 2.7 s".into(),
            }])));
        settle();
        let log_box = || {
            ElementHandle::find_by_element_type_name(&window, "LogBox")
                .next()
                .is_some()
        };
        assert!(!log_box());
        activate(&window, "Log");
        assert!(log_box());
        activate(&window, "Close");
        assert!(!log_box());
    }

    #[test]
    fn the_tiles_open_milestones_and_lost_scores_without_a_mouse() {
        let (window, calls) = keyboard_window();
        let state = window.global::<State>();
        let record = |name: &'static str| {
            let calls = calls.clone();
            move || calls.borrow_mut().push(name)
        };
        state.on_see_history(record("see-history"));
        state.on_see_full_results(record("see-full-results"));
        settle();
        activate(&window, "Milestones");
        activate(&window, "Lost scores");
        assert!(calls.borrow().is_empty());

        state.set_has_results(true);
        settle();
        activate(&window, "Milestones");
        activate(&window, "Lost scores");
        assert_eq!(*calls.borrow(), ["see-history", "see-full-results"]);

        window.window().set_size(LogicalSize::new(1400.0, 800.0));
        settle();
        activate(&window, "Milestones");
        assert_eq!(state.get_feature(), 2);
        activate(&window, "Lost scores");
        assert_eq!(state.get_feature(), 1);
        assert_eq!(calls.borrow().len(), 2);
    }

    #[test]
    fn the_newest_scan_is_listed_above_older_scans() {
        i_slint_backend_testing::init_no_event_loop();
        let window = MainWindow::new().unwrap();
        window.show().unwrap();
        window.window().set_size(LogicalSize::new(650.0, 800.0));
        let labels = [
            "15 Nov 2026 · 10:00",
            "14 Nov 2026 · 09:00",
            "13 Nov 2026 · 08:00",
        ];
        let state = window.global::<State>();
        state.set_scans(ModelRc::new(VecModel::from(
            labels.map(SharedString::from).to_vec(),
        )));
        let selected = Rc::new(Cell::new(-1));
        let chosen = selected.clone();
        state.on_select_scan(move |index| chosen.set(index));
        state.set_has_results(true);
        state.set_show_results(true);
        state.set_scans_open(true);
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(250));

        let find = |label: &str| {
            let found: Vec<_> = ElementHandle::find_by_accessible_label(&window, label).collect();
            assert_eq!(found.len(), 1, "{label}");
            found.into_iter().next().unwrap()
        };
        let y = |label: &str| find(label).absolute_position().y;
        assert!(y(labels[0]) < y("Older scans"));
        assert!(y("Older scans") < y(labels[1]));
        assert!(y(labels[1]) < y(labels[2]));

        find(labels[2]).mock_single_click(PointerEventButton::Left);
        assert_eq!(selected.get(), 2);
    }

    #[test]
    fn the_crosses_stay_left_of_the_scan_lists_scrollbar() {
        i_slint_backend_testing::init_no_event_loop();
        let window = MainWindow::new().unwrap();
        window.show().unwrap();
        window.window().set_size(LogicalSize::new(650.0, 800.0));
        let labels: Vec<SharedString> = (0..14)
            .map(|n| SharedString::from(format!("{} Nov 2026 · 09:00", 14 - n)))
            .collect();
        let state = window.global::<State>();
        state.set_scans(ModelRc::new(VecModel::from(labels)));
        state.set_has_results(true);
        state.set_show_results(true);
        state.set_scans_open(true);
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(250));

        let bars: Vec<_> = ElementHandle::find_by_element_type_name(&window, "ScrollBar")
            .map(|bar| bar.absolute_position().x)
            .collect();
        assert!(!bars.is_empty(), "no scrollbar found");
        let popup_bar = bars.iter().copied().fold(f32::MIN, f32::max);
        let crosses: Vec<_> =
            ElementHandle::find_by_accessible_label(&window, "Delete this scan").collect();
        assert!(!crosses.is_empty());
        for cross in crosses {
            let right = cross.absolute_position().x + cross.size().width;
            assert!(
                right <= popup_bar,
                "cross right {right}, scrollbar {popup_bar}"
            );
        }
    }

    #[test]
    fn only_older_scans_have_a_delete_button() {
        i_slint_backend_testing::init_no_event_loop();
        let window = MainWindow::new().unwrap();
        window.show().unwrap();
        window.window().set_size(LogicalSize::new(650.0, 800.0));
        let labels = [
            "15 November 2026 · 10:00",
            "14 November 2026 · 09:00",
            "13 November 2026 · 08:00",
        ];
        let state = window.global::<State>();
        state.set_scans(ModelRc::new(VecModel::from(
            labels.map(SharedString::from).to_vec(),
        )));
        let deleted = Rc::new(Cell::new(-1));
        let older = Rc::new(Cell::new(0));
        let (one, many) = (deleted.clone(), older.clone());
        state.on_delete_scan(move |index| one.set(index));
        state.on_delete_older_scans(move || many.set(many.get() + 1));
        state.set_has_results(true);
        state.set_show_results(true);
        state.set_scans_open(true);
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(250));

        let buttons: Vec<_> =
            ElementHandle::find_by_accessible_label(&window, "Delete this scan").collect();
        assert_eq!(buttons.len(), 2);
        buttons[1].mock_single_click(PointerEventButton::Left);
        assert_eq!(deleted.get(), 2);
        buttons[0].mock_single_click(PointerEventButton::Left);
        assert_eq!(deleted.get(), 1);

        ElementHandle::find_by_accessible_label(&window, "Delete older scans")
            .next()
            .unwrap()
            .mock_single_click(PointerEventButton::Left);
        assert_eq!(older.get(), 1);
    }

    #[test]
    fn delete_older_scans_is_set_apart_below_the_list() {
        i_slint_backend_testing::init_no_event_loop();
        let window = MainWindow::new().unwrap();
        window.show().unwrap();
        window.window().set_size(LogicalSize::new(650.0, 800.0));
        let labels = [
            "15 November 2026 · 10:00",
            "14 November 2026 · 09:00",
            "13 November 2026 · 08:00",
        ];
        let state = window.global::<State>();
        state.set_scans(ModelRc::new(VecModel::from(
            labels.map(SharedString::from).to_vec(),
        )));
        state.set_has_results(true);
        state.set_show_results(true);
        state.set_scans_open(true);
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(250));

        let y = |label: &str| {
            ElementHandle::find_by_accessible_label(&window, label)
                .next()
                .unwrap()
                .absolute_position()
                .y
        };
        let gap = y("Delete older scans") - y(labels[2]);
        assert!(gap >= 33.0, "gap {gap}");
    }

    #[test]
    fn a_menu_with_one_scan_keeps_the_folder_row_right_below_it() {
        i_slint_backend_testing::init_no_event_loop();
        let window = MainWindow::new().unwrap();
        window.show().unwrap();
        window.window().set_size(LogicalSize::new(650.0, 800.0));
        let label = "15 November 2026 · 10:00";
        let state = window.global::<State>();
        state.set_scans(ModelRc::new(VecModel::from(vec![SharedString::from(
            label,
        )])));
        state.set_has_results(true);
        state.set_show_results(true);
        state.set_scans_open(true);
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(250));

        let middle = |label: &str| {
            let element = ElementHandle::find_by_accessible_label(&window, label)
                .next()
                .unwrap();
            element.absolute_position().y + element.size().height / 2.0
        };
        let gap = middle("Open the scan folder") - middle(label);
        assert!((gap - 41.0).abs() < 1.0, "gap {gap}");
    }

    #[test]
    fn start_scan_sees_the_text_still_being_typed_in_the_plays_box() {
        i_slint_backend_testing::init_no_event_loop();
        let window = MainWindow::new().unwrap();
        window.show().unwrap();
        window.window().set_size(LogicalSize::new(1400.0, 800.0));
        let seen = Rc::new(std::cell::RefCell::new(String::from("unset")));
        let record = seen.clone();
        let weak = window.as_weak();
        let state = window.global::<State>();
        state.set_connected(true);
        state.set_has_results(true);
        show_pictures(&state, true);
        state.on_start_scan(move || {
            let window = weak.upgrade().unwrap();
            *record.borrow_mut() = window.global::<State>().get_scores_pending().to_string();
        });
        settle();

        ElementHandle::find_by_element_type_name(&window, "ScoresBox")
            .next()
            .unwrap()
            .mock_single_click(PointerEventButton::Left);
        for event in [
            WindowEvent::KeyPressed { text: "3".into() },
            WindowEvent::KeyReleased { text: "3".into() },
        ] {
            window.window().dispatch_event(event);
        }
        click_start_scan(&window);
        assert_eq!(*seen.borrow(), "3");
    }

    fn images_window(width: f32, labels: &[&str]) -> MainWindow {
        i_slint_backend_testing::init_no_event_loop();
        make_images_window(width, labels)
    }

    fn make_images_window(width: f32, labels: &[&str]) -> MainWindow {
        let window = MainWindow::new().unwrap();
        window.show().unwrap();
        window.window().set_size(LogicalSize::new(width, 800.0));
        let state = window.global::<State>();
        state.set_has_results(true);
        state.set_show_results(true);
        state.set_has_images(!labels.is_empty());
        let previews: Vec<Preview> = labels
            .iter()
            .map(|label| Preview {
                label: (*label).into(),
                section: "".into(),
                image: slint::Image::default(),
                width: 0.0,
                height: 0.0,
                ready: false,
            })
            .collect();
        state.set_previews(ModelRc::new(VecModel::from(previews)));
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(250));
        window
    }

    fn show_pictures(state: &State<'_>, on: bool) {
        state.set_show_results(!on);
        state.set_feature(if on { 4 } else { 1 });
    }

    fn count(window: &MainWindow, type_name: &str) -> usize {
        ElementHandle::find_by_element_type_name(window, type_name).count()
    }

    #[test]
    fn the_table_has_lost_plays_and_potential_top_and_the_pictures_panel_has_no_tabs() {
        let window = images_window(650.0, &["Lost Scores"]);
        let mut tabs: Vec<_> = ElementHandle::find_by_element_type_name(&window, "Tab")
            .map(|tab| (tab.absolute_position().x, tab.accessible_label().unwrap()))
            .collect();
        tabs.sort_by(|a, b| a.0.total_cmp(&b.0));
        let labels: Vec<_> = tabs.iter().map(|(_, label)| label.as_str()).collect();
        assert_eq!(labels, ["Lost plays", "Potential Top"]);
        show_pictures(&window.global::<State>(), true);
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(250));
        assert_eq!(count(&window, "Tab"), 0);
    }

    #[test]
    fn the_tab_buttons_ask_for_the_tables() {
        let window = images_window(650.0, &["Lost Scores"]);
        let calls = Rc::new(std::cell::RefCell::new(Vec::new()));
        let tables = calls.clone();
        window
            .global::<State>()
            .on_set_tab(move |index| tables.borrow_mut().push(index));
        for label in ["Lost plays", "Potential Top"] {
            ElementHandle::find_by_element_type_name(&window, "Tab")
                .find(|tab| tab.accessible_label().as_deref() == Some(label))
                .unwrap()
                .mock_single_click(PointerEventButton::Left);
        }
        assert_eq!(*calls.borrow(), [0, 1]);
    }

    fn arrows(window: &MainWindow) -> usize {
        ["Previous picture", "Next picture"]
            .iter()
            .map(|label| ElementHandle::find_by_accessible_label(window, label).count())
            .sum()
    }

    #[test]
    fn the_arrows_show_only_in_images_mode_with_pictures() {
        let window = images_window(650.0, &["Badge", "Lost Scores"]);
        let state = window.global::<State>();
        assert_eq!(arrows(&window), 0);
        show_pictures(&state, true);
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(250));
        assert_eq!(arrows(&window), 2);
        state.set_has_images(false);
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(250));
        assert_eq!(arrows(&window), 0);
    }

    #[test]
    fn the_arrows_sit_in_the_bottom_right_corner_and_follow_their_enabled_state() {
        let window = images_window(650.0, &["Badge", "Lost Scores"]);
        let state = window.global::<State>();
        show_pictures(&state, true);
        state.set_next_picture_ok(true);
        let steps = Rc::new(std::cell::RefCell::new(Vec::new()));
        let log = steps.clone();
        state.on_step_picture(move |direction| log.borrow_mut().push(direction));
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(250));
        let find = |label: &str| {
            ElementHandle::find_by_accessible_label(&window, label)
                .next()
                .unwrap()
        };
        let (previous, next) = (find("Previous picture"), find("Next picture"));
        assert!(previous.absolute_position().x < next.absolute_position().x);
        assert!(next.absolute_position().x + next.size().width > 560.0);
        assert!(next.absolute_position().y > 600.0);
        previous.mock_single_click(PointerEventButton::Left);
        next.mock_single_click(PointerEventButton::Left);
        assert_eq!(*steps.borrow(), [1]);
    }

    #[test]
    fn the_pictures_panel_has_no_search_header_tabs_or_foot_in_one_column() {
        i_slint_backend_testing::init_no_event_loop();
        search_and_header_follow_the_tab(650.0);
    }

    #[test]
    fn the_pictures_panel_has_no_search_header_tabs_or_foot_in_two_columns() {
        i_slint_backend_testing::init_no_event_loop();
        search_and_header_follow_the_tab(1600.0);
    }

    fn search_and_header_follow_the_tab(width: f32) {
        {
            let window = make_images_window(width, &["Lost Scores"]);
            let state = window.global::<State>();
            state.set_foot(ModelRc::new(VecModel::from(vec![FootItem {
                label: "Lost plays".into(),
                value: "9".into(),
                tail: "".into(),
                tone: 0,
            }])));
            state.set_search_open(true);
            i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(250));
            assert_eq!(count(&window, "FootPair"), 1, "{width} tables");
            assert_eq!(count(&window, "SearchToggle"), 1, "{width} tables");
            assert_eq!(count(&window, "Tab"), 2, "{width} tables");
            assert_eq!(count(&window, "SearchField"), 1, "{width} tables");
            assert!(count(&window, "HeaderCell") > 0, "{width} tables");
            show_pictures(&state, true);
            i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(250));
            assert_eq!(count(&window, "SearchField"), 0, "{width} images");
            assert_eq!(count(&window, "SearchToggle"), 0, "{width} images");
            assert_eq!(count(&window, "HeaderCell"), 0, "{width} images");
            assert_eq!(count(&window, "FootPair"), 0, "{width} images");
            assert_eq!(count(&window, "Tab"), 0, "{width} images");
        }
    }

    #[test]
    fn one_share_button_sits_in_the_pictures_header_and_none_on_the_pictures() {
        let window = images_window(650.0, &["Badge", "Lost Scores", "Potential Top"]);
        let state = window.global::<State>();
        show_pictures(&state, true);
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(400));
        let labelled =
            |label: &str| ElementHandle::find_by_accessible_label(&window, label).count();
        assert_eq!(labelled("Copy link to all"), 1);
        assert_eq!(labelled("Open"), 0);
        let share = ElementHandle::find_by_accessible_label(&window, "Copy link to all")
            .next()
            .unwrap();
        let selector = ElementHandle::find_by_element_type_name(&window, "ScanSelector")
            .next()
            .unwrap();
        let middle =
            |element: &ElementHandle| element.absolute_position().y + element.size().height / 2.0;
        assert!((middle(&share) - middle(&selector)).abs() < 2.0);
        assert!(share.absolute_position().x > selector.absolute_position().x);
        show_pictures(&state, false);
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(400));
        assert_eq!(labelled("Copy link to all"), 0);
    }

    #[test]
    fn the_share_button_uploads_all_pictures_at_once() {
        let window = images_window(650.0, &["Badge", "Lost Scores", "Potential Top"]);
        let state = window.global::<State>();
        show_pictures(&state, true);
        let uploads = Rc::new(Cell::new(0));
        let seen = uploads.clone();
        state.on_upload_all(move || seen.set(seen.get() + 1));
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(400));
        ElementHandle::find_by_accessible_label(&window, "Copy link to all")
            .next()
            .unwrap()
            .mock_single_click(PointerEventButton::Left);
        assert_eq!(uploads.get(), 1);
        assert_eq!(
            ElementHandle::find_by_accessible_label(&window, "Potential Top").count(),
            0
        );
    }

    #[test]
    fn the_share_button_shows_the_upload_and_ignores_clicks_while_busy() {
        let window = images_window(650.0, &["Badge", "Lost Scores"]);
        let state = window.global::<State>();
        show_pictures(&state, true);
        let uploads = Rc::new(Cell::new(0));
        let seen = uploads.clone();
        state.on_upload_all(move || seen.set(seen.get() + 1));
        state.set_pictures_busy(true);
        state.set_pictures_label("Uploading 2 of 3".into());
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(400));
        let button = |label: &str| {
            ElementHandle::find_by_accessible_label(&window, label)
                .next()
                .unwrap()
        };
        button("Uploading 2 of 3").mock_single_click(PointerEventButton::Left);
        assert_eq!(uploads.get(), 0);
        state.set_pictures_busy(false);
        state.set_pictures_label("Copy link to all".into());
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(50));
        button("Copy link to all").mock_single_click(PointerEventButton::Left);
        assert_eq!(uploads.get(), 1);
    }

    fn picture(window: &MainWindow, label: &str) -> ElementHandle {
        ElementHandle::find_by_accessible_label(window, &format!("{label} picture"))
            .next()
            .unwrap()
    }

    #[test]
    fn a_click_on_a_picture_opens_it() {
        let window = images_window(650.0, &["Badge", "Lost Scores"]);
        let state = window.global::<State>();
        show_pictures(&state, true);
        let opened = Rc::new(std::cell::RefCell::new(Vec::new()));
        let seen = opened.clone();
        state.on_open_image(move |index| seen.borrow_mut().push(index));
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(250));
        picture(&window, "Lost Scores").mock_single_click(PointerEventButton::Left);
        assert_eq!(*opened.borrow(), [1]);
    }

    #[test]
    fn a_right_click_on_a_picture_offers_copy_and_open() {
        let window = images_window(650.0, &["Badge", "Lost Scores"]);
        let state = window.global::<State>();
        show_pictures(&state, true);
        let calls = Rc::new(std::cell::RefCell::new(Vec::new()));
        let (copy, open) = (calls.clone(), calls.clone());
        state.on_copy_image(move |index| copy.borrow_mut().push(("copy", index)));
        state.on_open_image(move |index| open.borrow_mut().push(("open", index)));
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(250));
        let labelled =
            |label: &str| ElementHandle::find_by_accessible_label(&window, label).count();
        assert_eq!(labelled("Copy image"), 0);

        picture(&window, "Badge").mock_single_click(PointerEventButton::Right);
        assert_eq!(labelled("Copy image"), 1);
        assert_eq!(labelled("Open"), 1);
        ElementHandle::find_by_accessible_label(&window, "Copy image")
            .next()
            .unwrap()
            .mock_single_click(PointerEventButton::Left);
        assert_eq!(labelled("Copy image"), 0);

        picture(&window, "Lost Scores").mock_single_click(PointerEventButton::Right);
        ElementHandle::find_by_accessible_label(&window, "Open")
            .next()
            .unwrap()
            .mock_single_click(PointerEventButton::Left);
        assert_eq!(*calls.borrow(), [("copy", 0), ("open", 1)]);
    }

    #[test]
    fn escape_closes_the_picture_menu_before_anything_else() {
        let window = images_window(650.0, &["Badge"]);
        let state = window.global::<State>();
        show_pictures(&state, true);
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(250));
        picture(&window, "Badge").mock_single_click(PointerEventButton::Right);
        assert_eq!(
            ElementHandle::find_by_accessible_label(&window, "Copy image").count(),
            1
        );
        press(&window, Key::Escape);
        assert_eq!(
            ElementHandle::find_by_accessible_label(&window, "Copy image").count(),
            0
        );
        assert_eq!(state.get_feature(), 4);
    }

    #[test]
    fn images_mode_has_no_open_folder_button_and_no_picture_titles() {
        let window = images_window(650.0, &["Lost Scores", "Badge"]);
        show_pictures(&window.global::<State>(), true);
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(250));
        let labelled =
            |label: &str| ElementHandle::find_by_accessible_label(&window, label).count();
        assert_eq!(labelled("Open folder"), 0);
        assert_eq!(labelled("Open the scan's folder"), 0);
        assert_eq!(labelled("Lost Scores"), 0);
        assert_eq!(labelled("Badge"), 0);
        assert_eq!(labelled("Open"), 0);
        assert_eq!(labelled("Copy link to all"), 1);
    }

    #[test]
    fn a_scan_without_images_says_so_and_offers_to_draw_them() {
        let window = images_window(650.0, &[]);
        show_pictures(&window.global::<State>(), true);
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(250));
        assert_eq!(
            ElementHandle::find_by_accessible_label(&window, "No pictures for this scan").count(),
            1
        );
        assert_eq!(
            ElementHandle::find_by_accessible_label(&window, "Draw pictures").count(),
            1
        );
        assert_eq!(
            ElementHandle::find_by_accessible_label(&window, "Open").count(),
            0
        );
        assert_eq!(
            ElementHandle::find_by_accessible_label(&window, "Copy link to all").count(),
            0
        );
    }

    #[test]
    fn the_pictures_button_of_the_card_waits_for_results_and_opens_the_pictures() {
        i_slint_backend_testing::init_no_event_loop();
        for (width, two_columns) in [(1400.0, true), (650.0, false)] {
            let window = MainWindow::new().unwrap();
            window.show().unwrap();
            window.window().set_size(LogicalSize::new(width, 800.0));
            let state = window.global::<State>();
            state.set_connected(true);
            let asked = Rc::new(Cell::new(0));
            let seen = asked.clone();
            state.on_see_pictures(move || seen.set(seen.get() + 1));
            settle();
            let button = || {
                ElementHandle::find_by_accessible_label(&window, "Pictures")
                    .next()
                    .unwrap()
            };
            button().invoke_accessible_default_action();
            assert_eq!((state.get_feature(), asked.get()), (1, 0), "{width}");
            state.set_has_results(true);
            settle();
            button().invoke_accessible_default_action();
            if two_columns {
                assert_eq!((state.get_feature(), asked.get()), (4, 0), "{width}");
            } else {
                assert_eq!((state.get_feature(), asked.get()), (1, 1), "{width}");
            }
        }
    }

    #[test]
    fn the_pictures_panel_has_no_title_and_its_plays_box_sits_level_with_the_button() {
        let window = images_window(1800.0, &["Badge"]);
        let state = window.global::<State>();
        show_pictures(&state, true);
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(250));
        assert!(!state.get_connected());
        assert_eq!(
            ElementHandle::find_by_accessible_label(&window, "Pictures").count(),
            0,
            "no title in the panel and no card button before login"
        );
        let middle =
            |element: ElementHandle| element.absolute_position().y + element.size().height / 2.0;
        let plays = ElementHandle::find_by_element_type_name(&window, "ScoresBox")
            .next()
            .unwrap();
        let share = ElementHandle::find_by_element_type_name(&window, "PicturesButton")
            .next()
            .unwrap();
        assert!((middle(plays) - middle(share)).abs() < 1.0);
    }

    #[test]
    fn the_first_picture_of_a_section_carries_its_heading() {
        let window = images_window(1400.0, &[]);
        let state = window.global::<State>();
        let make = |label: &str, section: &str| Preview {
            label: label.into(),
            section: section.into(),
            image: slint::Image::from_rgba8(slint::SharedPixelBuffer::<slint::Rgba8Pixel>::new(
                400, 60,
            )),
            width: 400.0,
            height: 60.0,
            ready: true,
        };
        state.set_has_images(true);
        state.set_previews(ModelRc::new(VecModel::from(vec![
            make("Badge", "First section"),
            make("Lost Scores", ""),
            make("Milestones", "Second section"),
        ])));
        show_pictures(&state, true);
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(250));
        let top = |label: &str| {
            ElementHandle::find_by_accessible_label(&window, label)
                .next()
                .unwrap()
                .absolute_position()
                .y
        };
        let first = top("First section");
        let second = top("Second section");
        assert!(first < top("Badge picture"));
        assert!(top("Lost Scores picture") < second);
        assert!(second < top("Milestones picture"));
        assert_eq!(
            ElementHandle::find_by_element_type_name(&window, "PicturesPanel").count(),
            1
        );
    }

    #[test]
    fn every_picture_is_centred() {
        let window = images_window(650.0, &[]);
        let state = window.global::<State>();
        let make = |label: &str, width: f32| Preview {
            label: label.into(),
            section: "".into(),
            image: slint::Image::from_rgba8(slint::SharedPixelBuffer::<slint::Rgba8Pixel>::new(
                width as u32,
                60,
            )),
            width,
            height: 60.0,
            ready: true,
        };
        state.set_has_images(true);
        state.set_previews(ModelRc::new(VecModel::from(vec![
            make("Badge", 300.0),
            make("Lost Scores", 500.0),
        ])));
        show_pictures(&state, true);
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(250));

        let image = |width: f32| {
            ElementHandle::find_by_element_type_name(&window, "Image")
                .find(|element| element.size().width == width && element.size().height == 60.0)
                .unwrap()
        };
        let card = ElementHandle::find_by_element_type_name(&window, "PreviewCard")
            .next()
            .unwrap();
        let badge = image(300.0);
        let wide = image(500.0);
        let centre = card.absolute_position().x + card.size().width / 2.0;
        assert!((badge.absolute_position().x + 150.0 - centre).abs() < 1.0);
        assert!((wide.absolute_position().x + 250.0 - centre).abs() < 1.0);
    }

    #[test]
    fn the_header_has_no_share_button_in_one_column() {
        i_slint_backend_testing::init_no_event_loop();
        no_share_button(650.0);
    }

    #[test]
    fn the_header_has_no_share_button_in_two_columns() {
        i_slint_backend_testing::init_no_event_loop();
        no_share_button(1600.0);
    }

    fn no_share_button(width: f32) {
        {
            let window = make_images_window(width, &["Lost Scores"]);
            let share = "Share the images of this scan";
            assert_eq!(
                ElementHandle::find_by_accessible_label(&window, share).count(),
                0
            );
            assert_eq!(count(&window, "ShareButton"), 0);
        }
    }

    #[test]
    fn the_upload_sheet_reports_the_checkbox() {
        i_slint_backend_testing::init_no_event_loop();
        let window = MainWindow::new().unwrap();
        window.show().unwrap();
        window.window().set_size(LogicalSize::new(650.0, 800.0));
        let state = window.global::<State>();
        let answers = Rc::new(std::cell::RefCell::new(Vec::new()));
        let log = answers.clone();
        state.on_confirm_upload(move |remember| log.borrow_mut().push(remember));
        state.set_upload_confirm_open(true);
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(250));

        let upload = || {
            ElementHandle::find_by_accessible_label(&window, "Upload")
                .next()
                .unwrap()
        };
        upload().mock_single_click(PointerEventButton::Left);
        ElementHandle::find_by_accessible_label(&window, "Don't ask again")
            .next()
            .unwrap()
            .mock_single_click(PointerEventButton::Left);
        upload().mock_single_click(PointerEventButton::Left);
        assert_eq!(*answers.borrow(), [false, true]);
    }

    fn press(window: &MainWindow, key: Key) {
        let text = SharedString::from(key);
        window
            .window()
            .dispatch_event(WindowEvent::KeyPressed { text: text.clone() });
        window
            .window()
            .dispatch_event(WindowEvent::KeyReleased { text });
    }

    type Calls = Rc<std::cell::RefCell<Vec<&'static str>>>;

    fn keyboard_window() -> (MainWindow, Calls) {
        i_slint_backend_testing::init_no_event_loop();
        let window = MainWindow::new().unwrap();
        window.show().unwrap();
        window.window().set_size(LogicalSize::new(650.0, 800.0));
        let calls: Calls = Rc::default();
        let state = window.global::<State>();
        let record = |name: &'static str| {
            let calls = calls.clone();
            move || calls.borrow_mut().push(name)
        };
        state.on_cancel_logout(record("cancel-logout"));
        state.on_confirm_logout(record("confirm-logout"));
        state.on_cancel_keys(record("cancel-keys"));
        state.on_save_keys(record("save-keys"));
        state.on_cancel_delete(record("cancel-delete"));
        state.on_confirm_delete(record("confirm-delete"));
        state.on_cancel_clear_cache(record("cancel-cache"));
        state.on_confirm_clear_cache(record("confirm-cache"));
        state.on_cancel_upload(record("cancel-upload"));
        state.on_close_about(record("close-about"));
        state.on_back(record("back"));
        let searches = calls.clone();
        state.on_search_changed(move |text| {
            searches.borrow_mut().push(if text.is_empty() {
                "search-cleared"
            } else {
                "search-edited"
            })
        });
        let uploads = calls.clone();
        state.on_confirm_upload(move |_| uploads.borrow_mut().push("confirm-upload"));
        (window, calls)
    }

    fn settle() {
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(250));
    }

    #[test]
    fn a_dangerous_answer_is_a_plain_button_not_the_big_purple_one() {
        let (window, _calls) = keyboard_window();
        let state = window.global::<State>();
        let primary = || ElementHandle::find_by_element_type_name(&window, "PrimaryButton").count();
        settle();
        let before = primary();
        for open in [
            State::set_confirm_open,
            State::set_delete_confirm_open,
            State::set_unsend_confirm_open,
            State::set_cache_confirm_open,
        ] {
            open(&state, true);
            settle();
            assert_eq!(primary(), before);
            open(&state, false);
        }
    }

    #[test]
    fn the_next_features_wait_as_locked_tiles_between_the_open_ones() {
        let (window, _calls) = keyboard_window();
        let state = window.global::<State>();
        state.set_has_results(true);
        settle();
        let order: Vec<f32> = ["Milestones", "Unranked PP", "Lost scores", "Restore maps"]
            .iter()
            .map(|label| {
                ElementHandle::find_by_accessible_label(&window, label)
                    .next()
                    .unwrap_or_else(|| panic!("no {label} tile"))
                    .absolute_position()
                    .x
            })
            .collect();
        assert!(order.windows(2).all(|pair| pair[0] < pair[1]), "{order:?}");
        assert_eq!(
            ElementHandle::find_by_accessible_label(&window, "soon").count(),
            2
        );
        for label in ["Unranked PP", "Restore maps"] {
            let tile = ElementHandle::find_by_accessible_label(&window, label)
                .next()
                .unwrap();
            tile.invoke_accessible_default_action();
            settle();
            assert_eq!(state.get_feature(), 1, "{label}");
            assert!(!state.get_show_results(), "{label}");
        }
    }

    #[test]
    fn empty_panels_say_what_is_missing_and_offer_a_scan() {
        let (window, _calls) = keyboard_window();
        let state = window.global::<State>();
        let scans = Rc::new(Cell::new(0));
        let started = scans.clone();
        state.on_start_scan(move || started.set(started.get() + 1));
        let shown = |text: &str| ElementHandle::find_by_accessible_label(&window, text).count();
        for (feature, lost_scores) in [(2, false), (0, true), (4, false)] {
            state.set_has_results(false);
            state.set_feature(feature);
            state.set_show_results(lost_scores);
            settle();
            assert_eq!(shown("No scan yet"), 1, "{feature}");
            activate(&window, "Scan now");
        }
        state.set_show_results(false);
        assert_eq!(scans.get(), 3);
        state.set_has_results(true);
        state.set_feature(2);
        settle();
        assert_eq!(shown("No milestones in this scan"), 1);
        activate(&window, "Scan again");
        assert_eq!(scans.get(), 4);
        state.set_busy(true);
        settle();
        let again: Vec<_> =
            ElementHandle::find_by_accessible_label(&window, "Scan again").collect();
        again[0].invoke_accessible_default_action();
        assert_eq!(scans.get(), 4, "no second scan while one runs");
    }

    #[test]
    fn escape_closes_one_layer_at_a_time_from_the_top() {
        let (window, calls) = keyboard_window();
        let state = window.global::<State>();
        state.set_has_results(true);
        state.set_show_results(true);
        state.set_confirm_open(true);
        settle();

        press(&window, Key::Escape);
        assert_eq!(*calls.borrow(), ["cancel-logout"]);
        state.set_confirm_open(false);
        settle();

        press(&window, Key::Escape);
        assert_eq!(*calls.borrow(), ["cancel-logout", "back"]);
    }

    #[test]
    fn escape_closes_the_scan_list_before_the_overlay_goes_back() {
        let (window, calls) = keyboard_window();
        let state = window.global::<State>();
        state.set_has_results(true);
        state.set_show_results(true);
        state.set_scans_open(true);
        settle();
        press(&window, Key::Escape);
        assert!(!state.get_scans_open());
        assert!(calls.borrow().is_empty());
        press(&window, Key::Escape);
        assert_eq!(*calls.borrow(), ["back"]);
    }

    #[test]
    fn escape_closes_the_scan_list_before_history_goes_back() {
        let (window, calls) = keyboard_window();
        let state = window.global::<State>();
        state.set_has_results(true);
        state.set_feature(2);
        state.set_scans_open(true);
        settle();
        assert!(
            ElementHandle::find_by_element_type_name(&window, "ScansMenu")
                .next()
                .is_some()
        );
        press(&window, Key::Escape);
        assert!(!state.get_scans_open());
        assert!(calls.borrow().is_empty());
        press(&window, Key::Escape);
        assert_eq!(*calls.borrow(), ["back"]);
    }

    #[test]
    fn escape_in_the_scores_field_cancels_the_edit_and_stays_there() {
        let (window, calls) = keyboard_window();
        let state = window.global::<State>();
        state.set_connected(true);
        state.set_search_text("camellia".into());
        state.set_scores_to_show(10);
        state.set_has_results(true);
        state.set_show_results(true);
        show_pictures(&state, true);
        settle();
        let boxed = || {
            ElementHandle::find_by_element_type_name(&window, "ScoresBox")
                .next()
                .unwrap()
        };
        boxed().mock_single_click(PointerEventButton::Left);
        let text = SharedString::from("3");
        window
            .window()
            .dispatch_event(WindowEvent::KeyPressed { text: text.clone() });
        window
            .window()
            .dispatch_event(WindowEvent::KeyReleased { text });
        assert_eq!(state.get_scores_pending(), "3");
        press(&window, Key::Escape);
        assert_eq!(state.get_scores_pending(), "");
        assert_eq!(state.get_search_text(), "camellia");
        assert!(calls.borrow().is_empty(), "{:?}", calls.borrow());
    }

    #[test]
    fn escape_clears_the_search_text_before_the_overlay_goes_back() {
        let (window, calls) = keyboard_window();
        let state = window.global::<State>();
        state.set_has_results(true);
        state.set_show_results(true);
        state.set_search_text("camellia".into());
        state.set_search_open(true);
        settle();

        press(&window, Key::Escape);
        assert_eq!(state.get_search_text(), "");
        assert!(!state.get_search_open());
        assert!(state.get_show_results());
        assert_eq!(*calls.borrow(), ["search-cleared"]);

        press(&window, Key::Escape);
        assert_eq!(*calls.borrow(), ["search-cleared", "back"]);
    }

    #[test]
    fn escape_in_the_search_field_clears_it_too() {
        let (window, calls) = keyboard_window();
        let state = window.global::<State>();
        state.set_has_results(true);
        state.set_show_results(true);
        state.set_search_text("camellia".into());
        state.set_search_open(true);
        settle();
        ElementHandle::find_by_element_type_name(&window, "TextInput")
            .next()
            .unwrap()
            .mock_single_click(PointerEventButton::Left);
        press(&window, Key::Escape);
        assert_eq!(state.get_search_text(), "");
        assert!(!state.get_search_open());
        assert_eq!(*calls.borrow(), ["search-cleared"]);
    }

    fn results_window() -> (MainWindow, Calls) {
        let (window, calls) = keyboard_window();
        let state = window.global::<State>();
        let record = |name: &'static str| {
            let calls = calls.clone();
            move || calls.borrow_mut().push(name)
        };
        state.on_publish_offer(record("publish-offer"));
        state.on_share(record("share"));
        state.on_unpublish_scan(record("unpublish"));
        state.on_ask_unsend(record("ask-unsend"));
        state.on_open_scan_folder(record("open-scan-folder"));
        state.set_has_results(true);
        state.set_show_results(true);
        state.set_logged_in(true);
        state.set_own_keys(false);
        state.set_scans(ModelRc::new(VecModel::from(vec![SharedString::from(
            "3 September 2024 \u{b7} 23:39",
        )])));
        settle();
        (window, calls)
    }

    fn click_label(window: &MainWindow, label: &str) {
        ElementHandle::find_by_accessible_label(window, label)
            .next()
            .unwrap_or_else(|| panic!("no {label}"))
            .mock_single_click(PointerEventButton::Left);
        settle();
    }

    fn activate(window: &MainWindow, label: &str) {
        activate_as(window, label, AccessibleRole::Button);
    }

    fn activate_as(window: &MainWindow, label: &str, role: AccessibleRole) {
        let found: Vec<_> = ElementHandle::find_by_accessible_label(window, label).collect();
        assert_eq!(
            found.len(),
            1,
            "{label}: {} elements carry this label",
            found.len()
        );
        assert_eq!(found[0].accessible_role(), Some(role), "{label}");
        found[0].invoke_accessible_default_action();
        settle();
    }

    fn record_more(window: &MainWindow, calls: &Calls) {
        let state = window.global::<State>();
        let record = |name: &'static str| {
            let calls = calls.clone();
            move || calls.borrow_mut().push(name)
        };
        state.on_log_in(record("log-in"));
        state.on_open_keys(record("open-keys"));
        state.on_start_scan(record("start-scan"));
        state.on_open_developer_site(record("open-developer-site"));
        state.on_open_about(record("open-about"));
        state.on_open_hall(record("open-hall"));
        state.on_open_profile(record("open-profile"));
        state.on_check_updates(record("check-updates"));
        state.on_delete_older_scans(record("delete-older-scans"));
        let tabs = calls.clone();
        state.on_set_tab(move |tab| {
            tabs.borrow_mut()
                .push(["tab-0", "tab-1", "tab-2"][tab as usize])
        });
        let sorts = calls.clone();
        state.on_sort_by(move |column| {
            sorts.borrow_mut().push(if column == 1 {
                "sort-mods"
            } else {
                "sort-other"
            })
        });
        let scans = calls.clone();
        state.on_select_scan(move |index| {
            scans.borrow_mut().push(if index == 1 {
                "select-scan-1"
            } else {
                "select-scan-other"
            })
        });
    }

    #[test]
    fn logging_in_waits_for_the_ticked_terms() {
        let (window, calls) = keyboard_window();
        record_more(&window, &calls);
        settle();
        let login = || {
            ElementHandle::find_by_accessible_label(&window, "Log in with osu!")
                .next()
                .unwrap()
                .invoke_accessible_default_action();
            settle();
        };
        login();
        assert!(calls.borrow().is_empty());
        activate_as(
            &window,
            "I agree to the Terms and Privacy policy",
            AccessibleRole::Checkbox,
        );
        assert!(window.global::<State>().get_terms_ticked());
        login();
        assert_eq!(*calls.borrow(), ["log-in"]);
    }

    #[test]
    fn the_connect_and_footer_buttons_work_without_a_mouse() {
        let (window, calls) = keyboard_window();
        record_more(&window, &calls);
        settle();
        window.global::<State>().set_terms_ticked(true);
        settle();
        for label in ["Log in with osu!", "Use Custom API Keys", "About"] {
            activate(&window, label);
        }
        assert_eq!(*calls.borrow(), ["log-in", "open-keys", "open-about"]);
        let state = window.global::<State>();
        state.set_connected(true);
        settle();
        assert!(
            ElementHandle::find_by_accessible_label(&window, "My page")
                .next()
                .is_none()
        );
        activate(&window, "About");
        state.set_logged_in(true);
        settle();
        activate(&window, "My page");
        assert_eq!(calls.borrow()[3..], ["open-about", "open-profile"]);
    }

    #[test]
    fn the_about_links_work_without_a_mouse() {
        let (window, calls) = keyboard_window();
        record_more(&window, &calls);
        let asked = calls.clone();
        window
            .global::<State>()
            .on_ask_clear_cache(move || asked.borrow_mut().push("ask-cache"));
        window.global::<State>().set_about_open(true);
        settle();
        for label in ["Made by KZ_Lemon4ik", "Check for updates", "Clear cache"] {
            activate(&window, label);
        }
        assert_eq!(
            *calls.borrow(),
            ["open-developer-site", "check-updates", "ask-cache"]
        );
    }

    #[test]
    fn start_scan_works_without_a_mouse_and_the_card_has_no_toggles() {
        let (window, calls) = keyboard_window();
        record_more(&window, &calls);
        let state = window.global::<State>();
        state.set_connected(true);
        settle();
        activate(&window, "Start Scan");
        assert_eq!(*calls.borrow(), ["start-scan"]);
        for gone in [
            "Include unranked and loved beatmaps",
            "Check missing beatmap IDs (may take a long time)",
            "Ensure at least one lost score is visible in the top plays image",
        ] {
            assert_eq!(
                ElementHandle::find_by_accessible_label(&window, gone).count(),
                0,
                "{gone}"
            );
        }
    }

    #[test]
    fn the_results_controls_work_without_a_mouse() {
        let (window, calls) = results_window();
        record_more(&window, &calls);
        let state = window.global::<State>();
        show_pictures(&state, false);
        settle();
        activate(&window, "Back");
        for label in ["Potential Top", "Lost plays"] {
            activate_as(&window, label, AccessibleRole::Tab);
        }
        activate(&window, "Sort by Mods");
        state.set_scans(ModelRc::new(VecModel::from(vec![
            SharedString::from("3 September 2024 \u{b7} 23:39"),
            SharedString::from("28 August 2024 \u{b7} 18:02"),
        ])));
        state.set_scans_open(true);
        settle();
        activate(&window, "28 August 2024 \u{b7} 18:02");
        state.set_scans_open(true);
        settle();
        activate(&window, "Delete older scans");
        state.set_scans_open(true);
        settle();
        activate(&window, "Open the scan folder");
        assert_eq!(
            *calls.borrow(),
            [
                "back",
                "tab-1",
                "tab-0",
                "sort-mods",
                "select-scan-1",
                "delete-older-scans",
                "open-scan-folder"
            ]
        );
    }

    #[test]
    fn the_share_warning_works_without_a_mouse() {
        let (window, calls) = results_window();
        let state = window.global::<State>();
        state.set_upload_confirm_open(true);
        settle();
        let remember: Vec<_> =
            ElementHandle::find_by_accessible_label(&window, "Don't ask again").collect();
        assert_eq!(remember.len(), 1);
        assert_eq!(
            remember[0].accessible_role(),
            Some(AccessibleRole::Checkbox)
        );
        assert_eq!(remember[0].accessible_checked(), Some(false));
        remember[0].invoke_accessible_default_action();
        settle();
        assert_eq!(remember[0].accessible_checked(), Some(true));
        activate(&window, "Upload");
        state.set_upload_confirm_open(true);
        settle();
        activate(&window, "Cancel");
        assert_eq!(*calls.borrow(), ["confirm-upload", "cancel-upload"]);
    }

    #[test]
    fn share_unpublish_and_delete_are_buttons() {
        let (window, calls) = results_window();
        let state = window.global::<State>();
        assert!(
            ElementHandle::find_by_accessible_label(&window, "Delete from the server")
                .next()
                .is_none()
        );
        activate(&window, "Share");
        state.set_sent_state("Private".into());
        settle();
        activate(&window, "Delete from the server");
        state.set_sent_state("Published \u{b7} checking".into());
        state.set_sent_public(true);
        settle();
        assert!(
            ElementHandle::find_by_accessible_label(&window, "Copy link to all")
                .next()
                .is_none()
        );
        activate(&window, "Unpublish");
        activate(&window, "Delete from the server");
        assert_eq!(
            *calls.borrow(),
            ["share", "ask-unsend", "unpublish", "ask-unsend"]
        );
    }

    #[test]
    fn the_scan_menu_opens_with_one_scan_and_opens_its_folder() {
        let (window, calls) = results_window();
        let state = window.global::<State>();
        ElementHandle::find_by_element_type_name(&window, "ScanSelector")
            .next()
            .unwrap()
            .mock_single_click(PointerEventButton::Left);
        settle();
        assert!(state.get_scans_open());
        click_label(&window, "Open the scan folder");
        assert!(!state.get_scans_open());
        assert_eq!(*calls.borrow(), ["open-scan-folder"]);
    }

    #[test]
    fn the_replay_box_on_the_card_reads_as_a_checkbox_and_toggles_from_its_text() {
        let (window, _calls) = results_window();
        let state = window.global::<State>();
        state.set_offer_shown(true);
        state.set_replays_in_top(1);
        state.set_offer_with_replays(true);
        settle();
        let label = "Share the replay too";
        let found: Vec<_> = ElementHandle::find_by_accessible_label(&window, label).collect();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].accessible_role(), Some(AccessibleRole::Checkbox));
        assert_eq!(found[0].accessible_checked(), Some(true));
        found[0].mock_single_click(PointerEventButton::Left);
        settle();
        assert!(!state.get_offer_with_replays());
        found[0].invoke_accessible_default_action();
        settle();
        assert!(state.get_offer_with_replays());
    }

    #[test]
    fn control_f_opens_the_search_over_the_results() {
        let (window, _calls) = keyboard_window();
        let state = window.global::<State>();
        state.set_has_results(true);
        state.set_show_results(true);
        settle();
        let control = SharedString::from(Key::Control);
        window.window().dispatch_event(WindowEvent::KeyPressed {
            text: control.clone(),
        });
        for event in [
            WindowEvent::KeyPressed { text: "f".into() },
            WindowEvent::KeyReleased { text: "f".into() },
            WindowEvent::KeyReleased { text: control },
        ] {
            window.window().dispatch_event(event);
        }
        assert!(state.get_search_open());
    }

    fn control_f(window: &MainWindow) {
        let control = SharedString::from(Key::Control);
        window.window().dispatch_event(WindowEvent::KeyPressed {
            text: control.clone(),
        });
        for event in [
            WindowEvent::KeyPressed { text: "f".into() },
            WindowEvent::KeyReleased { text: "f".into() },
            WindowEvent::KeyReleased { text: control },
        ] {
            window.window().dispatch_event(event);
        }
    }

    #[test]
    fn control_f_leaves_history_in_the_right_column_alone() {
        let (window, _calls) = keyboard_window();
        let state = window.global::<State>();
        window.window().set_size(LogicalSize::new(1400.0, 800.0));
        state.set_has_results(true);
        state.set_feature(2);
        settle();
        control_f(&window);
        assert!(!state.get_search_open());
        state.set_feature(1);
        settle();
        control_f(&window);
        assert!(state.get_search_open());
    }

    fn history_with_one_first(state: &State<'_>) {
        state.set_has_results(true);
        state.set_history_ready(true);
        state.set_chart_medals(ModelRc::new(VecModel::from(vec![ChartMedal {
            x: 0.5,
            y: 0.5,
            text: "100".into(),
            map: "Song [Insane]".into(),
            beatmap_id: 5,
            ..Default::default()
        }])));
        state.set_history_lanes(lanes_of_cards(vec![ShareMilestonePlay {
            title: "Song".into(),
            version: "Insane".into(),
            beatmap_id: 5,
            ..Default::default()
        }]));
    }

    fn lanes_of_cards(cards: Vec<ShareMilestonePlay>) -> ModelRc<ShareMilestoneLane> {
        ModelRc::new(VecModel::from(
            cards
                .into_iter()
                .map(|card| ShareMilestoneLane {
                    pp: "100".into(),
                    noted: !card.note.is_empty(),
                    plays: ModelRc::new(VecModel::from(vec![card])),
                })
                .collect::<Vec<_>>(),
        ))
    }

    #[test]
    fn the_history_switch_maps_and_medals_work_without_a_mouse() {
        let (window, calls) = keyboard_window();
        let state = window.global::<State>();
        let opened = calls.clone();
        state.on_open_map(move |id| {
            opened
                .borrow_mut()
                .push(if id == 5 { "map" } else { "other map" })
        });
        history_with_one_first(&state);
        state.set_feature(2);
        settle();
        activate(&window, "Open Song [Insane] on osu!");
        activate(&window, "100 pp: Song [Insane]");
        assert_eq!(*calls.borrow(), ["map", "map"]);
    }

    fn reveal_the_chart(window: &MainWindow) {
        assert_eq!(
            ElementHandle::find_by_element_type_name(window, "HistoryChart").count(),
            1
        );
        i_slint_backend_testing::mock_elapsed_time(std::time::Duration::from_millis(700));
    }

    #[test]
    fn pointing_at_a_medal_shows_its_map_card() {
        let (window, _calls) = keyboard_window();
        let state = window.global::<State>();
        history_with_one_first(&state);
        state.set_feature(2);
        reveal_the_chart(&window);
        let medal = ElementHandle::find_by_accessible_label(&window, "100 pp: Song [Insane]")
            .next()
            .unwrap();
        let corner = medal.absolute_position();
        let size = medal.size();
        window.window().dispatch_event(WindowEvent::PointerMoved {
            position: LogicalPosition::new(
                corner.x + size.width / 2.0,
                corner.y + size.height / 2.0,
            ),
        });
        settle();
        assert!(state.get_medal_card_show());
        assert_eq!(state.get_medal_card_map(), "Song [Insane]");
        window.window().dispatch_event(WindowEvent::PointerMoved {
            position: LogicalPosition::new(1.0, 1.0),
        });
        settle();
        assert!(!state.get_medal_card_show());
    }

    #[test]
    fn hovering_the_chart_moves_nothing_and_shows_the_day_next_to_the_pointer() {
        i_slint_backend_testing::init_no_event_loop();
        let window = MainWindow::new().unwrap();
        window.show().unwrap();
        window.window().set_size(LogicalSize::new(1500.0, 900.0));
        let state = window.global::<State>();
        state.set_has_results(true);
        state.set_history_ready(true);
        state.set_feature(2);
        state.set_chart_path("M 50 100 L 800 50".into());
        settle();
        let plays = || {
            ElementHandle::find_by_accessible_label(&window, "Plays")
                .next()
                .unwrap()
                .absolute_position()
        };
        let before = plays();
        state.set_chart_hover_when("30 Sep 2022 \u{b7} Speed accuracy scaling".into());
        state.set_chart_hover_pp("6,656 pp".into());
        state.set_chart_hover_x(400.0);
        state.set_chart_hover_y(80.0);
        settle();
        assert_eq!(plays(), before);
        assert_eq!(
            ElementHandle::find_by_accessible_label(&window, "6,656 pp").count(),
            1
        );
    }

    #[test]
    fn history_forgets_an_old_hover_when_it_opens() {
        let (window, _calls) = keyboard_window();
        let state = window.global::<State>();
        history_with_one_first(&state);
        state.set_chart_hover_x(0.4);
        state.set_medal_card_show(true);
        state.set_feature(2);
        settle();
        assert_eq!(state.get_chart_hover_x(), -1.0);
        assert!(!state.get_medal_card_show());
    }

    #[test]
    fn marked_firsts_are_named_in_words() {
        let (window, _calls) = keyboard_window();
        let state = window.global::<State>();
        history_with_one_first(&state);
        state.set_feature(2);
        settle();
        let note = "deleted by osu! \u{b7} from your osu! profile \u{b7} earlier: 18 Aug 2024";
        state.set_history_lanes(lanes_of_cards(vec![ShareMilestonePlay {
            title: "Song".into(),
            version: "Insane".into(),
            beatmap_id: 5,
            note: note.into(),
            ..Default::default()
        }]));
        settle();
        let card: Vec<_> =
            ElementHandle::find_by_accessible_label(&window, "Open Song [Insane] on osu!")
                .collect();
        assert_eq!(card.len(), 1);
        assert_eq!(card[0].accessible_description().as_deref(), Some(note));
    }

    #[test]
    fn history_hides_sections_with_nothing_to_show() {
        let (window, _calls) = keyboard_window();
        let state = window.global::<State>();
        state.set_has_results(true);
        state.set_history_ready(true);
        state.set_rework_title("Reworks gave you 0 pp".into());
        state.set_feature(2);
        settle();
        let shown = |label: &str| {
            ElementHandle::find_by_accessible_label(&window, label)
                .next()
                .is_some()
        };
        assert!(!shown("Reworks gave you 0 pp"));
        assert!(!shown("Total pp milestones, as your profile showed them"));
        state.set_rework_bars(ModelRc::new(VecModel::from(vec![BarItem {
            label: "Nov 2021 \u{b7} The big rework".into(),
            ..Default::default()
        }])));
        settle();
        assert!(!shown("Reworks gave you 0 pp"), "reworks belong to Account");
        state.set_history_view(1);
        settle();
        assert!(shown("Reworks gave you 0 pp"));
    }

    #[test]
    fn escape_does_nothing_on_the_main_page() {
        let (window, calls) = keyboard_window();
        settle();
        press(&window, Key::Escape);
        press(&window, Key::Return);
        assert!(calls.borrow().is_empty());
    }

    #[test]
    fn enter_presses_the_primary_button_of_the_sheet_on_top() {
        let (window, calls) = keyboard_window();
        type Open = fn(&MainWindow, bool);
        let sheets: [(Open, &str); 5] = [
            (
                |w, v| w.global::<State>().set_delete_confirm_open(v),
                "confirm-delete",
            ),
            (
                |w, v| w.global::<State>().set_confirm_open(v),
                "confirm-logout",
            ),
            (
                |w, v| w.global::<State>().set_cache_confirm_open(v),
                "confirm-cache",
            ),
            (|w, v| w.global::<State>().set_keys_open(v), "save-keys"),
            (|w, v| w.global::<State>().set_about_open(v), "close-about"),
        ];
        for (open, name) in sheets {
            calls.borrow_mut().clear();
            open(&window, true);
            settle();
            press(&window, Key::Return);
            assert_eq!(*calls.borrow(), [name]);
            open(&window, false);
            settle();
        }
    }

    #[test]
    fn enter_in_the_keys_sheet_waits_while_it_is_busy() {
        let (window, calls) = keyboard_window();
        let state = window.global::<State>();
        state.set_keys_open(true);
        state.set_keys_busy(true);
        settle();
        press(&window, Key::Return);
        press(&window, Key::Escape);
        assert!(calls.borrow().is_empty());
    }

    #[test]
    fn a_text_field_keeps_enter_and_still_lets_escape_through() {
        let (window, calls) = keyboard_window();
        let state = window.global::<State>();
        state.set_keys_open(true);
        settle();
        ElementHandle::find_by_element_type_name(&window, "TextField")
            .next()
            .unwrap()
            .mock_single_click(PointerEventButton::Left);
        press(&window, Key::Return);
        assert!(calls.borrow().is_empty(), "{:?}", calls.borrow());
        press(&window, Key::Escape);
        assert_eq!(*calls.borrow(), ["cancel-keys"]);
    }

    #[test]
    fn enter_never_uploads_but_escape_cancels_the_upload_sheet() {
        let (window, calls) = keyboard_window();
        let state = window.global::<State>();
        state.set_upload_confirm_open(true);
        settle();
        press(&window, Key::Return);
        assert!(calls.borrow().is_empty());
        press(&window, Key::Escape);
        assert_eq!(*calls.borrow(), ["cancel-upload"]);
    }

    #[test]
    fn escape_closes_the_sheet_before_the_ones_under_it() {
        let (window, calls) = keyboard_window();
        let state = window.global::<State>();
        state.set_keys_open(true);
        state.set_confirm_open(true);
        state.set_about_open(true);
        settle();
        press(&window, Key::Escape);
        assert_eq!(*calls.borrow(), ["close-about"]);
    }

    #[test]
    fn a_folder_without_data_r_is_refused_with_the_cli_message() {
        let dir = tempfile::tempdir().unwrap();
        let error = choose_folder(dir.path()).unwrap_err().to_string();
        assert!(error.ends_with("is not an osu! folder: there is no Data/r inside"));
    }

    #[test]
    fn the_window_builds() {
        i_slint_backend_testing::init_no_event_loop();
        let window = MainWindow::new().unwrap();
        assert_eq!(window.get_product(), "osu! Lost Scores");
        assert_eq!(
            ElementHandle::find_by_accessible_label(&window, "osu! Lost Scores").count(),
            1
        );
        assert_eq!(
            ElementHandle::find_by_accessible_label(&window, "Lost Scores").count(),
            0
        );
    }
}
