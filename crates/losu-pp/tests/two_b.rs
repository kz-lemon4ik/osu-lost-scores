use losu_pp::Map;

const HEAD: &str = "osu file format v14\n\n[General]\nMode: 0\n\n[Difficulty]\nHPDrainRate:5\nCircleSize:4\nOverallDifficulty:8\nApproachRate:9\nSliderMultiplier:1\nSliderTickRate:1\n\n[TimingPoints]\n0,400,4,2,0,100,1,0\n\n[HitObjects]\n";

fn map(objects: &[String]) -> Map {
    Map::from_bytes(format!("{HEAD}{}\n", objects.join("\n")).as_bytes()).unwrap()
}

fn circle(time: u32) -> String {
    format!("100,100,{time},1,0,0:0:0:0:")
}

fn slider(time: u32, spans: u32, length: u32) -> String {
    format!("100,100,{time},2,0,L|{}:100,{spans},{length}", 100 + length)
}

fn stream(count: u32) -> Vec<String> {
    (0..count).map(|at| circle(1_000 + at * 100)).collect()
}

#[test]
fn a_map_with_one_object_at_a_time_is_not_2b() {
    assert!(!map(&stream(100)).two_b());
    let sliders: Vec<String> = (0..50).map(|at| slider(1_000 + at * 500, 1, 100)).collect();
    assert!(!map(&sliders).two_b());
}

#[test]
fn circles_during_a_slider_make_a_map_2b() {
    let mut objects = vec![slider(1_000, 1, 100)];
    objects.extend((1..4).map(|at| circle(1_000 + at * 100)));
    objects.extend((0..16).map(|at| circle(3_000 + at * 100)));
    assert!(map(&objects).two_b());
}

#[test]
fn the_repeats_and_the_speed_of_a_slider_count() {
    let mut objects = vec![slider(1_000, 4, 100)];
    objects.extend((0..10).map(|at| circle(2_000 + at * 50)));
    objects.extend((0..10).map(|at| circle(4_000 + at * 100)));
    assert!(map(&objects).two_b());
    objects[0] = slider(1_000, 1, 100);
    assert!(!map(&objects).two_b());
    objects[0] = slider(1_000, 1, 150);
    let text = format!("{HEAD}{}\n", objects.join("\n"));
    let two_b = |text: &str| Map::from_bytes(text.as_bytes()).unwrap().two_b();
    assert!(!two_b(&text));
    assert!(two_b(
        &text.replace("SliderMultiplier:1\n", "SliderMultiplier:0.4\n")
    ));
    assert!(two_b(
        &text
            .replace("0,400,4,", "0,400,4,2,0,100,1,0\n900,-400,4,")
            .replace("100,1,0\n\n[Hit", "100,0,0\n\n[Hit")
    ));
    assert!(two_b(&text.replace("0,400,4,", "0,1000,4,")));
}

#[test]
fn two_circles_at_the_same_moment_count() {
    let mut objects = stream(90);
    objects.extend((0..10).map(|at| circle(1_000 + at * 100)));
    assert!(map(&objects).two_b());
}

#[test]
fn a_stray_overlap_does_not_make_a_map_2b() {
    let mut objects = stream(100);
    objects.extend((0..4).map(|at| circle(1_000 + at * 100)));
    assert!(!map(&objects).two_b());
}

#[test]
fn an_object_at_the_very_end_of_a_slider_does_not_count() {
    let mut objects = Vec::new();
    for at in 0..40 {
        objects.push(slider(1_000 + at * 1_000, 1, 100));
        objects.push(circle(1_400 + at * 1_000 - at % 2));
    }
    assert!(!map(&objects).two_b());
}

#[test]
fn a_circle_during_a_spinner_counts() {
    let mut objects = vec!["256,192,1000,12,0,3000,0:0:0:0:".to_owned()];
    objects.extend((0..10).map(|at| circle(1_200 + at * 100)));
    objects.extend((0..10).map(|at| circle(4_000 + at * 100)));
    assert!(map(&objects).two_b());
}

#[test]
fn an_empty_map_is_not_2b() {
    assert!(!map(&[]).two_b());
}
