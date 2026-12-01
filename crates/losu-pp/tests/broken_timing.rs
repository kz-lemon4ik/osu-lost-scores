use losu_pp::Map;

fn map(timing: &str) -> Map {
    let text = format!(
        "osu file format v14\n\n[General]\nMode: 0\n\n[Difficulty]\nHPDrainRate:5\nCircleSize:4\n\
         OverallDifficulty:8\nApproachRate:9\nSliderMultiplier:1.4\nSliderTickRate:1\n\n\
         [TimingPoints]\n{timing}\n\n[HitObjects]\n100,100,1000,1,0\n200,100,1400,1,0\n"
    );
    Map::from_bytes(text.as_bytes()).unwrap()
}

#[test]
fn a_beat_that_osu_itself_would_not_allow_breaks_the_timing() {
    for beat in ["1E+90", "1E-46", "5.9", "60001", "NaN", "-100", "Infinity"] {
        let line = format!("0,400,4,2,0,100,1,0\n5000,{beat},4,2,0,100,1,0");
        assert!(map(&line).broken_timing(), "{beat}");
    }
}

#[test]
fn any_beat_between_the_limits_of_osu_is_fine() {
    for beat in ["6", "60000", "333.333333333333", "400.0", " 400 ", "0"] {
        let line = format!("0,{beat},4,2,0,100,1,0");
        assert!(!map(&line).broken_timing(), "{beat}");
    }
}

#[test]
fn slider_speeds_are_not_beats() {
    let line = "0,400,4,2,0,100,1,0\n900,-400,4,2,0,100,0,0\n950,1E-46,4,2,0,100,0,0";
    assert!(!map(line).broken_timing());
}

#[test]
fn lines_of_the_oldest_maps_have_only_a_time_and_a_beat() {
    assert!(!map("0,400").broken_timing());
    assert!(map("0,400\n5000,1E+90").broken_timing());
}

#[test]
fn only_the_timing_section_is_read() {
    let text = "osu file format v14\r\n\r\n[Events]\r\n0,1E+90,4,2,0,100,1,0\r\n\r\n\
                [TimingPoints]\r\n// 0,1E+90,4\r\n\r\n0,400,4,2,0,100,1,0\r\n\r\n\
                [HitObjects]\r\n100,100,1000,1,0\r\n200,1,1400,1,0\r\n";
    let read = |text: &str| Map::from_bytes(text.as_bytes()).unwrap().broken_timing();
    assert!(!read(text));
    assert!(read(&text.replace("0,400,4", "0,4E+90,4")));
    assert!(read(&format!(
        "\u{feff}{}",
        text.replace("0,400,4", "0,4E+90,4")
    )));
}
