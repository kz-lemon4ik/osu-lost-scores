#![cfg(target_os = "linux")]

use std::fs;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

#[test]
fn the_window_moves_the_earlier_folders_and_the_picture_renderer_does_not() {
    let home = tempfile::tempdir().unwrap();
    let earlier = home.path().join("data").join("lost-scores");
    fs::create_dir_all(&earlier).unwrap();
    fs::write(earlier.join("maps.json"), "{}").unwrap();
    let start = |args: &[&str]| {
        let mut program = Command::new(env!("CARGO_BIN_EXE_osu-scans-gui"));
        program
            .args(args)
            .env("XDG_CONFIG_HOME", home.path().join("config"))
            .env("XDG_DATA_HOME", home.path().join("data"))
            .env("XDG_CACHE_HOME", home.path().join("cache"))
            .env("XDG_RUNTIME_DIR", home.path())
            .env("OSU_SCANS_SERVER", "http://127.0.0.1:9")
            .env_remove("DISPLAY")
            .env_remove("WAYLAND_DISPLAY")
            .env_remove("DBUS_SESSION_BUS_ADDRESS")
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let mut running = program.spawn().unwrap();
        let until = Instant::now() + Duration::from_secs(20);
        while running.try_wait().unwrap().is_none() && Instant::now() < until {
            thread::sleep(Duration::from_millis(50));
        }
        let _ = running.kill();
        let _ = running.wait();
    };
    start(&["render-images"]);
    assert!(earlier.join("maps.json").is_file());
    start(&[]);
    assert!(!earlier.exists());
    let moved = home.path().join("data").join("osu-scans");
    assert!(moved.join("maps.json").is_file());
}
