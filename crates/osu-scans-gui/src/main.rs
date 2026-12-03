#![cfg_attr(windows, windows_subsystem = "windows")]

use std::ffi::OsString;
use std::process::ExitCode;

use osu_api::{Http, Server};
use osu_scans_app::online::USER_AGENT;
use osu_scans_app::{session, setup};
use osu_scans_gui::share::render::{FAILURE_PREFIX, RenderArgs, guarded, render_folder};
use osu_scans_gui::share::upload::share_folder;

fn render_images(args: impl Iterator<Item = OsString>, share: bool) -> ExitCode {
    let args = match RenderArgs::parse(args) {
        Ok(args) => args,
        Err(message) => {
            eprintln!("{message}");
            return ExitCode::FAILURE;
        }
    };
    let login = setup::session_file().and_then(|path| session::load(&path));
    if share && login.is_none() {
        eprintln!("sharing pictures needs your osu! login");
        return ExitCode::FAILURE;
    }
    match guarded(|| render_folder(&args)) {
        Ok(output) => {
            for warning in output.warnings {
                eprintln!("{warning}");
            }
            for path in output.paths {
                println!("{}", path.display());
            }
        }
        Err(error) => {
            eprintln!("{FAILURE_PREFIX}{error}");
            return ExitCode::FAILURE;
        }
    }
    let Some(login) = login.filter(|_| share) else {
        return ExitCode::SUCCESS;
    };
    let mut server = Server::new(Http::new(USER_AGENT), &login.server).with_session(&login.token);
    let mut failed = false;
    for (kind, sent) in share_folder(&args.folder, &mut server) {
        match sent {
            Ok(picture) => println!("{kind}: {}", picture.url),
            Err(error) => {
                failed = true;
                eprintln!("could not share {kind}: {error}");
            }
        }
    }
    if failed {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}

fn main() -> ExitCode {
    let mut args = std::env::args_os().skip(1);
    match args.next() {
        Some(first) if first == "render-images" => return render_images(args, false),
        Some(first) if first == "share-images" => return render_images(args, true),
        _ => {}
    }
    osu_scans_app::setup::move_earlier_folders();
    match osu_scans_gui::app::run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Error: {error:?}");
            ExitCode::FAILURE
        }
    }
}
