use std::process::ExitCode;

use anyhow::{Context, Result};

fn run() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [maps, sets, out, made] = args.as_slice() else {
        anyhow::bail!(
            "usage: map-table <osu_beatmaps.sql> <osu_beatmapsets.sql> <out> <dump date YYYY-MM-DD>"
        );
    };
    let made_at = map_table::unix_seconds(&format!("{made} 00:00:00"))
        .context("the dump date must look like 2026-11-05")?;
    let read = |path: &String| -> Result<String> {
        let bytes = std::fs::read(path).with_context(|| format!("cannot read {path}"))?;
        Ok(String::from_utf8_lossy(&bytes).into_owned())
    };
    let table = map_table::build(&read(maps)?, &read(sets)?, made_at)?;
    std::fs::write(out, table.to_bytes()).with_context(|| format!("cannot write {out}"))?;
    println!("{} maps from the dump of {made}", table.len());
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Error: {error:#}");
            ExitCode::FAILURE
        }
    }
}
