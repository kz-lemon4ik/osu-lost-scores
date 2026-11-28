# losu-pp

Every osu!standard pp system since ppv2, behind one call. Built for
[osu! Lost Scores](https://github.com/kz-lemon4ik/osu-lost-scores) to show how
each rework rated a player's own replays.

```rust
use losu_pp::{Map, Score, System, performance};

let map = Map::from_path("map.osu")?;
let score = Score { mods: 8 | 64, max_combo: 1200, n300: 900, n100: 12, ..Score::default() };
let then = performance(System::at(1_577_836_800).unwrap(), &map, &score);
let now = performance(System::live(), &map, &score);
```

## Systems

| From | System | Formula |
|---|---|---|
| 2014-01-27 | ppv2 launch ≈ | rosu-pp-older `osu_2014_may` |
| 2014-07 | Length bonus ≈ | `osu_2014_july` |
| 2015-02 | Small circle bonus ≈ | `osu_2015_february` |
| 2015-04 | CS hotfix ≈ | `osu_2015_april` (osu-performance, 2016) |
| 2017-12-06 | Touch device nerf | `osu_2015_april` with the touch device penalty |
| 2018-05-16 | Hidden rework | `osu_2018` |
| 2019-02-05 | Angles and streams | `osu_2019` |
| 2021-01-14 | AR11 and miss penalty | `osu_2021_january` |
| 2021-07-27 | Difficulty spike nerf | `osu_2021_july` |
| 2021-11-09 | Aim and rhythm rework | `osu_2021_november` |
| 2022-09-30 | Speed accuracy scaling | `osu_2022` |
| 2024-10-28 | Combo scaling removal | `osu_2024` |
| 2025-03-06 | Acute angle rework | `osu_2025` |
| 2025-10-29 | Slider break estimation | rosu-pp 4.0 |
| 2026-07-03 | Reading skill | the live formula, kz-lemon4ik/rosu-pp |

≈ marks systems whose switch dates are known only to the month; before April
2015 the formulas are reconstructions.

Relax, Autoplay and Autopilot give no pp in any system, as in osu!stable.
`bonus_pp` and `total_pp` use the bonus formula of their date: osu! changed it on
2024-03-19.

## Checks

- The May 2018 system matches 99.2% of 11,670 scores within 0.1% of the pp the
  osu! API reported on 2018-05-15 (the oppai-ng test suite).
- Star ratings match the before/after examples of the osu! news posts of
  2019-02, 2021-11, 2024-10, 2025-03, 2025-10 and 2026-07.

Both checks need data that is not in this repository:
`OPPAI_SUITE_LIST`, `OPPAI_SUITE_MAPS`, `LOSU_NEWS_EXAMPLES`, `LOSU_NEWS_MAPS`;
run them with `cargo test -- --ignored`.

## Credits

The older systems come from [rosu-pp-older](https://github.com/MaxOhn/rosu-pp-older)
by MaxOhn, with fixes for 2015-2018; the current ones from
[rosu-pp](https://github.com/MaxOhn/rosu-pp). The period boundaries were checked
against Givikap120's historic osu! branches and the osu! news.

## License

MIT
