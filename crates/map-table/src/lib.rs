use std::collections::HashMap;

use anyhow::{Context, Result, bail};
use lost_scores_core::map_table::{MapTable, TableMap, TableSet, parse_md5};
use lost_scores_core::maps::MapStatus;

pub fn build(maps_sql: &str, sets_sql: &str, made_at: i64) -> Result<MapTable> {
    let sets = Dump::new(sets_sql, "osu_beatmapsets")?;
    let (set_column, date_column) = (sets.column("beatmapset_id")?, sets.column("approved_date")?);
    let (artist_column, title_column) = (sets.column("artist")?, sets.column("title")?);
    let disabled_column = sets.column("download_disabled")?;
    let mut ranked_at: HashMap<u32, i64> = HashMap::new();
    let mut named: Vec<(u32, TableSet)> = Vec::new();
    sets.rows(|row| {
        let Some(id) = number(&row[set_column]) else {
            return;
        };
        if let Some(at) = row[date_column].as_deref().and_then(unix_seconds) {
            ranked_at.insert(id, at);
        }
        let artist = row[artist_column].as_deref().unwrap_or_default().trim();
        let title = row[title_column].as_deref().unwrap_or_default().trim();
        let name = match (artist.is_empty(), title.is_empty()) {
            (false, false) => format!("{artist} - {title}"),
            (true, _) => title.to_owned(),
            (false, true) => artist.to_owned(),
        };
        named.push((
            id,
            TableSet {
                title: name,
                download_disabled: row[disabled_column]
                    .as_deref()
                    .is_some_and(|value| value != "0"),
            },
        ));
    })?;
    let maps = Dump::new(maps_sql, "osu_beatmaps")?;
    let beatmap = maps.column("beatmap_id")?;
    let set = maps.column("beatmapset_id")?;
    let checksum = maps.column("checksum")?;
    let mode = maps.column("playmode")?;
    let approved = maps.column("approved")?;
    let deleted = maps.column("deleted_at")?;
    let mut table = Vec::new();
    maps.rows(|row| {
        if row[mode].as_deref() != Some("0") || row[deleted].is_some() {
            return;
        }
        let status = match row[approved].as_deref() {
            Some("1") => MapStatus::Ranked,
            Some("2") => MapStatus::Approved,
            Some("3") => MapStatus::Qualified,
            Some("4") => MapStatus::Loved,
            _ => return,
        };
        let (Some(md5), Some(beatmap_id), Some(beatmapset_id)) = (
            row[checksum].as_deref().and_then(parse_md5),
            number(&row[beatmap]),
            number(&row[set]),
        ) else {
            return;
        };
        table.push(TableMap {
            md5,
            beatmap_id,
            beatmapset_id,
            status,
            ranked_at: ranked_at.get(&beatmapset_id).copied(),
        });
    })?;
    Ok(MapTable::new(made_at, table).with_sets(named))
}

pub fn unix_seconds(text: &str) -> Option<i64> {
    let (date, time) = text.split_once(' ')?;
    let mut date = date.split('-').map(str::parse::<i64>);
    let (year, month, day) = (date.next()?.ok()?, date.next()?.ok()?, date.next()?.ok()?);
    let mut time = time.split(':').map(str::parse::<i64>);
    let (hour, minute, second) = (time.next()?.ok()?, time.next()?.ok()?, time.next()?.ok()?);
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let day_of_year = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    let days = era * 146_097 + day_of_era - 719_468;
    Some(days * 86_400 + hour * 3_600 + minute * 60 + second)
}

fn number(value: &Option<String>) -> Option<u32> {
    value.as_deref()?.parse().ok()
}

struct Dump<'a> {
    sql: &'a str,
    table: &'a str,
    columns: Vec<String>,
}

impl<'a> Dump<'a> {
    fn new(sql: &'a str, table: &'a str) -> Result<Self> {
        let head = format!("CREATE TABLE `{table}` (");
        let start = sql
            .find(&head)
            .with_context(|| format!("the dump has no table {table}"))?;
        let body = &sql[start + head.len()..];
        let end = body
            .find(") ENGINE")
            .with_context(|| format!("the table {table} is not closed"))?;
        let columns = body[..end]
            .lines()
            .filter_map(|line| line.trim_start().strip_prefix('`'))
            .filter_map(|line| line.split_once('`').map(|(name, _)| name.to_owned()))
            .collect();
        Ok(Self {
            sql,
            table,
            columns,
        })
    }

    fn column(&self, name: &str) -> Result<usize> {
        match self.columns.iter().position(|column| column == name) {
            Some(index) => Ok(index),
            None => bail!("the table {} has no column {name}", self.table),
        }
    }

    fn rows(&self, mut each: impl FnMut(&[Option<String>])) -> Result<()> {
        let head = format!("INSERT INTO `{}` VALUES ", self.table);
        for (start, _) in self.sql.match_indices(&head) {
            let bytes = &self.sql.as_bytes()[start + head.len()..];
            let mut at = 0;
            loop {
                let (row, next) = tuple(bytes, at).with_context(|| {
                    format!(
                        "a row of {} cannot be read near byte {}",
                        self.table,
                        start + at
                    )
                })?;
                if row.len() != self.columns.len() {
                    bail!(
                        "a row of {} has {} values for {} columns",
                        self.table,
                        row.len(),
                        self.columns.len()
                    );
                }
                each(&row);
                match bytes.get(next) {
                    Some(b',') => at = next + 1,
                    Some(b';') => break,
                    _ => bail!("a statement of {} does not end", self.table),
                }
            }
        }
        Ok(())
    }
}

fn tuple(bytes: &[u8], mut at: usize) -> Option<(Vec<Option<String>>, usize)> {
    if bytes.get(at) != Some(&b'(') {
        return None;
    }
    at += 1;
    let mut row = Vec::new();
    loop {
        let (value, next) = if bytes.get(at) == Some(&b'\'') {
            quoted(bytes, at + 1)?
        } else if bytes[at..].starts_with(b"_binary '") {
            quoted(bytes, at + b"_binary '".len())?
        } else {
            let end = at
                + bytes[at..]
                    .iter()
                    .position(|byte| matches!(byte, b',' | b')'))?;
            let token = std::str::from_utf8(&bytes[at..end]).ok()?;
            ((token != "NULL").then(|| token.to_owned()), end)
        };
        row.push(value);
        match bytes.get(next)? {
            b',' => at = next + 1,
            b')' => return Some((row, next + 1)),
            _ => return None,
        }
    }
}

fn quoted(bytes: &[u8], mut at: usize) -> Option<(Option<String>, usize)> {
    let mut out = Vec::new();
    loop {
        match *bytes.get(at)? {
            b'\\' => {
                out.push(match *bytes.get(at + 1)? {
                    b'n' => b'\n',
                    b'r' => b'\r',
                    b't' => b'\t',
                    b'0' => 0,
                    b'Z' => 26,
                    other => other,
                });
                at += 2;
            }
            b'\'' => return Some((Some(String::from_utf8_lossy(&out).into_owned()), at + 1)),
            byte => {
                out.push(byte);
                at += 1;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use lost_scores_core::maps::MapStatus;

    use super::{build, unix_seconds};

    const SETS: &str = "DROP TABLE IF EXISTS `osu_beatmapsets`;
CREATE TABLE `osu_beatmapsets` (
  `beatmapset_id` mediumint unsigned NOT NULL,
  `artist` varchar(80) NOT NULL DEFAULT '',
  `title` varchar(80) NOT NULL DEFAULT '',
  `approved` tinyint NOT NULL DEFAULT '0',
  `approved_date` timestamp NULL DEFAULT NULL,
  `deleted_at` timestamp NULL DEFAULT NULL,
  `body_hash` binary(16) DEFAULT NULL,
  `download_disabled` tinyint unsigned NOT NULL DEFAULT '0',
  PRIMARY KEY (`beatmapset_id`)
) ENGINE=InnoDB;
INSERT INTO `osu_beatmapsets` VALUES (1,'Kenji Ninuma','Re:Zero, \\'it\\'s (fine)',1,'2016-03-01 12:00:00',NULL,_binary 'a,b)\\'c',1),(2,'Camellia','Loved',4,'2019-01-02 00:00:00',NULL,NULL,0);
INSERT INTO `osu_beatmapsets` VALUES (3,'','Qualified',3,NULL,NULL,_binary '\\0)(,',0);
";

    const MAPS: &str = "CREATE TABLE `osu_beatmaps` (
  `beatmap_id` mediumint unsigned NOT NULL,
  `beatmapset_id` mediumint unsigned DEFAULT NULL,
  `checksum` varchar(32) DEFAULT NULL,
  `version` varchar(80) NOT NULL DEFAULT '',
  `playmode` tinyint unsigned NOT NULL DEFAULT '0',
  `approved` tinyint NOT NULL DEFAULT '0',
  `deleted_at` timestamp NULL DEFAULT NULL,
  PRIMARY KEY (`beatmap_id`)
) ENGINE=InnoDB;
INSERT INTO `osu_beatmaps` VALUES (11,1,'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','Insane, (TAG4)',0,1,NULL),(12,1,'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb','Taiko',1,1,NULL),(21,2,'cccccccccccccccccccccccccccccccc','Extra',0,4,NULL),(31,3,'dddddddddddddddddddddddddddddddd','Hard',0,3,NULL),(13,1,'eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee','Gone',0,1,'2020-01-01 00:00:00'),(14,1,NULL,'No hash',0,1,NULL);
";

    #[test]
    fn the_table_keeps_standard_maps_with_their_set_dates() {
        let table = build(MAPS, SETS, 1_762_300_800).unwrap();
        assert_eq!(table.made_at, 1_762_300_800);
        assert_eq!(table.len(), 3);
        let ranked = table.get(&"a".repeat(32)).unwrap();
        assert_eq!((ranked.beatmap_id, ranked.beatmapset_id), (11, 1));
        assert_eq!(ranked.status, MapStatus::Ranked);
        assert_eq!(ranked.ranked_at, Some(1_456_833_600));
        let loved = table.get(&"c".repeat(32)).unwrap();
        assert_eq!(loved.status, MapStatus::Loved);
        assert_eq!(loved.ranked_at, Some(1_546_387_200));
        let qualified = table.get(&"d".repeat(32)).unwrap();
        assert_eq!(qualified.status, MapStatus::Qualified);
        assert_eq!(qualified.ranked_at, None);
        assert!(table.get(&"b".repeat(32)).is_none());
        assert!(table.get(&"e".repeat(32)).is_none());
        let named = |id: u32| {
            table
                .set(id)
                .map(|set| (set.title.as_str(), set.download_disabled))
        };
        assert_eq!(
            named(1),
            Some(("Kenji Ninuma - Re:Zero, 'it's (fine)", true))
        );
        assert_eq!(named(2), Some(("Camellia - Loved", false)));
        assert_eq!(named(3), Some(("Qualified", false)));
    }

    #[test]
    fn a_dump_without_the_expected_columns_is_refused() {
        assert!(
            build(
                "CREATE TABLE `osu_beatmaps` (\n  `beatmap_id` int\n) ENGINE=InnoDB;\n",
                SETS,
                0
            )
            .is_err()
        );
        assert!(build(MAPS, "nothing here", 0).is_err());
    }

    #[test]
    fn dates_are_read_as_utc() {
        assert_eq!(unix_seconds("1970-01-01 00:00:00"), Some(0));
        assert_eq!(unix_seconds("2016-03-01 12:00:00"), Some(1_456_833_600));
        assert_eq!(unix_seconds("2024-02-29 23:59:59"), Some(1_709_251_199));
        assert_eq!(unix_seconds("not a date"), None);
    }
}
