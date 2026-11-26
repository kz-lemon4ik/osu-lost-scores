use crate::maps::MapStatus;

pub const VERSION: u8 = 1;
pub const FILE_NAME: &str = "osu-maps-v1.bin";
const MAGIC: &[u8; 4] = b"LSMT";
const HEADER: usize = 4 + 1 + 8 + 4;
const ENTRY: usize = 16 + 4 + 4 + 1 + 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TableMap {
    pub md5: [u8; 16],
    pub beatmap_id: u32,
    pub beatmapset_id: u32,
    pub status: MapStatus,
    pub ranked_at: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MapTable {
    pub made_at: i64,
    maps: Vec<TableMap>,
    titles: Vec<(u32, String)>,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum TableError {
    #[error("this is not a map table")]
    Magic,
    #[error("map table version {0} is not supported")]
    Version(u8),
    #[error("the map table is cut short or too long")]
    Truncated,
    #[error("the map table has an unknown status {0}")]
    Status(u8),
    #[error("the map table has a broken title")]
    Title,
}

impl MapTable {
    pub fn new(made_at: i64, mut maps: Vec<TableMap>) -> Self {
        maps.retain(|map| status_byte(map.status).is_some());
        maps.sort_by_key(|map| map.md5);
        maps.dedup_by_key(|map| map.md5);
        Self {
            made_at,
            maps,
            titles: Vec::new(),
        }
    }

    pub fn with_titles(mut self, titles: impl IntoIterator<Item = (u32, String)>) -> Self {
        let mut sets: Vec<u32> = self.maps.iter().map(|map| map.beatmapset_id).collect();
        sets.sort_unstable();
        sets.dedup();
        self.titles = titles
            .into_iter()
            .filter(|(set, title)| !title.is_empty() && sets.binary_search(set).is_ok())
            .collect();
        self.titles.sort_by_key(|(set, _)| *set);
        self.titles.dedup_by_key(|(set, _)| *set);
        self
    }

    pub fn title(&self, set_id: u32) -> Option<&str> {
        self.titles
            .binary_search_by_key(&set_id, |(set, _)| *set)
            .ok()
            .map(|index| self.titles[index].1.as_str())
    }

    pub fn len(&self) -> usize {
        self.maps.len()
    }

    pub fn is_empty(&self) -> bool {
        self.maps.is_empty()
    }

    pub fn get(&self, md5: &str) -> Option<&TableMap> {
        let key = parse_md5(md5)?;
        self.maps
            .binary_search_by_key(&key, |map| map.md5)
            .ok()
            .map(|index| &self.maps[index])
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(HEADER + ENTRY * self.maps.len());
        out.extend_from_slice(MAGIC);
        out.push(VERSION);
        out.extend_from_slice(&self.made_at.to_le_bytes());
        out.extend_from_slice(&(self.maps.len() as u32).to_le_bytes());
        for map in &self.maps {
            out.extend_from_slice(&map.md5);
            out.extend_from_slice(&map.beatmap_id.to_le_bytes());
            out.extend_from_slice(&map.beatmapset_id.to_le_bytes());
            out.push(status_byte(map.status).unwrap_or_default());
            let ranked_at = map
                .ranked_at
                .and_then(|at| u32::try_from(at).ok())
                .unwrap_or(0);
            out.extend_from_slice(&ranked_at.to_le_bytes());
        }
        out.extend_from_slice(&(self.titles.len() as u32).to_le_bytes());
        for (set, title) in &self.titles {
            let bytes = &title.as_bytes()[..title.floor_char_boundary(usize::from(u16::MAX))];
            out.extend_from_slice(&set.to_le_bytes());
            out.extend_from_slice(&(bytes.len() as u16).to_le_bytes());
            out.extend_from_slice(bytes);
        }
        out
    }

    pub fn parse(bytes: &[u8]) -> Result<Self, TableError> {
        if bytes.len() < 5 || &bytes[..4] != MAGIC {
            return Err(TableError::Magic);
        }
        if bytes[4] != VERSION {
            return Err(TableError::Version(bytes[4]));
        }
        let header = bytes.get(..HEADER).ok_or(TableError::Truncated)?;
        let made_at = i64::from_le_bytes(header[5..13].try_into().expect("eight bytes"));
        let count = u32::from_le_bytes(header[13..17].try_into().expect("four bytes")) as usize;
        let size = count.checked_mul(ENTRY).ok_or(TableError::Truncated)?;
        let body = bytes
            .get(HEADER..HEADER + size)
            .ok_or(TableError::Truncated)?;
        let mut maps = Vec::with_capacity(count);
        for entry in body.as_chunks::<ENTRY>().0 {
            let ranked_at = u32::from_le_bytes(entry[25..29].try_into().expect("four bytes"));
            maps.push(TableMap {
                md5: entry[..16].try_into().expect("sixteen bytes"),
                beatmap_id: u32::from_le_bytes(entry[16..20].try_into().expect("four bytes")),
                beatmapset_id: u32::from_le_bytes(entry[20..24].try_into().expect("four bytes")),
                status: status_of(entry[24])?,
                ranked_at: (ranked_at > 0).then_some(i64::from(ranked_at)),
            });
        }
        let titles = read_titles(&bytes[HEADER + size..])?;
        Ok(Self::new(made_at, maps).with_titles(titles))
    }
}

fn read_titles(mut rest: &[u8]) -> Result<Vec<(u32, String)>, TableError> {
    let (count, tail) = rest.split_at_checked(4).ok_or(TableError::Truncated)?;
    let count = u32::from_le_bytes(count.try_into().expect("four bytes"));
    rest = tail;
    let mut titles = Vec::new();
    for _ in 0..count {
        let (head, tail) = rest.split_at_checked(6).ok_or(TableError::Truncated)?;
        let set = u32::from_le_bytes(head[..4].try_into().expect("four bytes"));
        let length = usize::from(u16::from_le_bytes(head[4..].try_into().expect("two bytes")));
        let (text, tail) = tail.split_at_checked(length).ok_or(TableError::Truncated)?;
        let title = std::str::from_utf8(text).map_err(|_| TableError::Title)?;
        titles.push((set, title.to_owned()));
        rest = tail;
    }
    if rest.is_empty() {
        Ok(titles)
    } else {
        Err(TableError::Truncated)
    }
}

pub fn parse_md5(hex: &str) -> Option<[u8; 16]> {
    if hex.len() != 32 || !hex.is_ascii() {
        return None;
    }
    let mut out = [0u8; 16];
    for (index, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[index * 2..index * 2 + 2], 16).ok()?;
    }
    Some(out)
}

fn status_byte(status: MapStatus) -> Option<u8> {
    match status {
        MapStatus::Ranked => Some(1),
        MapStatus::Approved => Some(2),
        MapStatus::Qualified => Some(3),
        MapStatus::Loved => Some(4),
        _ => None,
    }
}

fn status_of(byte: u8) -> Result<MapStatus, TableError> {
    match byte {
        1 => Ok(MapStatus::Ranked),
        2 => Ok(MapStatus::Approved),
        3 => Ok(MapStatus::Qualified),
        4 => Ok(MapStatus::Loved),
        other => Err(TableError::Status(other)),
    }
}

#[cfg(test)]
mod tests {
    use super::{FILE_NAME, MapTable, TableError, TableMap, VERSION};
    use crate::maps::{MapCatalog, MapStatus};

    fn md5(fill: u8) -> [u8; 16] {
        [fill; 16]
    }

    fn hex(fill: u8) -> String {
        format!("{fill:02x}").repeat(16)
    }

    fn sample() -> MapTable {
        MapTable::new(
            1_762_300_800,
            vec![
                TableMap {
                    md5: md5(0xbb),
                    beatmap_id: 22,
                    beatmapset_id: 2,
                    status: MapStatus::Loved,
                    ranked_at: Some(1_600_000_000),
                },
                TableMap {
                    md5: md5(0xaa),
                    beatmap_id: 11,
                    beatmapset_id: 1,
                    status: MapStatus::Ranked,
                    ranked_at: Some(1_500_000_000),
                },
                TableMap {
                    md5: md5(0xcc),
                    beatmap_id: 33,
                    beatmapset_id: 3,
                    status: MapStatus::Qualified,
                    ranked_at: None,
                },
            ],
        )
        .with_titles([
            (2, "Camellia - Ghost".to_owned()),
            (1, "Kenji Ninuma - DISCO PRINCE".to_owned()),
            (9, "Not in the table".to_owned()),
        ])
    }

    #[test]
    fn a_table_reads_back_what_it_wrote() {
        let table = sample();
        let read = MapTable::parse(&table.to_bytes()).unwrap();
        assert_eq!(read, table);
        assert_eq!(read.made_at, 1_762_300_800);
        assert_eq!(read.len(), 3);
        let ranked = read.get(&hex(0xaa)).unwrap();
        assert_eq!((ranked.beatmap_id, ranked.beatmapset_id), (11, 1));
        assert_eq!(ranked.status, MapStatus::Ranked);
        assert_eq!(ranked.ranked_at, Some(1_500_000_000));
        assert_eq!(read.get(&hex(0xcc)).unwrap().ranked_at, None);
        assert_eq!(read.get(&hex(0xaa).to_uppercase()).unwrap().beatmap_id, 11);
        assert!(read.get(&hex(0xdd)).is_none());
        assert!(read.get("not a hash").is_none());
        assert_eq!(read.title(1), Some("Kenji Ninuma - DISCO PRINCE"));
        assert_eq!(read.title(2), Some("Camellia - Ghost"));
        assert_eq!(read.title(3), None);
        assert_eq!(read.title(9), None);
    }

    #[test]
    fn the_file_name_carries_the_format_version() {
        assert_eq!(FILE_NAME, format!("osu-maps-v{VERSION}.bin"));
    }

    #[test]
    fn a_table_keeps_only_the_statuses_it_can_hold() {
        let table = MapTable::new(
            0,
            vec![
                TableMap {
                    md5: md5(0x11),
                    beatmap_id: 1,
                    beatmapset_id: 1,
                    status: MapStatus::Graveyard,
                    ranked_at: None,
                },
                TableMap {
                    md5: md5(0x22),
                    beatmap_id: 2,
                    beatmapset_id: 2,
                    status: MapStatus::Approved,
                    ranked_at: Some(1_300_000_000),
                },
            ],
        );
        assert_eq!(table.len(), 1);
        assert!(table.get(&hex(0x11)).is_none());
        assert_eq!(MapTable::parse(&table.to_bytes()).unwrap(), table);
    }

    #[test]
    fn broken_tables_are_refused() {
        let bytes = sample().to_bytes();
        let mut magic = bytes.clone();
        magic[0] = b'X';
        assert_eq!(MapTable::parse(&magic), Err(TableError::Magic));
        let mut version = bytes.clone();
        version[4] = 9;
        assert_eq!(MapTable::parse(&version), Err(TableError::Version(9)));
        assert_eq!(
            MapTable::parse(&bytes[..bytes.len() - 1]),
            Err(TableError::Truncated)
        );
        let mut longer = bytes.clone();
        longer.push(0);
        assert_eq!(MapTable::parse(&longer), Err(TableError::Truncated));
        let mut status = bytes.clone();
        let first_status = 4 + 1 + 8 + 4 + 16 + 4 + 4;
        status[first_status] = 7;
        assert_eq!(MapTable::parse(&status), Err(TableError::Status(7)));
        let mut title = bytes.clone();
        let last = title.len() - 1;
        title[last] = 0xff;
        assert_eq!(MapTable::parse(&title), Err(TableError::Title));
    }

    #[test]
    fn the_catalog_takes_only_the_played_maps_from_the_table() {
        let table = sample();
        let played = [hex(0xaa), hex(0xee)];
        let catalog = MapCatalog::from_table(&table, played.iter().map(String::as_str));
        assert_eq!(catalog.len(), 1);
        let info = catalog.get(&hex(0xaa)).unwrap();
        assert_eq!(info.beatmap_id, Some(11));
        assert_eq!(info.beatmapset_id, Some(1));
        assert_eq!(info.status, MapStatus::Ranked);
        assert_eq!(info.ranked_at, Some(1_500_000_000));
        assert_eq!(info.checked_at, None);
    }
}
