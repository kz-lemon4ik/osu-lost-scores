use thiserror::Error;

use crate::reader::{ReadError, Reader};

const SINGLE_DIFFICULTY_VERSION: u32 = 20_140_609;
const NO_ENTRY_SIZE_VERSION: u32 = 20_191_106;
const FLOAT_STARS_VERSION: u32 = 20_250_107;
const TIMING_POINT_LEN: usize = 17;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OsuDb {
    pub version: u32,
    pub beatmaps: Vec<DbBeatmap>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DbBeatmap {
    pub md5: String,
    pub status: u8,
    pub beatmap_id: u32,
    pub beatmapset_id: u32,
    pub mode: u8,
    pub checked_ticks: i64,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum DbError {
    #[error("osu!.db ends too early")]
    Truncated,
    #[error("unexpected string marker {marker:#04x} at byte {offset}")]
    InvalidString { marker: u8, offset: usize },
    #[error("text at byte {offset} is not UTF-8")]
    InvalidText { offset: usize },
    #[error("negative count at byte {0}")]
    Count(usize),
    #[error("unexpected star rating marker {marker:#04x} at byte {offset}")]
    Pair { marker: u8, offset: usize },
}

impl From<ReadError> for DbError {
    fn from(error: ReadError) -> Self {
        match error {
            ReadError::Truncated => Self::Truncated,
            ReadError::InvalidString { marker, offset } => Self::InvalidString { marker, offset },
            ReadError::InvalidText { offset } => Self::InvalidText { offset },
        }
    }
}

impl OsuDb {
    pub fn parse(data: &[u8]) -> Result<Self, DbError> {
        let mut r = Reader::new(data, false);
        let version = r.u32()?;
        r.take(4 + 1 + 8)?;
        r.string()?;
        let count = count(&mut r)?;
        let mut beatmaps = Vec::new();
        for _ in 0..count {
            beatmaps.push(beatmap(&mut r, version)?);
        }
        Ok(Self { version, beatmaps })
    }
}

fn beatmap(r: &mut Reader<'_>, version: u32) -> Result<DbBeatmap, DbError> {
    if version < NO_ENTRY_SIZE_VERSION {
        r.take(4)?;
    }
    for _ in 0..7 {
        r.string()?;
    }
    let md5 = r.string()?;
    r.string()?;
    let status = r.u8()?;
    r.take(2 * 3 + 8)?;
    r.take(if version < SINGLE_DIFFICULTY_VERSION {
        4
    } else {
        16
    })?;
    r.take(8)?;
    if version >= SINGLE_DIFFICULTY_VERSION {
        for _ in 0..4 {
            star_ratings(r, version)?;
        }
    }
    r.take(4 * 3)?;
    let points = count(r)?;
    r.take(
        points
            .checked_mul(TIMING_POINT_LEN)
            .ok_or(DbError::Truncated)?,
    )?;
    let beatmap_id = id(r.i32()?);
    let beatmapset_id = id(r.i32()?);
    r.take(4 + 4 + 2 + 4)?;
    let mode = r.u8()?;
    r.string()?;
    r.string()?;
    r.take(2)?;
    r.string()?;
    r.take(1 + 8 + 1)?;
    r.string()?;
    let checked_ticks = r.i64()?;
    r.take(5)?;
    if version < SINGLE_DIFFICULTY_VERSION {
        r.take(2)?;
    }
    r.take(4 + 1)?;
    Ok(DbBeatmap {
        md5,
        status,
        beatmap_id,
        beatmapset_id,
        mode,
        checked_ticks,
    })
}

fn star_ratings(r: &mut Reader<'_>, version: u32) -> Result<(), DbError> {
    let pairs = count(r)?;
    let (marker, len) = if version >= FLOAT_STARS_VERSION {
        (0x0c, 4)
    } else {
        (0x0d, 8)
    };
    for _ in 0..pairs {
        expect(r, 0x08)?;
        r.take(4)?;
        expect(r, marker)?;
        r.take(len)?;
    }
    Ok(())
}

fn expect(r: &mut Reader<'_>, marker: u8) -> Result<(), DbError> {
    let offset = r.position();
    let found = r.u8()?;
    if found == marker {
        Ok(())
    } else {
        Err(DbError::Pair {
            marker: found,
            offset,
        })
    }
}

fn count(r: &mut Reader<'_>) -> Result<usize, DbError> {
    let offset = r.position();
    usize::try_from(r.i32()?).map_err(|_| DbError::Count(offset))
}

fn id(value: i32) -> u32 {
    u32::try_from(value).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::{DbBeatmap, DbError, OsuDb};

    struct Entry {
        md5: &'static str,
        status: u8,
        beatmap_id: i32,
        beatmapset_id: i32,
        mode: u8,
        checked_ticks: i64,
    }

    const ENTRIES: [Entry; 2] = [
        Entry {
            md5: "0123456789abcdef0123456789abcdef",
            status: 4,
            beatmap_id: 1_945_175,
            beatmapset_id: 931_596,
            mode: 0,
            checked_ticks: 638_729_000_000_000_000,
        },
        Entry {
            md5: "",
            status: 0,
            beatmap_id: 0,
            beatmapset_id: -1,
            mode: 3,
            checked_ticks: 0,
        },
    ];

    fn string(out: &mut Vec<u8>, text: &str) {
        if text.is_empty() {
            out.push(0x00);
            return;
        }
        out.push(0x0b);
        let mut len = text.len();
        loop {
            let byte = (len & 0x7f) as u8;
            len >>= 7;
            if len == 0 {
                out.push(byte);
                break;
            }
            out.push(byte | 0x80);
        }
        out.extend(text.as_bytes());
    }

    fn entry(version: u32, entry: &Entry) -> Vec<u8> {
        let mut body = Vec::new();
        for text in [
            "Artist",
            "Artist",
            "Title",
            "Title",
            "Mapper",
            "Insane",
            "audio.mp3",
        ] {
            string(&mut body, text);
        }
        string(&mut body, entry.md5);
        string(&mut body, "Artist - Title (Mapper) [Insane].osu");
        body.push(entry.status);
        for count in [300u16, 120, 2] {
            body.extend(count.to_le_bytes());
        }
        body.extend(0i64.to_le_bytes());
        if version < 20_140_609 {
            body.extend([9, 4, 6, 8]);
        } else {
            for value in [9.0f32, 4.0, 6.0, 8.0] {
                body.extend(value.to_le_bytes());
            }
        }
        body.extend(1.4f64.to_le_bytes());
        if version >= 20_140_609 {
            for pairs in [2, 0, 1, 0] {
                body.extend(i32::to_le_bytes(pairs));
                for mods in 0..pairs {
                    body.push(0x08);
                    body.extend(mods.to_le_bytes());
                    if version >= 20_250_107 {
                        body.push(0x0c);
                        body.extend(5.5f32.to_le_bytes());
                    } else {
                        body.push(0x0d);
                        body.extend(5.5f64.to_le_bytes());
                    }
                }
            }
        }
        for value in [90i32, 95_000, 30_000, 2] {
            body.extend(value.to_le_bytes());
        }
        for _ in 0..2 {
            body.extend(180.0f64.to_le_bytes());
            body.extend(0.0f64.to_le_bytes());
            body.push(1);
        }
        body.extend(entry.beatmap_id.to_le_bytes());
        body.extend(entry.beatmapset_id.to_le_bytes());
        body.extend(0i32.to_le_bytes());
        body.extend([9, 9, 9, 9]);
        body.extend(0i16.to_le_bytes());
        body.extend(0.7f32.to_le_bytes());
        body.push(entry.mode);
        string(&mut body, "");
        string(&mut body, "tags");
        body.extend(0i16.to_le_bytes());
        string(&mut body, "");
        body.push(0);
        body.extend(0i64.to_le_bytes());
        body.push(0);
        string(&mut body, "931596 Artist - Title");
        body.extend(entry.checked_ticks.to_le_bytes());
        body.extend([0, 0, 0, 0, 0]);
        if version < 20_140_609 {
            body.extend(0i16.to_le_bytes());
        }
        body.extend(0i32.to_le_bytes());
        body.push(0);
        let mut out = Vec::new();
        if version < 20_191_106 {
            out.extend(i32::try_from(body.len()).unwrap().to_le_bytes());
        }
        out.extend(body);
        out
    }

    fn database(version: u32) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend(version.to_le_bytes());
        out.extend(3i32.to_le_bytes());
        out.push(1);
        out.extend(0i64.to_le_bytes());
        string(&mut out, "Player");
        out.extend(i32::try_from(ENTRIES.len()).unwrap().to_le_bytes());
        for item in &ENTRIES {
            out.extend(entry(version, item));
        }
        out.extend(4i32.to_le_bytes());
        out
    }

    #[test]
    fn every_format_version_gives_ids_statuses_and_check_times() {
        for version in [20_140_101, 20_191_105, 20_250_106, 20_260_924] {
            let db = OsuDb::parse(&database(version)).unwrap();
            assert_eq!(db.version, version);
            assert_eq!(
                db.beatmaps,
                [
                    DbBeatmap {
                        md5: "0123456789abcdef0123456789abcdef".into(),
                        status: 4,
                        beatmap_id: 1_945_175,
                        beatmapset_id: 931_596,
                        mode: 0,
                        checked_ticks: 638_729_000_000_000_000,
                    },
                    DbBeatmap {
                        md5: String::new(),
                        status: 0,
                        beatmap_id: 0,
                        beatmapset_id: 0,
                        mode: 3,
                        checked_ticks: 0,
                    },
                ],
                "version {version}"
            );
        }
    }

    #[test]
    fn a_cut_database_is_an_error_not_a_panic() {
        let data = database(20_260_924);
        for len in [0, 5, 40, data.len() - 30] {
            assert_eq!(OsuDb::parse(&data[..len]), Err(DbError::Truncated), "{len}");
        }
    }

    #[test]
    fn broken_markers_and_counts_are_reported() {
        let mut data = database(20_260_924);
        data[17] = 0x07;
        assert_eq!(
            OsuDb::parse(&data),
            Err(DbError::InvalidString {
                marker: 0x07,
                offset: 17
            })
        );
        let mut data = database(20_260_924);
        data[25..29].copy_from_slice(&(-1i32).to_le_bytes());
        assert_eq!(OsuDb::parse(&data), Err(DbError::Count(25)));
        let doubles = database(20_250_106);
        let mut data = database(20_260_924);
        data[0..4].copy_from_slice(&20_250_106u32.to_le_bytes());
        assert!(matches!(OsuDb::parse(&data), Err(DbError::Pair { .. })));
        assert!(OsuDb::parse(&doubles).is_ok());
    }
}
