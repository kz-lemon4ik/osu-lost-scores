use crate::utf8_ignoring_invalid;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReadError {
    Truncated,
    InvalidString { marker: u8, offset: usize },
    InvalidText { offset: usize },
}

pub(crate) struct Reader<'a> {
    data: &'a [u8],
    pos: usize,
    strict: bool,
}

impl<'a> Reader<'a> {
    pub(crate) fn new(data: &'a [u8], strict: bool) -> Self {
        Self {
            data,
            pos: 0,
            strict,
        }
    }

    pub(crate) fn position(&self) -> usize {
        self.pos
    }

    pub(crate) fn left(&self) -> usize {
        self.data.len() - self.pos
    }

    pub(crate) fn take(&mut self, len: usize) -> Result<&'a [u8], ReadError> {
        let end = self
            .pos
            .checked_add(len)
            .filter(|&end| end <= self.data.len())
            .ok_or(ReadError::Truncated)?;
        let bytes = &self.data[self.pos..end];
        self.pos = end;
        Ok(bytes)
    }

    pub(crate) fn array<const N: usize>(&mut self) -> Result<[u8; N], ReadError> {
        let mut out = [0; N];
        out.copy_from_slice(self.take(N)?);
        Ok(out)
    }

    pub(crate) fn u8(&mut self) -> Result<u8, ReadError> {
        Ok(self.take(1)?[0])
    }

    pub(crate) fn u16(&mut self) -> Result<u16, ReadError> {
        self.array().map(u16::from_le_bytes)
    }

    pub(crate) fn u32(&mut self) -> Result<u32, ReadError> {
        self.array().map(u32::from_le_bytes)
    }

    pub(crate) fn i32(&mut self) -> Result<i32, ReadError> {
        self.array().map(i32::from_le_bytes)
    }

    pub(crate) fn i64(&mut self) -> Result<i64, ReadError> {
        self.array().map(i64::from_le_bytes)
    }

    pub(crate) fn uleb128(&mut self) -> Result<u64, ReadError> {
        let mut value = 0u64;
        for shift in (0..64).step_by(7) {
            let byte = self.u8()?;
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok(value);
            }
        }
        Err(ReadError::Truncated)
    }

    pub(crate) fn string(&mut self) -> Result<String, ReadError> {
        let offset = self.pos;
        match self.u8()? {
            0x00 => Ok(String::new()),
            0x0b => {
                let len = usize::try_from(self.uleb128()?).map_err(|_| ReadError::Truncated)?;
                let at = self.pos;
                let bytes = self.take(len)?;
                if self.strict {
                    std::str::from_utf8(bytes)
                        .map(str::to_owned)
                        .map_err(|_| ReadError::InvalidText { offset: at })
                } else {
                    Ok(utf8_ignoring_invalid(bytes))
                }
            }
            marker => Err(ReadError::InvalidString { marker, offset }),
        }
    }
}
