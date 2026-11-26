//! Slurm's byte format: big-endian integers and length-prefixed strings, as `pack.c` writes them.

use std::time::SystemTime;

use crate::error::DecodeError;
use crate::limit::Limit;
use crate::listing::instant;

/// Slurm packs a double as the bits of the value times this.
const FLOAT_MULT: f64 = 1_000_000.0;

pub(crate) const NO_VAL16: u16 = 0xfffe;
const INFINITE16: u16 = 0xffff;
pub(crate) const NO_VAL: u32 = 0xffff_fffe;
pub(crate) const INFINITE: u32 = 0xffff_ffff;
pub(crate) const NO_VAL64: u64 = 0xffff_ffff_ffff_fffe;
pub(crate) const INFINITE64: u64 = 0xffff_ffff_ffff_ffff;

/// Reads values in the order the sender packed them.
pub(crate) struct Unpack<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Unpack<'a> {
    /// Starts at the first byte.
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, at: 0 }
    }

    /// How many bytes were read.
    pub(crate) fn offset(&self) -> usize {
        self.at
    }

    /// Bytes not yet read.
    pub(crate) fn remaining(&self) -> usize {
        self.bytes.len() - self.at
    }

    /// Checks that every byte was read. A walk that ends early has lost its place, so the fields it
    /// read may be wrong too.
    pub(crate) fn finish(&self) -> Result<(), DecodeError> {
        if self.remaining() == 0 {
            return Ok(());
        }
        Err(DecodeError::Trailing {
            offset: self.at,
            remaining: self.remaining(),
        })
    }

    /// The next `len` raw bytes.
    pub(crate) fn take(&mut self, len: usize) -> Result<&'a [u8], DecodeError> {
        if len > self.remaining() {
            return Err(DecodeError::Truncated {
                offset: self.at,
                wanted: len,
                remaining: self.remaining(),
            });
        }
        let slice = &self.bytes[self.at..self.at + len];
        self.at += len;
        Ok(slice)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], DecodeError> {
        Ok(self.take(N)?.try_into().expect("take returns N bytes"))
    }

    pub(crate) fn u8(&mut self) -> Result<u8, DecodeError> {
        Ok(self.array::<1>()?[0])
    }

    pub(crate) fn u16(&mut self) -> Result<u16, DecodeError> {
        Ok(u16::from_be_bytes(self.array()?))
    }

    pub(crate) fn u32(&mut self) -> Result<u32, DecodeError> {
        Ok(u32::from_be_bytes(self.array()?))
    }

    pub(crate) fn u64(&mut self) -> Result<u64, DecodeError> {
        Ok(u64::from_be_bytes(self.array()?))
    }

    /// A 16-bit integer, with `NO_VAL16` as `None` and `INFINITE16` as unlimited.
    pub(crate) fn limit_u16(&mut self) -> Result<Option<Limit<u16>>, DecodeError> {
        Ok(match self.u16()? {
            NO_VAL16 => None,
            INFINITE16 => Some(Limit::Unlimited),
            value => Some(Limit::Finite(value)),
        })
    }

    /// A 32-bit integer, with `NO_VAL` as `None` and `INFINITE` as unlimited.
    pub(crate) fn limit_u32(&mut self) -> Result<Option<Limit<u32>>, DecodeError> {
        Ok(match self.u32()? {
            NO_VAL => None,
            INFINITE => Some(Limit::Unlimited),
            value => Some(Limit::Finite(value)),
        })
    }

    /// A 16-bit integer, with `NO_VAL16` as `None`.
    pub(crate) fn opt_u16(&mut self) -> Result<Option<u16>, DecodeError> {
        Ok(Some(self.u16()?).filter(|&value| value != NO_VAL16))
    }

    /// A 32-bit integer, with `NO_VAL` as `None`.
    pub(crate) fn opt_u32(&mut self) -> Result<Option<u32>, DecodeError> {
        Ok(Some(self.u32()?).filter(|&value| value != NO_VAL))
    }

    /// A 64-bit integer, with `NO_VAL64` as `None`.
    pub(crate) fn opt_u64(&mut self) -> Result<Option<u64>, DecodeError> {
        Ok(Some(self.u64()?).filter(|&value| value != NO_VAL64))
    }

    /// A `time_t`, packed as a signed 64-bit integer.
    pub(crate) fn time(&mut self) -> Result<i64, DecodeError> {
        Ok(i64::from_be_bytes(self.array()?))
    }

    /// A `time_t` as an instant, with zero as `None`.
    pub(crate) fn opt_time(&mut self) -> Result<Option<SystemTime>, DecodeError> {
        Ok(Some(self.time()?)
            .filter(|&seconds| seconds != 0)
            .map(instant))
    }

    /// A double.
    pub(crate) fn double(&mut self) -> Result<f64, DecodeError> {
        Ok(f64::from_bits(self.u64()?) / FLOAT_MULT)
    }

    /// A length-prefixed run of bytes. An empty run is `None`.
    pub(crate) fn mem(&mut self) -> Result<Option<&'a [u8]>, DecodeError> {
        let len = self.u32()? as usize;
        if len == 0 {
            return Ok(None);
        }
        self.take(len).map(Some)
    }

    /// A string, whose length counts its NUL. A null string is `None`.
    pub(crate) fn str(&mut self) -> Result<Option<String>, DecodeError> {
        let offset = self.at;
        let Some(bytes) = self.mem()? else {
            return Ok(None);
        };
        let Some((0, text)) = bytes.split_last() else {
            return Err(DecodeError::MissingNul { offset });
        };
        Ok(Some(String::from_utf8_lossy(text).into_owned()))
    }

    /// A string holding a comma-separated list. A null string is an empty list.
    pub(crate) fn csv(&mut self) -> Result<Vec<String>, DecodeError> {
        Ok(self
            .str()?
            .iter()
            .flat_map(|text| text.split(','))
            .filter(|item| !item.is_empty())
            .map(str::to_owned)
            .collect())
    }

    /// The records of a message that opens with their count. Each takes at least one byte.
    pub(crate) fn records<T>(
        &mut self,
        count: u32,
        mut record: impl FnMut(&mut Self) -> Result<T, DecodeError>,
    ) -> Result<Vec<T>, DecodeError> {
        if count as usize > self.remaining() {
            return Err(DecodeError::Truncated {
                offset: self.at,
                wanted: count as usize,
                remaining: self.remaining(),
            });
        }
        (0..count).map(|_| record(self)).collect()
    }

    /// A counted list, read item by item, as `slurm_pack_list` writes it. A count of `NO_VAL` is a
    /// null list, which reads as empty.
    pub(crate) fn list<T>(
        &mut self,
        item: impl FnMut(&mut Self) -> Result<T, DecodeError>,
    ) -> Result<Vec<T>, DecodeError> {
        let count = self.u32()?;
        if count == NO_VAL {
            return Ok(Vec::new());
        }
        self.records(count, item)
    }

    /// A count that the items after it must fit. Each item takes at least `item_len` bytes, so a
    /// count the remaining bytes cannot hold is refused before anything is allocated for it.
    fn count(&mut self, item_len: usize) -> Result<usize, DecodeError> {
        let offset = self.at;
        let count = self.u32()? as usize;
        if count.saturating_mul(item_len) > self.remaining() {
            return Err(DecodeError::Truncated {
                offset,
                wanted: count.saturating_mul(item_len),
                remaining: self.remaining(),
            });
        }
        Ok(count)
    }

    /// A counted array of 16-bit integers.
    pub(crate) fn u16_array(&mut self) -> Result<Vec<u16>, DecodeError> {
        let count = self.count(2)?;
        (0..count).map(|_| self.u16()).collect()
    }

    /// A counted array of 32-bit integers.
    pub(crate) fn u32_array(&mut self) -> Result<Vec<u32>, DecodeError> {
        let count = self.count(4)?;
        (0..count).map(|_| self.u32()).collect()
    }

    /// A counted array of 64-bit integers.
    pub(crate) fn u64_array(&mut self) -> Result<Vec<u64>, DecodeError> {
        let count = self.count(8)?;
        (0..count).map(|_| self.u64()).collect()
    }

    /// A counted array of doubles.
    pub(crate) fn double_array(&mut self) -> Result<Vec<f64>, DecodeError> {
        let count = self.count(8)?;
        (0..count).map(|_| self.double()).collect()
    }

    /// A counted array of long doubles, which Slurm packs as decimal strings. A NaN reads as zero,
    /// as libslurm reads it.
    pub(crate) fn long_double_array(&mut self) -> Result<Vec<f64>, DecodeError> {
        let count = self.count(4)?;
        (0..count)
            .map(|_| {
                let offset = self.at;
                let number: f64 = self.str()?.and_then(|text| text.parse().ok()).ok_or(
                    DecodeError::Unsupported {
                        offset,
                        what: "long double",
                    },
                )?;
                Ok(if number.is_nan() { 0.0 } else { number })
            })
            .collect()
    }

    /// A counted array of strings. A null string reads as empty.
    pub(crate) fn str_array(&mut self) -> Result<Vec<String>, DecodeError> {
        let count = self.count(4)?;
        (0..count)
            .map(|_| Ok(self.str()?.unwrap_or_default()))
            .collect()
    }

    /// The set bits of a bitmap packed as its size and a hex mask such as `0x0F00`, in ascending
    /// order. Bit 0 is the mask's last digit. A null bitmap is `None`.
    pub(crate) fn bitmap(&mut self) -> Result<Option<Vec<u32>>, DecodeError> {
        let size = self.u32()?;
        if size == NO_VAL {
            return Ok(None);
        }
        let offset = self.at;
        let mask = self.str()?.unwrap_or_default();
        let digits = mask.strip_prefix("0x").unwrap_or(&mask);
        let mut set = Vec::new();
        for (position, digit) in digits.bytes().rev().enumerate() {
            let nibble = char::from(digit)
                .to_digit(16)
                .ok_or(DecodeError::BadBitmap { offset })?;
            for bit in 0..4 {
                let index = u32::try_from(position * 4 + bit).unwrap_or(u32::MAX);
                if nibble & (1 << bit) != 0 && index < size {
                    set.push(index);
                }
            }
        }
        Ok(Some(set))
    }
}

/// Writes values in Slurm's byte format.
#[derive(Default)]
pub(crate) struct Pack(Vec<u8>);

impl Pack {
    /// The bytes written so far.
    pub(crate) fn into_bytes(self) -> Vec<u8> {
        self.0
    }

    /// Appends bytes as they are.
    pub(crate) fn raw(&mut self, bytes: &[u8]) -> &mut Self {
        self.0.extend_from_slice(bytes);
        self
    }

    pub(crate) fn u8(&mut self, value: u8) -> &mut Self {
        self.raw(&[value])
    }

    pub(crate) fn u16(&mut self, value: u16) -> &mut Self {
        self.raw(&value.to_be_bytes())
    }

    pub(crate) fn u32(&mut self, value: u32) -> &mut Self {
        self.raw(&value.to_be_bytes())
    }

    pub(crate) fn u64(&mut self, value: u64) -> &mut Self {
        self.raw(&value.to_be_bytes())
    }

    /// Appends a `time_t`.
    pub(crate) fn time(&mut self, value: i64) -> &mut Self {
        self.raw(&value.to_be_bytes())
    }

    /// Appends a length-prefixed run of bytes.
    ///
    /// # Panics
    ///
    /// Panics when `bytes` is 4 GiB or longer.
    pub(crate) fn mem(&mut self, bytes: &[u8]) -> &mut Self {
        self.u32(u32::try_from(bytes.len()).expect("under 4 GiB"));
        self.raw(bytes)
    }

    /// Appends a string with its NUL, or a null string for `None`.
    ///
    /// # Panics
    ///
    /// Panics when `text` is 4 GiB or longer.
    pub(crate) fn str(&mut self, text: Option<&str>) -> &mut Self {
        match text {
            Some(text) => {
                self.u32(u32::try_from(text.len() + 1).expect("under 4 GiB"));
                self.raw(text.as_bytes()).u8(0)
            }
            None => self.u32(0),
        }
    }

    /// Appends a counted array of strings.
    ///
    /// # Panics
    ///
    /// Panics when the array holds 4 billion strings or more, or one is 4 GiB or longer.
    pub(crate) fn str_array(&mut self, texts: &[String]) -> &mut Self {
        self.u32(u32::try_from(texts.len()).expect("under 4 billion strings"));
        for text in texts {
            self.str(Some(text));
        }
        self
    }

    /// Appends a 16-bit integer, or `NO_VAL16` for `None`.
    pub(crate) fn opt_u16(&mut self, value: Option<u16>) -> &mut Self {
        self.u16(value.unwrap_or(NO_VAL16))
    }

    /// Appends a 32-bit integer, or `NO_VAL` for `None`.
    pub(crate) fn opt_u32(&mut self, value: Option<u32>) -> &mut Self {
        self.u32(value.unwrap_or(NO_VAL))
    }

    /// Appends a 64-bit integer, or `NO_VAL64` for `None`.
    pub(crate) fn opt_u64(&mut self, value: Option<u64>) -> &mut Self {
        self.u64(value.unwrap_or(NO_VAL64))
    }

    /// Appends a 32-bit integer, with `NO_VAL` for `None` and `INFINITE` for unlimited.
    pub(crate) fn limit_u32(&mut self, value: Option<Limit<u32>>) -> &mut Self {
        self.u32(match value {
            None => NO_VAL,
            Some(Limit::Unlimited) => INFINITE,
            Some(Limit::Finite(value)) => value,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_integers_times_and_strings() {
        let mut pack = Pack::default();
        pack.u8(3)
            .u16(7)
            .u32(9)
            .time(-1)
            .str(Some("z1014"))
            .str(None);
        let bytes = pack.into_bytes();
        let mut unpack = Unpack::new(&bytes);
        assert_eq!(unpack.u8().unwrap(), 3);
        assert_eq!(unpack.u16().unwrap(), 7);
        assert_eq!(unpack.u32().unwrap(), 9);
        assert_eq!(unpack.time().unwrap(), -1);
        assert_eq!(unpack.str().unwrap().as_deref(), Some("z1014"));
        assert_eq!(unpack.str().unwrap(), None);
        unpack.finish().unwrap();
        assert!(unpack.u8().is_err());
    }

    #[test]
    fn sentinels_read_as_unset_or_unlimited() {
        let mut pack = Pack::default();
        pack.u32(NO_VAL)
            .u32(INFINITE)
            .u32(5)
            .u16(NO_VAL16)
            .u16(INFINITE16)
            .raw(&NO_VAL64.to_be_bytes())
            .raw(&8u64.to_be_bytes());
        let bytes = pack.into_bytes();
        let mut unpack = Unpack::new(&bytes);
        assert_eq!(unpack.limit_u32().unwrap(), None);
        assert_eq!(unpack.limit_u32().unwrap(), Some(Limit::Unlimited));
        assert_eq!(unpack.limit_u32().unwrap(), Some(Limit::Finite(5)));
        assert_eq!(unpack.limit_u16().unwrap(), None);
        assert_eq!(unpack.limit_u16().unwrap(), Some(Limit::Unlimited));
        assert_eq!(unpack.opt_u64().unwrap(), None);
        assert_eq!(unpack.opt_u64().unwrap(), Some(8));
    }

    #[test]
    fn unset_and_unlimited_values_pack_as_the_sentinels_they_read_from() {
        let mut pack = Pack::default();
        pack.opt_u16(None)
            .opt_u16(Some(3))
            .opt_u32(None)
            .opt_u64(None)
            .limit_u32(None)
            .limit_u32(Some(Limit::Unlimited))
            .limit_u32(Some(Limit::Finite(5)))
            .str_array(&["a".to_owned(), String::new()]);
        let bytes = pack.into_bytes();
        let mut unpack = Unpack::new(&bytes);
        assert_eq!(unpack.opt_u16().unwrap(), None);
        assert_eq!(unpack.opt_u16().unwrap(), Some(3));
        assert_eq!(unpack.opt_u32().unwrap(), None);
        assert_eq!(unpack.opt_u64().unwrap(), None);
        assert_eq!(unpack.limit_u32().unwrap(), None);
        assert_eq!(unpack.limit_u32().unwrap(), Some(Limit::Unlimited));
        assert_eq!(unpack.limit_u32().unwrap(), Some(Limit::Finite(5)));
        assert_eq!(unpack.str_array().unwrap(), ["a", ""]);
        unpack.finish().unwrap();
    }

    #[test]
    fn hex_bitmaps_count_from_the_last_digit() {
        let mut pack = Pack::default();
        pack.u32(10).str(Some("0x305")).u32(NO_VAL);
        let bytes = pack.into_bytes();
        let mut unpack = Unpack::new(&bytes);
        assert_eq!(unpack.bitmap().unwrap(), Some(vec![0, 2, 8, 9]));
        assert_eq!(unpack.bitmap().unwrap(), None);
    }

    #[test]
    fn a_walk_that_leaves_bytes_fails_to_finish() {
        let mut pack = Pack::default();
        pack.u16(1).u16(2);
        let bytes = pack.into_bytes();
        let mut unpack = Unpack::new(&bytes);
        unpack.u16().unwrap();
        assert_eq!(
            unpack.finish(),
            Err(DecodeError::Trailing {
                offset: 2,
                remaining: 2
            })
        );
    }

    #[test]
    fn a_string_without_its_nul_fails() {
        let mut pack = Pack::default();
        pack.mem(b"abc");
        let bytes = pack.into_bytes();
        assert_eq!(
            Unpack::new(&bytes).str(),
            Err(DecodeError::MissingNul { offset: 0 })
        );
    }

    #[test]
    fn a_count_the_buffer_cannot_hold_is_refused() {
        let mut pack = Pack::default();
        pack.u32(1 << 30).u32(1);
        let bytes = pack.into_bytes();
        assert!(Unpack::new(&bytes).list(Unpack::u8).is_err());
    }

    #[test]
    fn comma_lists_split_and_null_is_empty() {
        let mut pack = Pack::default();
        pack.str(Some("a,b")).str(None);
        let bytes = pack.into_bytes();
        let mut unpack = Unpack::new(&bytes);
        assert_eq!(unpack.csv().unwrap(), ["a", "b"]);
        assert_eq!(unpack.csv().unwrap(), Vec::<String>::new());
    }

    #[derive(Clone, Debug)]
    enum Value {
        U8(u8),
        U16(u16),
        U32(u32),
        U64(u64),
        Time(i64),
        Str(Option<String>),
        StrArray(Vec<String>),
    }

    fn value() -> impl proptest::strategy::Strategy<Value = Value> {
        use proptest::prelude::*;
        prop_oneof![
            any::<u8>().prop_map(Value::U8),
            any::<u16>().prop_map(Value::U16),
            any::<u32>().prop_map(Value::U32),
            any::<u64>().prop_map(Value::U64),
            any::<i64>().prop_map(Value::Time),
            any::<Option<String>>().prop_map(Value::Str),
            any::<Vec<String>>().prop_map(Value::StrArray),
        ]
    }

    proptest::proptest! {
        #[test]
        fn what_is_packed_unpacks_the_same(values in proptest::collection::vec(value(), 0..12)) {
            let mut pack = Pack::default();
            for value in &values {
                match value {
                    Value::U8(value) => pack.u8(*value),
                    Value::U16(value) => pack.u16(*value),
                    Value::U32(value) => pack.u32(*value),
                    Value::U64(value) => pack.u64(*value),
                    Value::Time(value) => pack.time(*value),
                    Value::Str(value) => pack.str(value.as_deref()),
                    Value::StrArray(value) => pack.str_array(value),
                };
            }
            let bytes = pack.into_bytes();
            let mut unpack = Unpack::new(&bytes);
            for value in &values {
                match value {
                    Value::U8(value) => proptest::prop_assert_eq!(unpack.u8(), Ok(*value)),
                    Value::U16(value) => proptest::prop_assert_eq!(unpack.u16(), Ok(*value)),
                    Value::U32(value) => proptest::prop_assert_eq!(unpack.u32(), Ok(*value)),
                    Value::U64(value) => proptest::prop_assert_eq!(unpack.u64(), Ok(*value)),
                    Value::Time(value) => proptest::prop_assert_eq!(unpack.time(), Ok(*value)),
                    Value::Str(value) => proptest::prop_assert_eq!(&unpack.str().unwrap(), value),
                    Value::StrArray(value) => {
                        proptest::prop_assert_eq!(&unpack.str_array().unwrap(), value);
                    }
                }
            }
            proptest::prop_assert_eq!(unpack.finish(), Ok(()));
        }
    }
}
