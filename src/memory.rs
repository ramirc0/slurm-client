//! Amounts of memory as Slurm counts them.

/// The bit Slurm sets in a memory value that is per CPU.
const PER_CPU: u64 = 1 << 63;

/// A memory amount in mebibytes, which Slurm states per CPU or per node.
///
/// # Examples
///
/// ```
/// use slurm_client::Memory;
///
/// assert_eq!(Memory::PerCpu(4096).megabytes(), 4096);
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Memory {
    /// Mebibytes for each allocated CPU.
    PerCpu(u64),
    /// Mebibytes for each allocated node.
    PerNode(u64),
}

impl Memory {
    /// The amount in mebibytes, whichever it is counted per.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::Memory;
    ///
    /// assert_eq!(Memory::PerNode(64_000).megabytes(), 64_000);
    /// ```
    pub fn megabytes(self) -> u64 {
        match self {
            Self::PerCpu(megabytes) | Self::PerNode(megabytes) => megabytes,
        }
    }

    /// The wire value.
    pub(crate) fn to_wire(self) -> u64 {
        match self {
            Self::PerCpu(megabytes) => megabytes | PER_CPU,
            Self::PerNode(megabytes) => megabytes,
        }
    }

    /// Reads a wire value, where zero and `NO_VAL64` (already `None`) mean unset.
    pub(crate) fn from_wire(value: Option<u64>) -> Option<Self> {
        match value? {
            0 => None,
            value if value & PER_CPU != 0 => Some(Self::PerCpu(value & !PER_CPU)),
            value => Some(Self::PerNode(value)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_top_bit_marks_a_per_cpu_amount() {
        assert_eq!(Memory::from_wire(None), None);
        assert_eq!(Memory::from_wire(Some(0)), None);
        assert_eq!(Memory::from_wire(Some(8)), Some(Memory::PerNode(8)));
        assert_eq!(
            Memory::from_wire(Some(PER_CPU | 8)),
            Some(Memory::PerCpu(8))
        );
    }
}
