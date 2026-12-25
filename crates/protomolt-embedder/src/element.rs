//! The element types a safetensors tensor of this crate may hold, and their
//! exact conversion to `f32`.
//!
//! Model2Vec publishes tables as F32 or F16 (`embedding_dtype` in the
//! model's `config.json`); the court model, for one, is F16. Every F16
//! value has an exact `f32` equivalent, so reading F16 widens each value
//! and changes nothing a pooled vector depends on.

use super::LoadError;

/// The stored type of one tensor element.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Element {
    F32,
    F16,
}

impl Element {
    /// The element type a safetensors `dtype` names. Any other dtype fails by
    /// name: reading it as one of these would produce silently wrong values.
    pub(crate) fn from_dtype(tensor: &str, dtype: &serde_json::Value) -> Result<Self, LoadError> {
        match dtype.as_str() {
            Some("F32") => Ok(Self::F32),
            Some("F16") => Ok(Self::F16),
            _ => Err(LoadError::Format(format!(
                "{tensor} dtype {dtype} is neither F32 nor F16"
            ))),
        }
    }

    /// Bytes per element.
    pub(crate) fn size(self) -> usize {
        match self {
            Self::F32 => 4,
            Self::F16 => 2,
        }
    }

    /// Adds `weight` times each element of `row` to the cell of `sum` at the
    /// same place. `row` holds whole, finite, little-endian elements of this
    /// type, one for each cell. This is the inner loop of every embedding:
    /// each arm has no branch and no call, so the compiler vectorizes it.
    pub(crate) fn add_row(self, row: &[u8], weight: f64, sum: &mut [f64]) {
        match self {
            Self::F32 => {
                for (cell, chunk) in sum.iter_mut().zip(row.as_chunks::<4>().0) {
                    *cell += weight * f64::from(f32::from_le_bytes(*chunk));
                }
            }
            Self::F16 => {
                for (cell, chunk) in sum.iter_mut().zip(row.as_chunks::<2>().0) {
                    *cell += weight * finite_f16_to_f64(u16::from_le_bytes(*chunk));
                }
            }
        }
    }

    /// Calls `each` with every element of `bytes`, in order, as `f32`.
    /// `bytes` holds whole elements of this type, little-endian.
    pub(crate) fn for_each(self, bytes: &[u8], mut each: impl FnMut(f32)) {
        match self {
            Self::F32 => {
                for chunk in bytes.as_chunks::<4>().0 {
                    each(f32::from_le_bytes(*chunk));
                }
            }
            Self::F16 => {
                for chunk in bytes.as_chunks::<2>().0 {
                    each(f16_to_f32(u16::from_le_bytes(*chunk)));
                }
            }
        }
    }
}

/// The `f32` equal to the IEEE 754 binary16 value with these bits. Exact
/// for every input: zeros and subnormals keep their value and sign,
/// infinities stay infinite and NaNs stay NaN (so the load's finiteness
/// check still refuses them).
pub(crate) fn f16_to_f32(bits: u16) -> f32 {
    let sign = u32::from(bits >> 15) << 31;
    let exponent = u32::from((bits >> 10) & 0x1f);
    let mantissa = u32::from(bits & 0x3ff);
    let magnitude = match exponent {
        // Zero and subnormals: mantissa x 2^-24, exact in f32.
        0 => (mantissa as f32 * f32::from_bits(0x3380_0000)).to_bits(),
        // Infinity and NaN keep their mantissa bits.
        0x1f => 0x7f80_0000 | (mantissa << 13),
        // Normal: rebias the exponent from 15 to 127.
        _ => ((exponent + 112) << 23) | (mantissa << 13),
    };
    f32::from_bits(sign | magnitude)
}

/// [`f16_to_f32`] for a finite value, without a branch. The exponent and
/// mantissa bits, moved to their place in an `f64`, are the value divided by
/// 2^1008: the difference of the two exponent biases. Zeros and subnormals
/// become `f64` subnormals there, and the product is exact for them too.
pub(crate) fn finite_f16_to_f64(bits: u16) -> f64 {
    let sign = u64::from(bits >> 15) << 63;
    let magnitude =
        f64::from_bits(u64::from(bits & 0x7fff) << 42) * f64::from_bits(0x7ef0_0000_0000_0000);
    f64::from_bits(sign | magnitude.to_bits())
}
