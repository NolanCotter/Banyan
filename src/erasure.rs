//! Reed-Solomon erasure coding over GF(256).
//!
//! Splits a byte string into `k` data shards plus `m` parity shards. Any `k`
//! of the `k + m` shards reconstruct the original bytes, so a replica
//! generation can be spread across sites and survive up to `m` lost shards.
//!
//! Erasure coding alone provides **no integrity**: a corrupted shard (as
//! opposed to a missing one) can silently produce wrong output. Callers
//! must checksum each shard (for example BLAKE3) and treat a shard that
//! fails its checksum as lost (`None`) before decoding, and should verify
//! the reconstructed bytes against a trusted digest.
//!
//! The code is systematic: the first `k` shards are the
//! original data (zero-padded to an equal length), which keeps single-site
//! reads cheap and makes shard layouts inspectable.
//!
//! The implementation is deliberately small and self-contained (no external
//! dependency): field arithmetic uses the standard polynomial `0x11d`
//! (generator 2), and the generator matrix is a Vandermonde matrix made
//! systematic by multiplying with the inverse of its top square block.

use std::fmt;
use std::sync::OnceLock;

/// Primitive polynomial for GF(256) (`x^8 + x^4 + x^3 + x^2 + 1`).
const PRIMITIVE_POLYNOMIAL: u16 = 0x11d;

#[derive(Debug)]
enum ErrorKind {
    InvalidParameters,
    TooFewShards,
    InconsistentShardLengths,
    ShardTooLong,
    SingularMatrix,
}

/// Errors from erasure encoding or decoding.
#[derive(Debug)]
pub struct ErasureError {
    kind: ErrorKind,
    detail: String,
}

impl fmt::Display for ErasureError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.detail)
    }
}

impl std::error::Error for ErasureError {}

impl ErasureError {
    /// Whether the failure was simply too few usable shards.
    pub fn is_too_few_shards(&self) -> bool {
        matches!(self.kind, ErrorKind::TooFewShards)
    }
}

fn error(kind: ErrorKind, detail: impl Into<String>) -> ErasureError {
    ErasureError {
        kind,
        detail: detail.into(),
    }
}

struct GfTables {
    exp: [u8; 512],
    log: [u8; 256],
}

fn tables() -> &'static GfTables {
    static TABLES: OnceLock<GfTables> = OnceLock::new();
    TABLES.get_or_init(|| {
        let mut exp = [0u8; 512];
        let mut log = [0u8; 256];
        let mut value: u16 = 1;
        for (power, slot) in exp.iter_mut().enumerate().take(255) {
            *slot = value as u8;
            log[value as usize] = power as u8;
            value <<= 1;
            if value & 0x100 != 0 {
                value ^= PRIMITIVE_POLYNOMIAL;
            }
        }
        for power in 255..512 {
            exp[power] = exp[power - 255];
        }
        GfTables { exp, log }
    })
}

fn mul(left: u8, right: u8) -> u8 {
    if left == 0 || right == 0 {
        return 0;
    }
    let tables = tables();
    tables.exp[tables.log[left as usize] as usize + tables.log[right as usize] as usize]
}

fn div(numerator: u8, denominator: u8) -> u8 {
    debug_assert!(denominator != 0);
    if numerator == 0 {
        return 0;
    }
    let tables = tables();
    let power =
        tables.log[numerator as usize] as usize + 255 - tables.log[denominator as usize] as usize;
    tables.exp[power]
}

fn field_pow(base: u8, exponent: usize) -> u8 {
    if exponent == 0 {
        return 1;
    }
    if base == 0 {
        return 0;
    }
    let tables = tables();
    let log = tables.log[base as usize] as usize;
    tables.exp[(log * exponent) % 255]
}

/// Invert a square GF(256) matrix with Gauss-Jordan elimination.
#[allow(clippy::needless_range_loop)]
fn invert(matrix: &[Vec<u8>]) -> Option<Vec<Vec<u8>>> {
    let size = matrix.len();
    if size == 0 || matrix.iter().any(|row| row.len() != size) {
        return None;
    }
    let mut augmented: Vec<Vec<u8>> = matrix
        .iter()
        .enumerate()
        .map(|(index, row)| {
            let mut extended = row.clone();
            let mut identity = vec![0u8; size];
            identity[index] = 1;
            extended.extend(identity);
            extended
        })
        .collect();
    for column in 0..size {
        let pivot = (column..size).find(|row| augmented[*row][column] != 0)?;
        augmented.swap(column, pivot);
        let scale = div(1, augmented[column][column]);
        for entry in 0..2 * size {
            augmented[column][entry] = mul(augmented[column][entry], scale);
        }
        for row in 0..size {
            if row != column && augmented[row][column] != 0 {
                let factor = augmented[row][column];
                for entry in 0..2 * size {
                    augmented[row][entry] ^= mul(factor, augmented[column][entry]);
                }
            }
        }
    }
    Some(
        augmented
            .into_iter()
            .map(|mut row| row.split_off(size))
            .collect(),
    )
}

/// Systematic generator matrix: the top `k` rows are the identity and the
/// remaining `m` rows are the parity coefficients.
#[allow(clippy::needless_range_loop)]
fn generator_matrix(
    data_shards: usize,
    parity_shards: usize,
) -> Result<Vec<Vec<u8>>, ErasureError> {
    let total = data_shards + parity_shards;
    // Vandermonde rows [1, r, r^2, ...] over distinct evaluation points r.
    let vandermonde: Vec<Vec<u8>> = (0..total)
        .map(|row| {
            (0..data_shards)
                .map(|column| field_pow(row as u8, column))
                .collect()
        })
        .collect();
    let top_inverse = invert(&vandermonde[..data_shards]).ok_or_else(|| {
        error(
            ErrorKind::InvalidParameters,
            "too many shards: GF(256) evaluation points are not distinct",
        )
    })?;
    Ok(vandermonde
        .iter()
        .map(|row| {
            (0..data_shards)
                .map(|column| {
                    let mut sum = 0u8;
                    for (index, coefficient) in row.iter().enumerate() {
                        sum ^= mul(*coefficient, top_inverse[index][column]);
                    }
                    sum
                })
                .collect()
        })
        .collect())
}

/// One erasure-coded split of a byte string.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ErasureCoded {
    pub data_shards: usize,
    pub parity_shards: usize,
    /// Length of the original byte string (shards are zero-padded).
    pub original_len: u64,
    /// `data_shards + parity_shards` equal-length shards; index `i`
    /// corresponds to row `i` of the generator matrix.
    pub shards: Vec<Vec<u8>>,
}

impl ErasureCoded {
    /// Decode a shard set using this encoding's parameters, rejecting a
    /// shard vector that does not match the encoded layout. Prefer this
    /// over `erasure_decode`, which cannot detect wrong `k`/length inputs.
    pub fn decode_with(&self, shards: &[Option<Vec<u8>>]) -> Result<Vec<u8>, ErasureError> {
        if shards.len() != self.data_shards + self.parity_shards {
            return Err(error(
                ErrorKind::InvalidParameters,
                format!(
                    "expected {} shard slots for this encoding, got {}",
                    self.data_shards + self.parity_shards,
                    shards.len()
                ),
            ));
        }
        erasure_decode(shards, self.data_shards, self.original_len)
    }
}

fn validate_parameters(data_shards: usize, parity_shards: usize) -> Result<(), ErasureError> {
    if data_shards == 0 {
        return Err(error(
            ErrorKind::InvalidParameters,
            "data shard count must be at least 1",
        ));
    }
    if data_shards + parity_shards > 255 {
        return Err(error(
            ErrorKind::InvalidParameters,
            "total shard count must not exceed 255 (GF(256) evaluation points)",
        ));
    }
    Ok(())
}

pub fn erasure_encode(
    data: &[u8],
    data_shards: usize,
    parity_shards: usize,
) -> Result<ErasureCoded, ErasureError> {
    validate_parameters(data_shards, parity_shards)?;
    let shard_len = data.len().div_ceil(data_shards);
    let mut shards: Vec<Vec<u8>> = (0..data_shards)
        .map(|index| {
            let start = index * shard_len;
            let end = (start + shard_len).min(data.len());
            let mut shard = if start < data.len() {
                data[start..end].to_vec()
            } else {
                Vec::new()
            };
            shard.resize(shard_len, 0);
            shard
        })
        .collect();
    if shard_len > 0 && parity_shards > 0 {
        let matrix = generator_matrix(data_shards, parity_shards)?;
        for row in matrix.iter().skip(data_shards) {
            let mut parity = vec![0u8; shard_len];
            for (column, shard) in shards.iter().enumerate().take(data_shards) {
                let coefficient = row[column];
                if coefficient == 0 {
                    continue;
                }
                for (byte, source) in parity.iter_mut().zip(shard) {
                    *byte ^= mul(coefficient, *source);
                }
            }
            shards.push(parity);
        }
    } else if shard_len == 0 {
        shards.extend((0..parity_shards).map(|_| Vec::new()));
    }
    Ok(ErasureCoded {
        data_shards,
        parity_shards,
        original_len: data.len() as u64,
        shards,
    })
}

/// Reconstruct the original bytes from any `k` of the shards. `shards` must
/// have `k + m` slots; `None` marks a lost shard.
pub fn erasure_decode(
    shards: &[Option<Vec<u8>>],
    data_shards: usize,
    original_len: u64,
) -> Result<Vec<u8>, ErasureError> {
    if data_shards == 0 {
        return Err(error(
            ErrorKind::InvalidParameters,
            "data shard count must be at least 1",
        ));
    }
    if shards.len() < data_shards {
        return Err(error(
            ErrorKind::TooFewShards,
            format!("need {data_shards} shards of {} provided", shards.len()),
        ));
    }
    validate_parameters(data_shards, shards.len() - data_shards)?;
    let available: Vec<(usize, &Vec<u8>)> = shards
        .iter()
        .enumerate()
        .filter_map(|(index, shard)| shard.as_ref().map(|shard| (index, shard)))
        .collect();
    if available.len() < data_shards {
        return Err(error(
            ErrorKind::TooFewShards,
            format!(
                "need {data_shards} shards but only {} are available",
                available.len()
            ),
        ));
    }
    let chosen = &available[..data_shards];
    let shard_len = chosen[0].1.len();
    if available.iter().any(|(_, shard)| shard.len() != shard_len) {
        return Err(error(
            ErrorKind::InconsistentShardLengths,
            "available shards have different lengths",
        ));
    }
    let capacity = (data_shards as u64).saturating_mul(shard_len as u64);
    if original_len > capacity {
        return Err(error(
            ErrorKind::ShardTooLong,
            format!("original length {original_len} exceeds {capacity} bytes of shard capacity"),
        ));
    }
    if shard_len == 0 {
        return Ok(Vec::new());
    }
    let parity_shards = shards.len() - data_shards;
    let matrix = generator_matrix(data_shards, parity_shards)?;
    let selected: Vec<Vec<u8>> = chosen
        .iter()
        .map(|(index, _)| matrix[*index].clone())
        .collect();
    let inverse = invert(&selected).ok_or_else(|| {
        error(
            ErrorKind::SingularMatrix,
            "selected shard set does not span the data (singular matrix)",
        )
    })?;
    let mut recovered: Vec<Vec<u8>> = Vec::with_capacity(data_shards);
    for coefficients in inverse.iter().take(data_shards) {
        let mut shard = vec![0u8; shard_len];
        for (position, (_, source)) in chosen.iter().enumerate() {
            let coefficient = coefficients[position];
            if coefficient == 0 {
                continue;
            }
            for (byte, value) in shard.iter_mut().zip(source.iter()) {
                *byte ^= mul(coefficient, *value);
            }
        }
        recovered.push(shard);
    }
    let mut output: Vec<u8> = recovered.concat();
    output.truncate(original_len as usize);
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::{erasure_decode, erasure_encode, generator_matrix};

    fn sample(len: usize) -> Vec<u8> {
        (0..len).map(|index| (index * 37 % 251) as u8).collect()
    }

    #[test]
    fn generator_matrix_is_systematic() {
        let matrix = generator_matrix(3, 2).unwrap();
        for (row, entries) in matrix.iter().take(3).enumerate() {
            for (column, value) in entries.iter().enumerate() {
                assert_eq!(*value, u8::from(row == column), "row {row} col {column}");
            }
        }
    }

    #[test]
    fn round_trip_without_loss() {
        for (data, parity) in [(1usize, 0usize), (1, 1), (3, 2), (5, 3), (10, 4)] {
            for len in [0usize, 1, 7, 1000] {
                let original = sample(len);
                let coded = erasure_encode(&original, data, parity).unwrap();
                assert_eq!(coded.shards.len(), data + parity);
                let shards: Vec<Option<Vec<u8>>> = coded.shards.iter().cloned().map(Some).collect();
                let decoded = erasure_decode(&shards, data, coded.original_len).unwrap();
                assert_eq!(decoded, original, "k={data} m={parity} len={len}");
            }
        }
    }

    #[test]
    fn any_k_shards_reconstruct() {
        let original = sample(1234);
        let (data, parity) = (3usize, 2usize);
        let coded = erasure_encode(&original, data, parity).unwrap();
        let total = data + parity;
        // Enumerate every exactly-k subset of the total shards.
        for mask in 0u32..(1 << total) {
            if mask.count_ones() as usize != data {
                continue;
            }
            let shards: Vec<Option<Vec<u8>>> = (0..total)
                .map(|index| {
                    if mask & (1 << index) != 0 {
                        Some(coded.shards[index].clone())
                    } else {
                        None
                    }
                })
                .collect();
            let decoded = erasure_decode(&shards, data, coded.original_len).unwrap();
            assert_eq!(decoded, original, "mask {mask:05b}");
        }
    }

    #[test]
    fn too_few_shards_are_rejected() {
        let coded = erasure_encode(&sample(64), 3, 2).unwrap();
        let shards: Vec<Option<Vec<u8>>> = coded
            .shards
            .iter()
            .enumerate()
            .map(|(index, shard)| (index < 2).then(|| shard.clone()))
            .collect();
        assert!(erasure_decode(&shards, 3, coded.original_len).is_err());
    }

    #[test]
    fn mismatched_shard_lengths_are_rejected() {
        let shards = vec![Some(vec![1u8; 10]), Some(vec![2u8; 9]), Some(vec![3u8; 10])];
        assert!(erasure_decode(&shards, 3, 10).is_err());
    }

    #[test]
    fn decode_rejects_shard_counts_beyond_gf256() {
        // 257 shards would wrap evaluation points; this must be an error,
        // never a panic.
        let shards = vec![Some(vec![0u8; 1]); 257];
        let error = erasure_decode(&shards, 257, 1).unwrap_err();
        assert!(error.to_string().contains("255"), "{error}");
    }

    #[test]
    fn decode_rejects_length_mismatch_in_unchosen_shards() {
        let shards = vec![Some(vec![1u8; 10]), Some(vec![2u8; 10]), Some(vec![3u8; 9])];
        let error = erasure_decode(&shards, 2, 10).unwrap_err();
        assert!(error.to_string().contains("different lengths"), "{error}");
    }

    #[test]
    fn decode_with_validates_the_encoded_layout() {
        let coded = erasure_encode(&sample(100), 4, 2).unwrap();
        let full: Vec<Option<Vec<u8>>> = coded.shards.iter().cloned().map(Some).collect();
        assert_eq!(coded.decode_with(&full).unwrap(), sample(100));

        // Wrong number of shard slots is rejected rather than misdecoded.
        assert!(coded.decode_with(&full[..4]).is_err());

        // Loss still decodes when k shards remain.
        let mut lossy = full.clone();
        lossy[0] = None;
        lossy[2] = None;
        assert_eq!(coded.decode_with(&lossy).unwrap(), sample(100));
    }

    #[test]
    fn maximum_shard_count_round_trips() {
        // k=1, m=254 uses all 255 GF(256) evaluation points.
        let original = sample(31);
        let coded = erasure_encode(&original, 1, 254).unwrap();
        assert_eq!(coded.shards.len(), 255);
        for index in [0usize, 1, 127, 254] {
            let shards: Vec<Option<Vec<u8>>> = coded
                .shards
                .iter()
                .enumerate()
                .map(|(slot, shard)| (slot == index).then(|| shard.clone()))
                .collect();
            assert_eq!(
                erasure_decode(&shards, 1, coded.original_len).unwrap(),
                original
            );
        }
    }

    #[test]
    fn invalid_parameters_are_rejected() {
        assert!(erasure_encode(b"x", 0, 1).is_err());
        assert!(erasure_encode(b"x", 200, 100).is_err());
    }
}
