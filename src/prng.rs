//! Deterministic pseudo-random number generator for simulations.

/// Exact integer probability `num / den` (`0 <= num <= den`, `den > 0`).
///
/// Avoids floating point so simulations reproduce identically across builds
/// and targets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ratio {
    pub num: u64,
    pub den: u64,
}

impl Ratio {
    pub const ZERO: Self = Self { num: 0, den: 1 };
    pub const ONE: Self = Self { num: 1, den: 1 };

    pub const fn new(num: u64, den: u64) -> Self {
        assert!(den > 0 && num <= den, "invalid ratio");
        Self { num, den }
    }
}

/// Deterministic Xoshiro256++ PRNG seeded via SplitMix64.
#[derive(Debug, Clone)]
pub struct Prng {
    s: [u64; 4],
}

impl Prng {
    pub fn from_seed(seed: u64) -> Self {
        let mut z = seed;
        let mut next = || {
            z = z.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut x = z;
            x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            x ^ (x >> 31)
        };
        Self {
            s: [next(), next(), next(), next()],
        }
    }

    pub fn next_u64(&mut self) -> u64 {
        let result = self.s[0]
            .wrapping_add(self.s[3])
            .rotate_left(23)
            .wrapping_add(self.s[0]);
        let t = self.s[1] << 17;
        self.s[2] ^= self.s[0];
        self.s[3] ^= self.s[1];
        self.s[1] ^= self.s[2];
        self.s[0] ^= self.s[3];
        self.s[2] ^= t;
        self.s[3] = self.s[3].rotate_left(45);
        result
    }

    pub fn child(&mut self) -> Self {
        Self::from_seed(self.next_u64())
    }

    pub fn range_inclusive(&mut self, min: u64, max: u64) -> u64 {
        assert!(min <= max, "empty range");
        if min == max {
            return min;
        }
        let span = max.wrapping_sub(min);
        if span == u64::MAX {
            return self.next_u64();
        }
        let bound = span + 1;
        let threshold = bound.wrapping_neg() % bound;
        loop {
            let r = self.next_u64();
            if r >= threshold {
                return min + (r % bound);
            }
        }
    }

    pub fn chance(&mut self, ratio: Ratio) -> bool {
        if ratio.num == 0 {
            false
        } else if ratio.num == ratio.den {
            true
        } else {
            self.range_inclusive(0, ratio.den - 1) < ratio.num
        }
    }

    /// Integer geometric latency sample starting at `1`, capped at `16 * mean`.
    pub fn geometric(&mut self, mean: u64) -> u64 {
        if mean <= 1 {
            return mean;
        }
        let cap = mean.saturating_mul(16);
        let mut ticks = 1u64;
        while ticks < cap && self.range_inclusive(0, mean - 1) != 0 {
            ticks += 1;
        }
        ticks
    }

    pub fn shuffle<T>(&mut self, slice: &mut [T]) {
        for i in (1..slice.len()).rev() {
            let j = self.range_inclusive(0, i as u64) as usize;
            slice.swap(i, j);
        }
    }

    pub fn fill_bytes(&mut self, dst: &mut [u8]) {
        let (chunks, rem) = dst.as_chunks_mut::<8>();
        for chunk in chunks {
            chunk.copy_from_slice(&self.next_u64().to_le_bytes());
        }
        if !rem.is_empty() {
            let bytes = self.next_u64().to_le_bytes();
            rem.copy_from_slice(&bytes[..rem.len()]);
        }
    }
}
