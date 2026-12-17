// Copyright (c) 2026 OceanBase.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Relative read costs in sequential row units, not elapsed time.
//! ANALYZE supplies table cardinality. Without column histograms the
//! selectivities and random-read penalties below are heuristics.

use crate::access::Rank;

#[derive(Clone, Copy, Debug)]
pub struct Estimate {
    pub rows: f64,
    pub startup: f64,
    pub total: f64,
}

pub fn estimate(path: Rank, rows: f64, width: Option<u64>) -> Estimate {
    let n = rows.max(1.0);
    let (hits, startup, per_row) = match path {
        Rank::FullScan => (n, 0.0, 1.0),
        // The number of distinct integer primary keys caps the scan.
        Rank::BoundedPrimary => ((n / 4.0).max(1.0), 1.0, 1.0),
        Rank::OpenPrimary => ((n / 3.0).max(1.0), 1.0, 1.0),
        Rank::UniqueEquality => (1.0, 2.0, 3.0),
        // Approximate distinct values by sqrt(n) until column stats exist.
        Rank::Equality => (n.sqrt(), 2.0, 3.0),
        Rank::IndexRange => ((n / 3.0).max(1.0), 2.0, 3.0),
    };
    let rows = width.map_or(hits, |w| hits.min(w as f64));
    Estimate {
        rows,
        startup,
        total: startup + per_row * rows,
    }
}

/// Index candidates have identical per-row costs, so the existing rank
/// orders them by expected matches. Compare the winner to the base scan.
pub fn prefer_index(base: Rank, width: Option<u64>, index: Rank, rows: Option<f64>) -> bool {
    if width == Some(0) {
        return false;
    }
    let Some(rows) = rows.filter(|n| n.is_finite() && *n >= 0.0) else {
        return index < base;
    };
    let scan = estimate(base, rows, width);
    let probe = estimate(index, rows, None);
    probe.total < scan.total || (probe.total == scan.total && index < base)
}

#[cfg(test)]
mod tests {
    use super::*;
    use Rank::*;

    #[test]
    fn compare_only_with_known_statistics() {
        assert!(prefer_index(FullScan, None, Equality, None));
        assert!(!prefer_index(FullScan, None, Equality, Some(6.0)));
        assert!(prefer_index(FullScan, None, Equality, Some(1000.0)));
        assert!(!prefer_index(
            BoundedPrimary,
            Some(2),
            UniqueEquality,
            Some(1000.0)
        ));
        assert!(prefer_index(
            BoundedPrimary,
            Some(600),
            Equality,
            Some(1000.0)
        ));
        assert_eq!(estimate(BoundedPrimary, 1000.0, Some(2)).rows, 2.0);
        assert!(!prefer_index(BoundedPrimary, Some(0), UniqueEquality, None));
    }
}
