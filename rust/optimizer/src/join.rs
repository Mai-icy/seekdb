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

//! Bounded left-deep search for reorderable inner equijoins.

pub struct JoinStats {
    pub primary: u64,
    pub rows: Option<f64>,
    pub indexes: Vec<u64>,
}

pub(crate) const MAX: usize = 6;

#[derive(Clone, Copy)]
pub struct Input {
    pub rows: Option<f64>,
    pub point: bool,
}

#[derive(Clone, Copy)]
pub struct Edge {
    pub left: usize,
    pub right: usize,
    pub left_primary: bool,
    pub right_primary: bool,
    pub left_indexed: bool,
    pub right_indexed: bool,
}

#[derive(Default, Clone, Copy)]
struct Links {
    any: usize,
    primary: usize,
    indexed: usize,
}

#[derive(Default, Clone, Copy)]
struct Path {
    cost: f64,
    rows: f64,
    last: usize,
}

/// Return logical input numbers in physical order, or None to retain SQL order.
pub fn order(inputs: &[Input], edges: &[Edge]) -> Option<Vec<usize>> {
    let n = inputs.len();
    if !(2..=MAX).contains(&n) {
        return None;
    }
    // Incomplete statistics cannot rank scans. Only promote a known point read.
    let driver = if inputs.iter().any(|t| t.rows.is_none()) {
        let first = inputs.iter().position(|t| t.point)?;
        if first == 0 {
            return None;
        }
        Some(first)
    } else {
        None
    };

    // Union all usable keys so predicate order cannot hide a primary probe.
    let mut links = [Links::default(); MAX];
    for e in edges {
        if e.left >= n || e.right >= n {
            return None;
        }
        for (inner, outer, primary, indexed) in [
            (e.left, e.right, e.left_primary, e.left_indexed),
            (e.right, e.left, e.right_primary, e.right_indexed),
        ] {
            links[inner].any |= 1 << outer;
            if primary {
                links[inner].primary |= 1 << outer;
            }
            if indexed {
                links[inner].indexed |= 1 << outer;
            }
        }
    }

    // Preserve binding order wherever connectivity permits.
    if let Some(first) = driver {
        let mut order = Vec::with_capacity(n);
        order.push(first);
        let mut mask = 1 << first;
        while order.len() < n {
            let i = (0..n).find(|&i| mask & (1 << i) == 0 && mask & links[i].any != 0)?;
            order.push(i);
            mask |= 1 << i;
        }
        return Some(order);
    }

    let mut best = [None; 1 << MAX];
    best[0] = Some(Path::default());
    let full = (1 << n) - 1;
    for mask in 0..full {
        let Some(prefix) = best[mask] else { continue };
        for (i, input) in inputs.iter().enumerate() {
            let keys = links[i];
            if mask & (1 << i) != 0 || (mask != 0 && mask & keys.any == 0) {
                continue;
            }
            let mut path = prefix;
            path.last = i;
            let rows = input.rows?.max(1.0);
            if mask == 0 {
                path.rows = if input.point { 1.0 } else { rows };
                path.cost = path.rows;
            } else {
                // One probe per outer row. A non-unique key also reads matches
                // (estimate the larger input without NDV) and may build a lookup.
                path.cost += prefix.rows;
                if mask & keys.primary == 0 {
                    if mask & keys.indexed == 0 {
                        path.cost += rows;
                    }
                    if !input.point {
                        path.rows = prefix.rows.max(rows);
                    }
                    path.cost += path.rows;
                }
            }
            // Ascending masks visit the original prefix first on equal costs.
            let slot = &mut best[mask | (1 << i)];
            if slot.is_none_or(|old| path.cost < old.cost) {
                *slot = Some(path);
            }
        }
    }
    let mut mask = full;
    let mut result = [0; MAX];
    let order = &mut result[..n];
    for id in order.iter_mut().rev() {
        *id = best[mask]?.last;
        mask ^= 1 << *id;
    }
    order.iter().copied().ne(0..n).then(|| order.to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(rows: Option<f64>) -> Input {
        Input { rows, point: false }
    }

    fn edge(left: usize, right: usize) -> Edge {
        Edge {
            left,
            right,
            left_primary: false,
            right_primary: false,
            left_indexed: false,
            right_indexed: false,
        }
    }

    #[test]
    fn missing_rows_only_allow_a_point_driver() {
        let mut inputs = [table(Some(100_000.0)), table(None)];
        let keys = [edge(0, 1)];
        assert_eq!(order(&inputs, &keys), None);
        inputs[1].point = true;
        assert_eq!(order(&inputs, &keys), Some(vec![1, 0]));
        inputs.swap(0, 1);
        assert_eq!(order(&inputs, &keys), None);
    }

    #[test]
    fn start_from_a_point_and_follow_connected_edges() {
        let mut inputs = [table(None), table(None), table(None)];
        let mut edges = [edge(0, 1), edge(1, 2)];
        edges[0].left_primary = true;
        assert_eq!(order(&inputs, &edges), None);
        inputs[2].point = true;
        assert_eq!(order(&inputs, &edges), Some(vec![2, 1, 0]));
        assert_eq!(order(&inputs, &edges[..1]), None);
    }

    #[test]
    fn prefer_small_drivers_and_the_best_available_probe() {
        let inputs = [table(Some(100.0)), table(Some(100.0))];
        let mut key = edge(0, 1);
        assert_eq!(order(&inputs, &[edge(0, 1)]), None);
        key.left_indexed = true;
        assert_eq!(order(&inputs, &[key]), Some(vec![1, 0]));
        let primary = Edge {
            right_primary: true,
            ..edge(0, 1)
        };
        assert_eq!(order(&inputs, &[key, primary]), None);
        assert_eq!(
            order(&[table(Some(100.0)), table(Some(2.0))], &[edge(0, 1)]),
            Some(vec![1, 0])
        );
    }

    #[test]
    fn limit_search_to_six_tables() {
        let mut inputs = [table(Some(100.0)); 7];
        inputs[5].point = true;
        let edges: Vec<_> = (0..6).map(|i| edge(i, i + 1)).collect();
        assert_eq!(
            order(&inputs[..6], &edges[..5]),
            Some(vec![5, 4, 3, 2, 1, 0])
        );
        assert_eq!(order(&inputs, &edges), None);
    }
}
