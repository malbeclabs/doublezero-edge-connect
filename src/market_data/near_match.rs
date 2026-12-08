//! Near-match hints for an unknown instrument: the venue's symbols closest to what the caller sent.
//!
//! The `404` that carries them is public and uncached for every new name, so the work per request
//! is bounded whatever the caller sends or the venue holds: three binary searches, at most
//! [`PREFIX_SCAN_MAX`] names walked per prefix, and an edit-distance scan only on a venue of at
//! most [`DISTANCE_SCAN_MAX`] names, which stops once it has spent [`MAX_CELLS`].

/// A venue with more symbols than this gets prefix hints only.
pub const DISTANCE_SCAN_MAX: usize = 5_000;
/// The most names walked from each prefix's place in the sorted list.
pub const PREFIX_SCAN_MAX: usize = 256;
/// The most edit-distance cells one request computes: well under a millisecond. A venue whose
/// names all share a long prefix with the query spends it early and gets the names it reached.
pub const MAX_CELLS: usize = 100_000;
/// The most hints one answer carries.
pub const MAX_HINTS: usize = 5;
/// The longest query that gets hints, the most bytes a symbol can have.
pub const MAX_QUERY: usize = 64;

/// The farthest edit distance that still counts as a near match.
const MAX_DISTANCE: usize = 2;

/// Up to [`MAX_HINTS`] items of `sorted` (sorted by `name`, in byte order), best first: a
/// case-insensitive exact match, then names starting with the query, then names within edit
/// distance 2. Ties break by distance, then length, then bytes, then position. Two items sharing
/// a name are two hints.
///
/// Symbols are ASCII, so a non-ASCII or over-long query cannot be near one and gets no hints;
/// refusing it up front also means nothing here ever slices inside a character.
///
/// Above [`DISTANCE_SCAN_MAX`] names only the binary searches run, so a mixed-case symbol
/// (`xyz:TSLA`) is missed for a query like `XYZ:tsla`.
pub fn near_matches<'a, T>(
    query: &str,
    sorted: &'a [T],
    name: impl Fn(&'a T) -> &'a str,
) -> Vec<&'a T> {
    let at = |i: usize| name(&sorted[i]);
    debug_assert!(
        (1..sorted.len()).all(|i| at(i - 1) <= at(i)),
        "the prefix searches need byte order"
    );
    if query.is_empty() || query.len() > MAX_QUERY || !query.is_ascii() {
        return Vec::new();
    }
    let q = query.as_bytes();
    // (tier, distance, length, name, position): tier 0 exact, 1 prefix, 2 distance.
    let mut found: Vec<(u8, usize, usize, &'a str, usize)> = Vec::new();

    let variants = [
        query.to_owned(),
        query.to_ascii_uppercase(),
        query.to_ascii_lowercase(),
    ];
    for (i, prefix) in variants.iter().enumerate() {
        if variants[..i].contains(prefix) {
            continue;
        }
        // `partition_point` by position: its closure's borrow could not outlive the call.
        let (mut lo, mut hi) = (0, sorted.len());
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if at(mid).as_bytes() < prefix.as_bytes() {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        for (i, s) in (lo..sorted.len())
            .map(|i| (i, at(i)))
            .take(PREFIX_SCAN_MAX)
            .take_while(|(_, s)| s.starts_with(prefix.as_str()))
        {
            let tier = if s.eq_ignore_ascii_case(query) { 0 } else { 1 };
            found.push((tier, 0, s.len(), s, i));
        }
    }

    if sorted.len() <= DISTANCE_SCAN_MAX {
        let mut rows = [
            vec![0; MAX_QUERY + 1],
            vec![0; MAX_QUERY + 1],
            vec![0; MAX_QUERY + 1],
        ];
        let mut budget = MAX_CELLS;
        for (i, s) in (0..sorted.len()).map(|i| (i, at(i))) {
            // The case variants above miss a mixed-case prefix (`xyz:T` for `xyz:TSLA`).
            let b = s.as_bytes();
            if b.len() >= q.len() && b[..q.len()].eq_ignore_ascii_case(q) {
                let tier = if b.len() == q.len() { 0 } else { 1 };
                found.push((tier, 0, s.len(), s, i));
            } else if budget == 0 {
                // Spent: the prefix check above costs no cells and still runs.
            } else if let Some(d) = distance_within(q, b, &mut rows, &mut budget) {
                let tier = if d == 0 { 0 } else { 2 };
                found.push((tier, d, s.len(), s, i));
            }
        }
    }

    found.sort_unstable();
    // An item can be found more than once (by two case variants, or as a prefix and a near
    // match); the sort puts its best entry first.
    let mut hints: Vec<usize> = Vec::with_capacity(MAX_HINTS);
    for (.., i) in found {
        if !hints.contains(&i) {
            hints.push(i);
            if hints.len() == MAX_HINTS {
                break;
            }
        }
    }
    hints.into_iter().map(|i| &sorted[i]).collect()
}

/// Case-insensitive optimal-string-alignment distance between `q` (at most [`MAX_QUERY`] bytes)
/// and `s`, or `None` once it must exceed [`MAX_DISTANCE`]. Rows are indexed by `q`'s bytes, so
/// their length is bounded by the query, not by the symbol.
///
/// Only the band `|i - j| <= MAX_DISTANCE` is computed: a cell outside it is already over the
/// limit, and without the band a query sharing a long prefix with every symbol never trips the
/// early exit and pays the whole table per symbol. Each cell computed is taken from `budget`; at
/// zero the comparison stops and reports no match.
fn distance_within(
    q: &[u8],
    s: &[u8],
    rows: &mut [Vec<usize>; 3],
    budget: &mut usize,
) -> Option<usize> {
    // Any value over the limit stands for "too far"; it stays over it after `+ 1`.
    const FAR: usize = MAX_DISTANCE + 1;
    if q.len().abs_diff(s.len()) > MAX_DISTANCE {
        return None;
    }
    let lower = |b: u8| b.to_ascii_lowercase();
    let n = q.len();
    let [two_back, prev, cur] = rows;
    for (j, v) in prev.iter_mut().enumerate().take(n.min(FAR) + 1) {
        *v = j;
    }
    for i in 1..=s.len() {
        let lo = i.saturating_sub(MAX_DISTANCE).max(1);
        let hi = (i + MAX_DISTANCE).min(n);
        // The cells either side of the band are read by this row and the next.
        cur[lo - 1] = if lo == 1 { i.min(FAR) } else { FAR };
        if hi < n {
            cur[hi + 1] = FAR;
        }
        let mut row_min = cur[lo - 1];
        let width = (hi + 1).saturating_sub(lo);
        if *budget < width {
            *budget = 0;
            return None;
        }
        *budget -= width;
        for j in lo..=hi {
            #[cfg(test)]
            tests::CELLS.with(|c| c.set(c.get() + 1));
            let cost = usize::from(lower(s[i - 1]) != lower(q[j - 1]));
            let mut d = (prev[j] + 1).min(cur[j - 1] + 1).min(prev[j - 1] + cost);
            if i > 1
                && j > 1
                && lower(s[i - 1]) == lower(q[j - 2])
                && lower(s[i - 2]) == lower(q[j - 1])
            {
                d = d.min(two_back[j - 2] + 1);
            }
            cur[j] = d.min(FAR);
            row_min = row_min.min(cur[j]);
        }
        // No later row can drop below this one's minimum, transpositions included.
        if row_min > MAX_DISTANCE {
            return None;
        }
        std::mem::swap(two_back, prev);
        std::mem::swap(prev, cur);
    }
    Some(prev[n]).filter(|&d| d <= MAX_DISTANCE)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    thread_local! {
        pub(super) static CELLS: Cell<usize> = const { Cell::new(0) };
    }

    fn nm<'a>(query: &str, sorted: &'a [&'a str]) -> Vec<&'a str> {
        near_matches(query, sorted, |s| *s)
            .into_iter()
            .copied()
            .collect()
    }

    fn venue(names: &[&'static str]) -> Vec<&'static str> {
        let mut v = names.to_vec();
        v.sort_unstable();
        v
    }

    #[test]
    fn exact_case_insensitive_match_comes_first() {
        let v = venue(&["BTCUSD", "BTC", "ETH", "BT"]);
        assert_eq!(nm("btc", &v)[0], "BTC");
    }

    #[test]
    fn exact_case_insensitive_match_on_mixed_case_symbol() {
        let v = venue(&["xyz:TSLA", "xyz:TSLB"]);
        assert_eq!(nm("XYZ:tsla", &v)[0], "xyz:TSLA");
    }

    #[test]
    fn prefix_matches_in_each_case() {
        let v = venue(&["BTC", "BTCUSD", "ETH", "xyz:TSLA"]);
        for q in ["BT", "bt"] {
            let h = nm(q, &v);
            assert_eq!(&h[..2], &["BTC", "BTCUSD"], "{q}");
        }
        assert_eq!(nm("XYZ:", &v), vec!["xyz:TSLA"]);
        for q in ["xyz:t", "XYZ:T"] {
            assert_eq!(nm(q, &v), vec!["xyz:TSLA"], "{q}");
        }
    }

    #[test]
    fn distance_two_matches_follow() {
        let v = venue(&["BTC", "SOL", "DOGE"]);
        assert_eq!(nm("BTX", &v), vec!["BTC"]);
        // A transposition is one edit.
        assert_eq!(nm("TBC", &v), vec!["BTC"]);
        assert!(nm("XYZW", &v).is_empty());
    }

    #[test]
    fn at_most_five_hints() {
        let v = venue(&["A1", "A2", "A3", "A4", "A5", "A6", "A7"]);
        assert_eq!(nm("A", &v).len(), MAX_HINTS);
    }

    #[test]
    fn ties_break_by_distance_then_length_then_bytes() {
        let v = venue(&["ABCD", "ABXY", "ABCDE", "ABCDEF", "ABDC", "XBCD"]);
        assert_eq!(
            nm("abcd", &v),
            vec!["ABCD", "ABCDE", "ABCDEF", "ABDC", "XBCD"]
        );
        let v = venue(&["BTCB", "BTCA", "BTCAA", "BTC"]);
        assert_eq!(nm("BTC", &v), vec!["BTC", "BTCA", "BTCB", "BTCAA"]);
    }

    #[test]
    fn no_distance_scan_above_the_cap() {
        let names: Vec<String> = (0..=DISTANCE_SCAN_MAX)
            .map(|i| format!("S{i:05}"))
            .collect();
        let v: Vec<&str> = names.iter().map(String::as_str).collect();
        assert!(v.windows(2).all(|w| w[0] < w[1]));
        // One edit from S00001, but no name starts with it.
        assert!(nm("S0000X", &v).is_empty());
        let under: Vec<&str> = v[..DISTANCE_SCAN_MAX].to_vec();
        assert!(!nm("S0000X", &under).is_empty());
    }

    #[test]
    fn empty_venue_gives_no_hints() {
        assert!(nm("BTC", &[]).is_empty());
        assert!(nm("", &venue(&["BTC"])).is_empty());
    }

    #[test]
    fn long_query_gets_no_hints() {
        let name: &'static str = "A".repeat(MAX_QUERY).leak();
        let v = venue(&[name]);
        assert_eq!(nm(name, &v), vec![name]);
        assert!(nm(&format!("{name}A"), &v).is_empty());
    }

    #[test]
    fn multibyte_character_across_byte_64_does_not_panic() {
        let q = format!("{}é", "A".repeat(MAX_QUERY - 1));
        assert!(!q.is_char_boundary(MAX_QUERY));
        let name: &'static str = "A".repeat(MAX_QUERY).leak();
        assert!(nm(&q, &venue(&[name])).is_empty());
    }

    #[test]
    fn non_ascii_query_gets_no_hints() {
        assert!(nm("BTé", &venue(&["BTC", "BT"])).is_empty());
    }

    #[test]
    fn distance_matches_a_reference() {
        fn reference(a: &[u8], b: &[u8]) -> usize {
            let (n, m) = (a.len(), b.len());
            let mut d = vec![vec![0; m + 1]; n + 1];
            for (i, row) in d.iter_mut().enumerate() {
                row[0] = i;
            }
            d[0] = (0..=m).collect();
            for i in 1..=n {
                for j in 1..=m {
                    let cost = usize::from(a[i - 1] != b[j - 1]);
                    d[i][j] = (d[i - 1][j] + 1)
                        .min(d[i][j - 1] + 1)
                        .min(d[i - 1][j - 1] + cost);
                    if i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                        d[i][j] = d[i][j].min(d[i - 2][j - 2] + 1);
                    }
                }
            }
            d[n][m]
        }
        let words = [
            "",
            "a",
            "ab",
            "ba",
            "abc",
            "acb",
            "bca",
            "abcd",
            "badc",
            "xyz",
            "abxd",
            "dcba",
            "abcdefgh",
            "abcdefhg",
            "abcdxfgh",
            "abcdefg",
            "abcdefghij",
            "bacdefgh",
            "hgfedcba",
            "abcdefghi",
            "xbcdefgy",
        ];
        let mut rows = [
            vec![0; MAX_QUERY + 1],
            vec![0; MAX_QUERY + 1],
            vec![0; MAX_QUERY + 1],
        ];
        for a in words {
            for b in words {
                let want =
                    Some(reference(a.as_bytes(), b.as_bytes())).filter(|&d| d <= MAX_DISTANCE);
                assert_eq!(
                    distance_within(a.as_bytes(), b.as_bytes(), &mut rows, &mut { usize::MAX }),
                    want,
                    "{a} {b}"
                );
            }
        }
    }

    #[test]
    fn distance_scan_cost_is_bounded_per_request() {
        // The worst case: a near-full-length query sharing a long prefix with every symbol on a
        // full venue, so the early exit fires late or not at all. Unbounded this took ~16x the
        // budget (8.5 ms in a release build); the band alone bounds only the cost per symbol.
        let names: Vec<String> = (0..DISTANCE_SCAN_MAX)
            .map(|i| format!("{}{i:05}", "K".repeat(MAX_QUERY - 5)))
            .collect();
        let v: Vec<&str> = names.iter().map(String::as_str).collect();
        let query = format!("{}X0000", "K".repeat(MAX_QUERY - 6));
        CELLS.with(|c| c.set(0));
        let hints = nm(&query, &v);
        assert!(!hints.is_empty());
        let cells = CELLS.with(Cell::get);
        assert!(cells <= MAX_CELLS, "{cells} cells");
        assert!(
            cells > MAX_CELLS / 2,
            "{cells} cells: the case no longer reaches the budget"
        );
    }

    #[test]
    fn a_spent_budget_still_finds_a_mixed_case_prefix() {
        // Names near the query's length cost cells each, so the budget runs out before the last,
        // which only the case-insensitive prefix check (no cells) finds for a query in another case.
        let alphabet: Vec<char> = ('0'..='9').chain('A'..='S').collect();
        let mut names: Vec<String> = Vec::new();
        'fill: for a in &alphabet {
            for b in &alphabet {
                for c in &alphabet {
                    if names.len() == DISTANCE_SCAN_MAX - 1 {
                        break 'fill;
                    }
                    names.push(format!("zz:{a}{b}{c}"));
                }
            }
        }
        names.push("zz:Tsla".into());
        let v: Vec<&str> = names.iter().map(String::as_str).collect();
        CELLS.with(|c| c.set(0));
        let hints = nm("ZZ:tsl", &v);
        let cells = CELLS.with(Cell::get);
        assert!(cells + 64 >= MAX_CELLS, "the budget was not spent: {cells}");
        assert_eq!(hints[0], "zz:Tsla");
    }

    #[test]
    fn the_prefix_walk_is_capped() {
        let mut names: Vec<String> = (0..=DISTANCE_SCAN_MAX)
            .map(|i| format!("Q{i:06}"))
            .collect();
        // Shorter, so it would rank first, but past the walk from `Q`'s place in the list.
        names.push("QZ".into());
        let v: Vec<&str> = names.iter().map(String::as_str).collect();
        let hints = nm("Q", &v);
        assert_eq!(hints.len(), MAX_HINTS);
        assert_eq!(hints[0], "Q000000");
        assert!(!hints.contains(&"QZ"));
        // Walked to from its own prefix, it is found.
        assert_eq!(nm("QZ", &v), ["QZ"]);
    }

    #[test]
    fn two_items_sharing_a_name_are_two_hints() {
        let v = [("DUP", 1), ("DUP", 2), ("DUQ", 3)];
        let hints: Vec<u32> = near_matches("DUP", &v, |t| t.0)
            .iter()
            .map(|t| t.1)
            .collect();
        assert_eq!(hints, [1, 2, 3]);
    }
}
