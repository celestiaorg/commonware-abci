//! CometBFT-style event queries (`tm.event = 'Tx' AND transfer.recipient = 'cosmos1...'`).
//!
//! Used by `tx_search`, `block_search` and websocket `subscribe`.

use std::collections::HashMap;

/// Events of a tx or block: composite key (`type.attribute`) -> values.
pub type Events = HashMap<String, Vec<String>>;

#[derive(Clone, Debug, PartialEq)]
pub enum Operand {
    Str(String),
    Num(f64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    Eq,
    Lt,
    Le,
    Gt,
    Ge,
    Contains,
    Exists,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Condition {
    pub key: String,
    pub op: Op,
    pub operand: Option<Operand>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Query {
    pub conditions: Vec<Condition>,
    pub raw: String,
}

fn split_and(s: &str) -> Vec<String> {
    // Split on " AND " (case-insensitive) outside of single quotes.
    let chars: Vec<char> = s.chars().collect();
    let mut parts = Vec::new();
    let mut cur = String::new();
    let mut in_quote = false;
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '\'' {
            in_quote = !in_quote;
        } else if !in_quote && i + 5 <= chars.len() {
            let window: String = chars[i..i + 5].iter().collect();
            if window.eq_ignore_ascii_case(" AND ") {
                parts.push(cur.trim().to_string());
                cur.clear();
                i += 5;
                continue;
            }
        }
        cur.push(chars[i]);
        i += 1;
    }
    if !cur.trim().is_empty() {
        parts.push(cur.trim().to_string());
    }
    parts
}

impl Query {
    pub fn parse(raw: &str) -> Result<Self, String> {
        let mut conditions = Vec::new();
        for part in split_and(raw) {
            if part.is_empty() {
                continue;
            }
            let upper = part.to_ascii_uppercase();
            if let Some(key) = upper.strip_suffix(" EXISTS") {
                conditions.push(Condition {
                    key: part[..key.len()].trim().to_string(),
                    op: Op::Exists,
                    operand: None,
                });
                continue;
            }
            let (key, op, rest) = if let Some(idx) = upper.find(" CONTAINS ") {
                (&part[..idx], Op::Contains, &part[idx + 10..])
            } else {
                let ops = [
                    ("<=", Op::Le),
                    (">=", Op::Ge),
                    ("=", Op::Eq),
                    ("<", Op::Lt),
                    (">", Op::Gt),
                ];
                let mut found = None;
                for (tok, op) in ops {
                    if let Some(idx) = part.find(tok) {
                        // pick the earliest operator occurrence (outside the key)
                        if found
                            .map(|(i, _, _): (usize, Op, usize)| idx < i)
                            .unwrap_or(true)
                        {
                            found = Some((idx, op, tok.len()));
                        }
                    }
                }
                let (idx, op, len) = found.ok_or_else(|| format!("invalid condition: {part}"))?;
                (&part[..idx], op, &part[idx + len..])
            };
            let key = key.trim().to_string();
            if key.is_empty() {
                return Err(format!("missing key in condition: {part}"));
            }
            let rest = rest.trim();
            let operand =
                if let Some(s) = rest.strip_prefix('\'').and_then(|r| r.strip_suffix('\'')) {
                    Operand::Str(s.to_string())
                } else if let Ok(n) = rest.parse::<f64>() {
                    Operand::Num(n)
                } else {
                    // TIME/DATE literals and bare words are compared as strings.
                    Operand::Str(
                        rest.trim_start_matches("TIME ")
                            .trim_start_matches("DATE ")
                            .to_string(),
                    )
                };
            conditions.push(Condition {
                key,
                op,
                operand: Some(operand),
            });
        }
        if conditions.is_empty() {
            return Err("empty query".into());
        }
        Ok(Self {
            conditions,
            raw: raw.to_string(),
        })
    }

    /// The value of the first `key = 'value'` condition on `key`.
    pub fn equality(&self, key: &str) -> Option<String> {
        self.conditions
            .iter()
            .find_map(|c| match (&c.op, &c.operand) {
                (Op::Eq, Some(Operand::Str(s))) if c.key == key => Some(s.clone()),
                (Op::Eq, Some(Operand::Num(n))) if c.key == key => Some(fmt_num(*n)),
                _ => None,
            })
    }

    /// Equality conditions usable as an index lookup (`key=value`), most selective first.
    pub fn index_keys(&self) -> Vec<String> {
        let mut keys: Vec<String> = self
            .conditions
            .iter()
            .filter(|c| c.op == Op::Eq && c.key != "tm.event")
            .filter_map(|c| match &c.operand {
                Some(Operand::Str(s)) => Some(format!("{}={}", c.key, s)),
                Some(Operand::Num(n)) => Some(format!("{}={}", c.key, fmt_num(*n))),
                None => None,
            })
            .collect();
        keys.sort_by_key(|k| if k.starts_with("tx.hash=") { 0 } else { 1 });
        keys
    }

    /// Inclusive height bounds implied by conditions on `key` (e.g. `tx.height`).
    pub fn height_range(&self, key: &str) -> (Option<i64>, Option<i64>) {
        let (mut lo, mut hi) = (None::<i64>, None::<i64>);
        for c in self.conditions.iter().filter(|c| c.key == key) {
            let Some(Operand::Num(n)) = c.operand else {
                continue;
            };
            let n = n as i64;
            match c.op {
                Op::Eq => {
                    lo = Some(lo.map_or(n, |l| l.max(n)));
                    hi = Some(hi.map_or(n, |h| h.min(n)));
                }
                Op::Gt => lo = Some(lo.map_or(n + 1, |l| l.max(n + 1))),
                Op::Ge => lo = Some(lo.map_or(n, |l| l.max(n))),
                Op::Lt => hi = Some(hi.map_or(n - 1, |h| h.min(n - 1))),
                Op::Le => hi = Some(hi.map_or(n, |h| h.min(n))),
                _ => {}
            }
        }
        (lo, hi)
    }

    pub fn matches(&self, events: &Events) -> bool {
        self.conditions.iter().all(|c| {
            let values = events.get(&c.key);
            match c.op {
                Op::Exists => values.is_some_and(|v| !v.is_empty()),
                _ => values.is_some_and(|vs| vs.iter().any(|v| cond_matches(c, v))),
            }
        })
    }
}

fn fmt_num(n: f64) -> String {
    if n.fract() == 0.0 {
        format!("{}", n as i64)
    } else {
        n.to_string()
    }
}

fn cond_matches(c: &Condition, value: &str) -> bool {
    let Some(operand) = &c.operand else {
        return true;
    };
    match (c.op, operand) {
        (Op::Contains, Operand::Str(s)) => value.contains(s.as_str()),
        (Op::Contains, Operand::Num(n)) => value.contains(&fmt_num(*n)),
        (Op::Eq, Operand::Str(s)) => value == s,
        (op, Operand::Num(n)) => {
            // Values like "100stake" compare on their numeric prefix, as CometBFT does.
            let numeric: String = value
                .chars()
                .take_while(|c| c.is_ascii_digit() || *c == '.' || *c == '-')
                .collect();
            let Ok(v) = numeric.parse::<f64>() else {
                return false;
            };
            match op {
                Op::Eq => v == *n,
                Op::Lt => v < *n,
                Op::Le => v <= *n,
                Op::Gt => v > *n,
                Op::Ge => v >= *n,
                _ => false,
            }
        }
        (op, Operand::Str(s)) => match op {
            Op::Lt => value < s.as_str(),
            Op::Le => value <= s.as_str(),
            Op::Gt => value > s.as_str(),
            Op::Ge => value >= s.as_str(),
            _ => false,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ev(pairs: &[(&str, &str)]) -> Events {
        let mut m = Events::new();
        for (k, v) in pairs {
            m.entry(k.to_string()).or_default().push(v.to_string());
        }
        m
    }

    #[test]
    fn parse_and_match() {
        let q = Query::parse(
            "tm.event = 'Tx' AND transfer.amount >= 5 AND message.sender CONTAINS 'cosmos'",
        )
        .unwrap();
        assert_eq!(q.conditions.len(), 3);
        let e = ev(&[
            ("tm.event", "Tx"),
            ("transfer.amount", "10stake"),
            ("message.sender", "cosmos1xyz"),
        ]);
        assert!(q.matches(&e));
        let e = ev(&[
            ("tm.event", "Tx"),
            ("transfer.amount", "1stake"),
            ("message.sender", "cosmos1xyz"),
        ]);
        assert!(!q.matches(&e));
        let q = Query::parse("tx.height=5").unwrap();
        assert_eq!(q.height_range("tx.height"), (Some(5), Some(5)));
        assert_eq!(q.index_keys(), vec!["tx.height=5".to_string()]);
        let q = Query::parse("message.action EXISTS").unwrap();
        assert!(q.matches(&ev(&[("message.action", "x")])));
        // AND inside a quoted value is not a separator
        let q = Query::parse("memo.text = 'A AND B'").unwrap();
        assert_eq!(q.conditions.len(), 1);
    }
}
