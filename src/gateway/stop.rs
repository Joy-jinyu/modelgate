//! 网关侧的 `stop`：订阅端点不接受停止序列，由网关在流上截断并取消上游。

/// 跟踪已收到的文本，只放行不可能是停止序列开头的部分。
pub(super) struct StopScan {
    stops: Vec<String>,
    text: String,
    emitted: usize,
    hit: bool,
}

impl StopScan {
    pub fn new(stops: Vec<String>) -> Self {
        Self {
            stops,
            text: String::new(),
            emitted: 0,
            hit: false,
        }
    }

    pub fn hit(&self) -> bool {
        self.hit
    }

    /// 已放行的文本；命中停止序列后就是最终正文。
    pub fn emitted(&self) -> &str {
        &self.text[..self.emitted]
    }

    /// 吃进一段增量，返回现在可以发给客户端的文本。命中后不再放行任何内容。
    pub fn push(&mut self, delta: &str) -> String {
        if self.hit {
            return String::new();
        }
        if self.stops.is_empty() {
            return delta.to_owned();
        }
        self.text.push_str(delta);
        let start = self.emitted;
        let end = match first_stop(&self.text[start..], &self.stops) {
            Some(position) => {
                self.hit = true;
                start + position
            }
            None => self.text.len() - self.held_back(),
        };
        self.emitted = end;
        self.text[start..end].to_owned()
    }

    /// 文本末尾可能是某个停止序列开头的最长部分。
    fn held_back(&self) -> usize {
        let pending = &self.text[self.emitted..];
        self.stops
            .iter()
            .flat_map(|stop| {
                (1..stop.len())
                    .filter(|&length| stop.is_char_boundary(length))
                    .filter(|&length| pending.ends_with(&stop[..length]))
            })
            .max()
            .unwrap_or(0)
    }
}

/// 最先完整出现的停止序列的起点，与逐 token 生成时先命中的那个一致（与切块方式无关）。
pub(super) fn first_stop(text: &str, stops: &[String]) -> Option<usize> {
    stops
        .iter()
        .filter_map(|stop| {
            text.find(stop.as_str())
                .map(|start| (start + stop.len(), start))
        })
        .min()
        .map(|(_, start)| start)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scan(stops: &[&str], deltas: &[&str]) -> (Vec<String>, bool) {
        let mut scan = StopScan::new(stops.iter().map(|stop| stop.to_string()).collect());
        let emitted = deltas.iter().map(|delta| scan.push(delta)).collect();
        (emitted, scan.hit())
    }

    #[test]
    fn a_stop_split_across_deltas_is_held_back_then_cut() {
        assert_eq!(
            scan(&["END"], &["one E", "N", "D two"]),
            (vec!["one ".into(), String::new(), String::new()], true)
        );
    }

    #[test]
    fn a_false_start_is_released_once_it_cannot_match() {
        assert_eq!(
            scan(&["END"], &["one E", "Nx", " two"]),
            (vec!["one ".into(), "ENx".into(), " two".into()], false)
        );
    }

    #[test]
    fn the_earliest_of_several_stops_wins_and_nothing_follows() {
        let (emitted, hit) = scan(&["b", "a"], &["xxa yy b", "zz"]);
        assert_eq!(emitted, vec!["xx".to_string(), String::new()]);
        assert!(hit);
        assert_eq!(first_stop("xxa yy b", &["b".into(), "a".into()]), Some(2));
    }

    #[test]
    fn overlapping_stops_cut_where_the_first_one_completes_whatever_the_chunks() {
        let stops = ["abcd", "bc"];
        assert_eq!(scan(&stops, &["abc", "d"]).0[0], "a");
        assert_eq!(scan(&stops, &["abcd"]).0[0], "a");
        assert_eq!(first_stop("abcd", &["abcd".into(), "bc".into()]), Some(1));
    }

    #[test]
    fn multibyte_text_is_never_split() {
        assert_eq!(
            scan(&["。结束"], &["你好。", "结", "束了"]),
            (vec!["你好".into(), String::new(), String::new()], true)
        );
        assert_eq!(scan(&[], &["你好"]), (vec!["你好".into()], false));
    }
}
