//! SSE 增量解析器（P0-05）。
//!
//! 字节级缓冲：网络块可能把一个事件拆到多个 chunk、把多个事件合进一个 chunk，
//! 也可能把多字节 UTF-8 字符拦腰截断。这里只在事件边界（空行）成型后才做
//! UTF-8 解码与字段提取，杜绝跨块乱码。
//!
//! 兼容：LF / CRLF、`data:` / `data: ` / `data:x`、多行 data（\n 连接）、
//! 注释行（`:` 开头）、`[DONE]` 由调用方处理。

/// 已成型事件的 data 载荷列表（多行 data 已用 \n 连接）
#[derive(Default)]
pub struct SseDecoder {
    buf: Vec<u8>,
}

impl SseDecoder {
    pub fn new() -> SseDecoder {
        SseDecoder {
            buf: Vec::with_capacity(8192),
        }
    }

    /// 喂入一段网络字节，返回本次成型的事件 data 列表
    pub fn feed(&mut self, chunk: &[u8]) -> Vec<String> {
        self.buf.extend_from_slice(chunk);
        let mut events = Vec::new();
        while let Some(end) = find_event_end(&self.buf) {
            // 事件体不含边界空行的换行；end 指向空行换行符位置
            let block: Vec<u8> = self.buf.drain(..end).collect();
            // 跳过边界（\n\n 或 \r\n\r\n）
            skip_event_terminator(&mut self.buf);
            if let Some(data) = parse_event_data(&block) {
                events.push(data);
            }
        }
        events
    }

    /// 流结束冲刷：残留未带终止空行的尾事件按成型事件处理
    pub fn finish(&mut self) -> Vec<String> {
        if self.buf.is_empty() {
            return vec![];
        }
        let block = std::mem::take(&mut self.buf);
        parse_event_data(&block).into_iter().collect()
    }
}

/// 在 buf 中找事件终止（"\n\n" 或 "\r\n\r\n"），返回事件体长度（不含终止符）
/// pub(crate)：流式首事件 priming（stream.rs）复用同一字节级边界判定
pub(crate) fn find_event_end(buf: &[u8]) -> Option<usize> {
    let mut i = 0;
    while i < buf.len() {
        if buf[i] == b'\n' {
            if buf.get(i + 1) == Some(&b'\n') {
                return Some(i);
            }
        } else if buf[i] == b'\r'
            && buf.get(i + 1) == Some(&b'\n')
            && buf.get(i + 2) == Some(&b'\r')
            && buf.get(i + 3) == Some(&b'\n')
        {
            return Some(i);
        }
        i += 1;
    }
    None
}

/// 跳过事件终止符（\n\n 或 \r\n\r\n），残留半截终止符留给下次 feed
/// pub(crate)：priming 复用
pub(crate) fn skip_event_terminator(buf: &mut Vec<u8>) {
    if buf.starts_with(b"\r\n\r\n") {
        buf.drain(..4);
    } else if buf.starts_with(b"\n\n") {
        buf.drain(..2);
    }
}

/// 解析一个成型事件块的 data 字段（多行 data 用 \n 连接；无 data 字段返回 None）
/// pub(crate)：priming 与测试共用
pub(crate) fn parse_event_data(block: &[u8]) -> Option<String> {
    let text = String::from_utf8_lossy(block);
    let mut data_lines: Vec<String> = Vec::new();
    for line in text.split('\n') {
        let line = line.strip_suffix('\r').unwrap_or(line);
        if line.starts_with(':') {
            continue; // 注释行
        }
        let Some(rest) = line.strip_prefix("data:") else {
            continue;
        };
        // 规范：data: 后最多一个空格
        let value = rest.strip_prefix(' ').unwrap_or(rest);
        data_lines.push(value.to_string());
    }
    if data_lines.is_empty() {
        return None;
    }
    Some(data_lines.join("\n"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn joined(dec: &mut SseDecoder, chunks: &[&[u8]]) -> Vec<String> {
        let mut out = vec![];
        for c in chunks {
            out.extend(dec.feed(c));
        }
        out.extend(dec.finish());
        out
    }

    #[test]
    fn single_event_basic() {
        let mut d = SseDecoder::new();
        assert_eq!(joined(&mut d, &[b"data: {\"a\":1}\n\n"]), vec!["{\"a\":1}"]);
    }

    #[test]
    fn multi_events_in_one_chunk() {
        let mut d = SseDecoder::new();
        let got = joined(&mut d, &[b"data: a\n\ndata: b\n\ndata: c\n\n"]);
        assert_eq!(got, vec!["a", "b", "c"]);
    }

    #[test]
    fn event_split_across_chunks() {
        let mut d = SseDecoder::new();
        let got = joined(&mut d, &[b"data: he", b"llo\n", b"\ndata: w", b"orld\n\n"]);
        assert_eq!(got, vec!["hello", "world"]);
    }

    #[test]
    fn utf8_multibyte_across_chunks() {
        // 中文字符（3 字节）被网络块拦腰截断：成型后才解码，不得乱码
        let mut d = SseDecoder::new();
        let full = format!("data: {}\n\n", "你好世界");
        let bytes = full.as_bytes();
        let mid = 7; // "data: " + 你 的首字节：多字节字符被网络块拦腰截断
        let got = joined(&mut d, &[&bytes[..mid], &bytes[mid..]]);
        assert_eq!(got, vec!["你好世界"]);
    }

    #[test]
    fn utf8_split_inside_event_boundary_chunk() {
        // 事件终止符与多字节字符同块被切
        let mut d = SseDecoder::new();
        let s = "data: 中文\n\ndata: 测试\n\n";
        let b = s.as_bytes();
        let got = joined(&mut d, &[&b[..b.len() - 5], &b[b.len() - 5..]]);
        assert_eq!(got, vec!["中文", "测试"]);
    }

    #[test]
    fn crlf_line_endings() {
        let mut d = SseDecoder::new();
        let got = joined(&mut d, &[b"data: a\r\n\r\ndata: b\r\n\r\n"]);
        assert_eq!(got, vec!["a", "b"]);
    }

    #[test]
    fn crlf_terminator_split_across_chunks() {
        let mut d = SseDecoder::new();
        let got = joined(&mut d, &[b"data: a\r", b"\n\r", b"\ndata: b\r\n\r\n"]);
        assert_eq!(got, vec!["a", "b"]);
    }

    #[test]
    fn data_without_space_and_multiline_data() {
        let mut d = SseDecoder::new();
        let got = joined(&mut d, &[b"data:x\n\ndata: l1\ndata:l2\n\n"]);
        assert_eq!(
            got,
            vec!["x", "l1\nl2"],
            "data: 无空格兼容；多行 data 以 \\n 连接"
        );
    }

    #[test]
    fn comment_lines_ignored() {
        let mut d = SseDecoder::new();
        let got = joined(&mut d, &[b": keep-alive\n\n: ping\ndata: v\n\n"]);
        assert_eq!(got, vec!["v"]);
    }

    #[test]
    fn done_marker_passthrough() {
        // [DONE] 是普通 data 载荷，由调用方识别
        let mut d = SseDecoder::new();
        let got = joined(&mut d, &[b"data: [DONE]\n\n"]);
        assert_eq!(got, vec!["[DONE]"]);
    }

    #[test]
    fn trailing_event_without_terminator_flushed() {
        let mut d = SseDecoder::new();
        let got = joined(&mut d, &[b"data: tail\n"]);
        assert_eq!(got, vec!["tail"], "流结束冲刷尾事件");
    }

    #[test]
    fn non_utf8_lossy_does_not_panic() {
        let mut d = SseDecoder::new();
        let got = joined(&mut d, &[b"data: \xff\xfe\n\n"]);
        assert_eq!(got.len(), 1);
    }
}
