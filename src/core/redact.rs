use crate::core::config::LogRedactionConfig;

const REDACTED: &str = "[REDACTED]";

const SENSITIVE_KEYS: &[&str] = &[
    "password",
    "passwd",
    "secret",
    "token",
    "api_key",
    "apikey",
    "access_token",
    "refresh_token",
    "authorization",
];

/// Redacts common credential shapes and configured literal secrets from log
/// lines before they are stored or emitted.
#[derive(Debug, Clone)]
pub struct Redactor {
    enabled: bool,
    patterns: Vec<String>,
}

impl Default for Redactor {
    fn default() -> Self {
        Self {
            enabled: true,
            patterns: Vec::new(),
        }
    }
}

impl Redactor {
    pub fn new(enabled: bool, patterns: Vec<String>) -> Self {
        Self {
            enabled,
            patterns: patterns
                .into_iter()
                .filter(|pattern| !pattern.is_empty())
                .collect(),
        }
    }

    /// Builds a redactor from plugin configuration. Missing configuration
    /// keeps the secure default (enabled, no extra literal patterns).
    pub fn from_config(config: Option<&LogRedactionConfig>) -> Self {
        match config {
            Some(config) => Self::new(config.is_enabled(), config.patterns.clone()),
            None => Self::default(),
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    pub fn redact(&self, line: &str) -> String {
        if !self.enabled {
            return line.to_string();
        }

        let mut redacted = line.to_string();
        for pattern in &self.patterns {
            if !pattern.is_empty() {
                redacted = redacted.replace(pattern, REDACTED);
            }
        }
        redact_sensitive_assignments(&redacted)
    }
}

fn redact_sensitive_assignments(line: &str) -> String {
    let lowercase = line.to_ascii_lowercase();
    let bytes = line.as_bytes();
    let mut output = String::with_capacity(line.len());
    let mut copied = 0;
    let mut cursor = 0;

    while let Some((index, key)) = next_sensitive_key(&lowercase, cursor) {
        let mut position = index + key.len();
        if bytes.get(position) == Some(&b'"') {
            position += 1;
        }
        while matches!(bytes.get(position), Some(b' ' | b'\t')) {
            position += 1;
        }
        if !matches!(bytes.get(position), Some(b'=' | b':')) {
            cursor = index + key.len();
            continue;
        }
        position += 1;
        while matches!(bytes.get(position), Some(b' ' | b'\t')) {
            position += 1;
        }

        let mut value_start = position;
        if key == "authorization" && lowercase[value_start..].starts_with("bearer ") {
            value_start += "bearer ".len();
        }
        if bytes.get(value_start) == Some(&b'"') {
            value_start += 1;
        }
        let value_end = value_end(line, value_start);
        if value_end <= value_start {
            cursor = index + key.len();
            continue;
        }

        output.push_str(&line[copied..value_start]);
        output.push_str(REDACTED);
        copied = value_end;
        cursor = value_end;
    }

    output.push_str(&line[copied..]);
    output
}

fn next_sensitive_key(line: &str, from: usize) -> Option<(usize, &'static str)> {
    let mut best: Option<(usize, &'static str)> = None;
    for key in SENSITIVE_KEYS {
        let mut search = from;
        while let Some(relative) = line[search..].find(key) {
            let index = search + relative;
            if is_key_boundary(line.as_bytes(), index) {
                if best.is_none_or(|(best_index, _)| index < best_index) {
                    best = Some((index, key));
                }
                break;
            }
            search = index + 1;
        }
    }
    best
}

fn is_key_boundary(bytes: &[u8], index: usize) -> bool {
    index == 0
        || !matches!(
            bytes[index - 1],
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'_'
        )
}

fn value_end(line: &str, start: usize) -> usize {
    let bytes = line.as_bytes();
    let mut index = start;
    while let Some(byte) = bytes.get(index) {
        if matches!(
            byte,
            b' ' | b'\t' | b'\r' | b'\n' | b',' | b';' | b'"' | b'\'' | b'}' | b']' | b')'
        ) {
            break;
        }
        index += 1;
    }
    index
}
