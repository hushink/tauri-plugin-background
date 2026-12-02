use tauri_plugin_background::{LogBuffer, LogStream, ServiceId, ServiceLog};

fn log(id: &ServiceId, line: &str, timestamp: u64) -> ServiceLog {
    ServiceLog {
        id: id.clone(),
        stream: LogStream::Stdout,
        line: line.into(),
        timestamp,
    }
}

#[test]
fn timestamp_cursor_pagination_does_not_skip_same_millisecond_lines() {
    let buffer = LogBuffer::new(1_000);
    let id = ServiceId::new("svc");
    for index in 0..300 {
        buffer.record(log(&id, &format!("line-{index}"), 10));
    }

    let mut cursor = 0;
    let mut lines = Vec::new();
    loop {
        let page = buffer.get_since(&id, cursor, Some(100));
        let Some(last) = page.last() else {
            break;
        };
        cursor = last.timestamp;
        lines.extend(page.into_iter().map(|entry| entry.line));
    }

    assert_eq!(lines.len(), 300);
    assert_eq!(lines[0], "line-0");
    assert_eq!(lines[299], "line-299");
}

#[test]
fn timestamps_never_regress_within_one_service() {
    let buffer = LogBuffer::new(10);
    let id = ServiceId::new("svc");
    let other = ServiceId::new("other");

    buffer.record(log(&id, "first", 1_000));
    buffer.record(log(&id, "second", 5));
    buffer.record(log(&other, "independent", 5));

    let entries = buffer.get(&id, None);
    assert_eq!(entries.len(), 2);
    assert!(
        entries[1].timestamp > entries[0].timestamp,
        "timestamps must stay ordered for cursor pagination: {:?}",
        entries
            .iter()
            .map(|entry| entry.timestamp)
            .collect::<Vec<_>>()
    );

    // A different service keeps its own monotonic sequence.
    let other_entries = buffer.get(&other, None);
    assert_eq!(other_entries.len(), 1);
    assert_eq!(other_entries[0].timestamp, 5);
}

#[test]
fn a_zero_timestamp_first_line_is_retrievable_from_cursor_zero() {
    let buffer = LogBuffer::new(10);
    let id = ServiceId::new("svc");

    buffer.record(log(&id, "zero", 0));

    let entries = buffer.get_since(&id, 0, None);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].line, "zero");
    assert!(entries[0].timestamp > 0);
}

#[test]
fn record_returns_the_timestamp_that_was_stored() {
    let buffer = LogBuffer::new(10);
    let id = ServiceId::new("svc");

    let first = buffer.record(log(&id, "first", 100));
    let second = buffer.record(log(&id, "second", 100));

    assert_eq!(first, 100);
    assert_eq!(second, 101);
    assert_eq!(buffer.get(&id, None)[1].timestamp, 101);
}
