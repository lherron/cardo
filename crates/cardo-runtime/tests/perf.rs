use cardo_runtime::{
    ingest::{Bindings, Settled},
    perf,
};
use serde_json::json;
use std::time::Duration;

#[test]
fn thread_cpu_distinguishes_sleep_from_work_and_wall_only_stays_additive() {
    perf::span("test.sleep", || {
        std::thread::sleep(Duration::from_millis(40))
    });
    perf::span("test.busy", || {
        let start = std::time::Instant::now();
        while start.elapsed() < Duration::from_millis(40) {
            std::hint::black_box((0..1000).sum::<u64>());
        }
    });
    perf::record("test.wall_only", Duration::from_micros(13));
    let snapshot = perf::snapshot();
    let sleep = &snapshot["spans"]["test.sleep"];
    let busy = &snapshot["spans"]["test.busy"];
    assert_eq!(sleep["count"], 1);
    assert!(sleep["total_us"].as_u64().unwrap() >= 40_000);
    assert!(busy["cpu_total_us"].as_u64().unwrap() > sleep["cpu_total_us"].as_u64().unwrap());
    assert!(busy["cpu_max_us"].as_u64().unwrap() <= busy["cpu_total_us"].as_u64().unwrap());
    assert_eq!(snapshot["spans"]["test.wall_only"]["total_us"], 13);
    assert!(
        snapshot["spans"]["test.wall_only"]
            .get("cpu_total_us")
            .is_none()
    );
}

#[test]
fn status_sizes_compact_cursor_only_on_read_and_reports_run_cost() {
    let mut bindings = Bindings::default();
    let key = ("doc".into(), "feed".into());
    bindings.attach(
        key.clone(),
        "feed.read".into(),
        json!({}),
        Duration::from_secs(60),
        None,
        false,
    );
    bindings.start(&key, 0, false).unwrap();
    std::thread::sleep(Duration::from_millis(5));
    bindings.run_cpu(&key, Some(Duration::from_micros(3500)));
    bindings.settle(&key, Settled::Unchanged);
    let cursor = json!({"position": "é"});
    let status = bindings
        .status(&key, None, Some((&cursor, 7)), Duration::from_secs(10))
        .unwrap();
    assert_eq!(status["cursor"], cursor);
    assert_eq!(status["cursor_revision"], 7);
    assert_eq!(
        status["cursor_bytes"],
        serde_json::to_vec(&cursor).unwrap().len()
    );
    assert!(status["last_run"]["duration_ms"].as_f64().unwrap() >= 5.0);
    assert_eq!(status["last_run"]["cpu_ms"], 3.5);
    assert!(bindings.status(&key, None, None, Duration::ZERO).unwrap()["cursor_bytes"].is_null());
}

#[test]
fn slow_runs_are_structured_rate_limited_and_sink_can_read_meter() {
    use std::sync::{Arc, Mutex};
    let lines = Arc::new(Mutex::new(Vec::new()));
    let captured = lines.clone();
    perf::configure_slow_runs(
        Duration::from_millis(250),
        Duration::from_millis(100),
        Some(Arc::new(move |line| {
            let _ = perf::snapshot(); // callbacks run outside the meter lock
            captured.lock().unwrap().push(line);
        })),
    );
    let sample = perf::Measurement {
        wall: Duration::from_millis(300),
        cpu: Some(Duration::from_millis(2)),
    };
    for _ in 0..3 {
        perf::record_measurement("ingest.test.run", sample);
        perf::warn_run("ingest.test.run", "doc", "test", sample, "unchanged", 0);
    }
    let lines = lines.lock().unwrap();
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0]["level"], "warn");
    assert_eq!(lines[0]["event"], "ingest.slow_run");
    assert_eq!(lines[0]["data"]["wall_ms"], 300.0);
    assert_eq!(lines[0]["data"]["cpu_ms"], 2.0);
    assert_eq!(lines[0]["data"]["binding"], "test");
    assert_eq!(lines[0]["data"]["suppressed"], 0);
    assert_eq!(perf::snapshot()["spans"]["ingest.test.run"]["count"], 3);
}
