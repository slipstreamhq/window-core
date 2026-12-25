use window_core::{
    MAX_SLIDING_WINDOWS_PER_ITEM, WatermarkStrategy, WindowAggregator, WindowAssigner,
    WindowBounds, WindowEngine, WindowEngineConfig, WindowEvent,
};

struct SumAgg;

impl WindowAggregator for SumAgg {
    type Item = (String, i64);
    type Key = String;
    type Acc = i64;
    type Out = i64;

    fn key_of(&self, item: &Self::Item) -> Self::Key {
        item.0.clone()
    }

    fn create_accumulator(&self) -> Self::Acc {
        0
    }

    fn add(&self, acc: &mut Self::Acc, item: &Self::Item) {
        *acc += item.1;
    }

    fn merge(&self, acc: &mut Self::Acc, other: Self::Acc) {
        *acc += other;
    }

    fn result(&self, _key: &Self::Key, _window: WindowBounds, acc: &Self::Acc) -> Self::Out {
        *acc
    }
}

#[test]
fn tumbling_allowed_lateness_and_side_output_rejection() {
    let cfg = WindowEngineConfig::new(WindowAssigner::Tumbling { size_ms: 100 })
        .with_watermark(WatermarkStrategy::BoundedOutOfOrderness {
            max_out_of_orderness_ms: 0,
        })
        .with_allowed_lateness_ms(50);
    let mut eng = WindowEngine::new(SumAgg, cfg);

    assert!(eng.ingest(&("a".into(), 10), Some(10)));
    assert!(eng.ingest(&("a".into(), 20), Some(50)));
    // Event at ts=100 advances watermark to 100 -> fires [0, 100) = 30.
    assert!(eng.ingest(&("a".into(), 5), Some(100)));

    let evs = eng.drain_events();
    let outputs: Vec<_> = evs
        .iter()
        .filter_map(|e| match e {
            WindowEvent::Output(o) => Some(o),
            WindowEvent::Watermark(_) => None,
        })
        .collect();
    assert_eq!(outputs.len(), 1);
    assert_eq!(outputs[0].window, WindowBounds::new(0, 100));
    assert_eq!(outputs[0].value, 30);
    assert!(!outputs[0].is_late_firing);

    // Late event within allowed_lateness (watermark=100 < 150) triggers late re-firing = 37.
    assert!(eng.ingest(&("a".into(), 7), Some(40)));
    let late = eng.drain_events();
    assert!(matches!(
        &late[..],
        [WindowEvent::Output(o)] if o.is_late_firing && o.value == 37
    ));

    // Advance watermark to 150 -> [0, 100) is GC'd; subsequent ts=30 event is rejected for side output.
    eng.advance_watermark(150, true);
    assert!(!eng.ingest(&("a".into(), 99), Some(30)));
    assert_eq!(eng.late_dropped(), 1);

    eng.flush_eof();
    let eof = eng.drain_events();
    assert!(eof.iter().any(|e| matches!(
        e,
        WindowEvent::Output(o) if o.window == WindowBounds::new(100, 200) && o.value == 5
    )));
    assert_eq!(eng.active_windows(), 0);
}

#[test]
fn session_window_merges_and_hostile_sliding_ratio_is_bounded() {
    // Hostile sliding ratio (size=1_000_000, slide=1) must be capped cleanly.
    let hostile = WindowAssigner::Sliding {
        size_ms: 1_000_000,
        slide_ms: 1,
    };
    let assigned = hostile.assign(500_000);
    assert_eq!(assigned.len(), MAX_SLIDING_WINDOWS_PER_ITEM);

    // Session windows merge bridging events across gaps.
    let cfg = WindowEngineConfig::new(WindowAssigner::Session { gap_ms: 50 })
        .with_watermark(WatermarkStrategy::UpstreamOnly);
    let mut eng = WindowEngine::new(SumAgg, cfg);
    assert!(eng.ingest(&("u1".into(), 1), Some(10))); // [10, 60)
    assert!(eng.ingest(&("u1".into(), 2), Some(80))); // [80, 130)
    assert_eq!(eng.active_windows(), 2);
    // Bridge event at ts=55 -> [55, 105) touches/overlaps BOTH and coalesces into [10, 130)!
    assert!(eng.ingest(&("u1".into(), 3), Some(55)));
    assert_eq!(eng.active_windows(), 1);

    eng.advance_watermark(130, true);
    let evs = eng.drain_events();
    assert!(matches!(
        &evs[..],
        [
            WindowEvent::Output(o),
            WindowEvent::Watermark(130)
        ] if o.window == WindowBounds::new(10, 130) && o.value == 6 && !o.is_late_firing
    ));
    assert_eq!(eng.active_windows(), 0);
}
