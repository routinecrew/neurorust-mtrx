//! RuleEngine 파싱 및 평가 성능 벤치마크.
//!
//! 단순/복합 조건 파싱과 감지 결과 수에 따른 평가 성능을 측정한다.

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion};
use mtrx_agent::contracts::{ActionType, BoundingBox, Detection, RuleConfig};
use mtrx_agent::rule_engine::{EvalContext, RuleEngine};

fn make_detection(label: &str, confidence: f32, zone: Option<&str>) -> Detection {
    Detection {
        label: label.to_string(),
        confidence,
        bbox: BoundingBox {
            x: 0.2,
            y: 0.3,
            width: 0.15,
            height: 0.4,
        },
        zone: zone.map(|s| s.to_string()),
    }
}

fn bench_parse(c: &mut Criterion) {
    let mut group = c.benchmark_group("rule_engine_parse");

    group.bench_function("simple", |b| {
        let configs = vec![RuleConfig {
            condition: "label == 'person'".to_string(),
            action: ActionType::Log,
            cooldown_sec: None,
        }];
        b.iter(|| {
            let engine = RuleEngine::new(black_box(&configs));
            black_box(engine).expect("parse failed");
        });
    });

    group.bench_function("complex_and_or", |b| {
        let configs = vec![RuleConfig {
            condition: "(label == 'fire' || label == 'smoke') && confidence > 0.7 && zone == 'entrance'".to_string(),
            action: ActionType::Log,
            cooldown_sec: None,
        }];
        b.iter(|| {
            let engine = RuleEngine::new(black_box(&configs));
            black_box(engine).expect("parse failed");
        });
    });

    group.bench_function("multiple_rules_5", |b| {
        let configs: Vec<RuleConfig> = (0..5)
            .map(|i| RuleConfig {
                condition: format!("label == 'obj{i}' && confidence > 0.{i}"),
                action: ActionType::Log,
                cooldown_sec: None,
            })
            .collect();
        b.iter(|| {
            let engine = RuleEngine::new(black_box(&configs));
            black_box(engine).expect("parse failed");
        });
    });

    group.finish();
}

fn bench_evaluate(c: &mut Criterion) {
    let mut group = c.benchmark_group("rule_engine_evaluate");

    let rules = vec![
        RuleConfig {
            condition: "label == 'person' && confidence > 0.5".to_string(),
            action: ActionType::Log,
            cooldown_sec: None,
        },
        RuleConfig {
            condition: "label == 'fire' && confidence > 0.8".to_string(),
            action: ActionType::RecordStart,
            cooldown_sec: None,
        },
        RuleConfig {
            condition: "count > 3".to_string(),
            action: ActionType::Log,
            cooldown_sec: None,
        },
    ];

    for count in [1, 10, 100] {
        group.bench_with_input(
            BenchmarkId::new("detections", count),
            &count,
            |b, &count| {
                let mut engine = RuleEngine::new(&rules).expect("parse failed");
                let detections: Vec<Detection> = (0..count)
                    .map(|i| {
                        let label = if i % 3 == 0 { "person" } else { "car" };
                        let conf = 0.5 + (i as f32 % 5.0) * 0.1;
                        make_detection(label, conf, Some("entrance"))
                    })
                    .collect();

                b.iter(|| {
                    let ctx = EvalContext {
                        detections: black_box(&detections),
                        no_detection_elapsed_sec: 0.0,
                    };
                    let actions = engine.evaluate(&ctx);
                    black_box(actions);
                });
            },
        );
    }

    group.finish();
}

criterion_group!(benches, bench_parse, bench_evaluate);
criterion_main!(benches);
