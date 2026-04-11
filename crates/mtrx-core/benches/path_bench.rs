//! PathManager 경로 조회 성능 벤치마크.
//!
//! 정확한 이름 매칭, 정규식 패턴 매칭, 등록 경로 수에 따른 성능을 측정한다.

use std::collections::HashMap;

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion};
use mtrx_core::contracts::{CodecType, MtrxConfig, PathConfig, PathRegistry, TrackInfo};
use mtrx_core::path_manager::PathManager;

fn test_tracks() -> Vec<TrackInfo> {
    vec![TrackInfo {
        track_id: 0,
        codec: CodecType::H264,
        clock_rate: 90000,
        width: Some(1920),
        height: Some(1080),
        sample_rate: None,
        channels: None,
        extra_data: None,
    }]
}

fn default_path_config() -> PathConfig {
    PathConfig {
        source: Some("publisher".to_string()),
        fallback_source: None,
        record: None,
        agent: None,
        hooks: None,
        relay: None,
        live: None,
        global_live: None,
    }
}

fn build_config(count: usize) -> MtrxConfig {
    let mut paths = HashMap::new();
    for i in 0..count {
        paths.insert(format!("cam-{i:04}"), default_path_config());
    }
    MtrxConfig {
        paths,
        ..Default::default()
    }
}

fn build_config_with_regex(count: usize) -> MtrxConfig {
    let mut paths = HashMap::new();
    for i in 0..count {
        paths.insert(
            format!("~^stream-{i:04}-\\d+$"),
            default_path_config(),
        );
    }
    // fallback "all" pattern
    paths.insert("all".to_string(), default_path_config());
    MtrxConfig {
        paths,
        ..Default::default()
    }
}

fn bench_lookup_exact(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("failed to build tokio runtime");

    let mut group = c.benchmark_group("path_lookup_exact");

    for count in [10, 100, 1000] {
        let config = build_config(count);
        let manager = PathManager::from_config(&config);

        // Pre-publish so path is active
        let target = format!("cam-{:04}", count / 2);
        rt.block_on(async {
            manager
                .publish(&target, test_tracks())
                .await
                .expect("publish failed");
        });

        group.bench_with_input(
            BenchmarkId::new("registered_paths", count),
            &target,
            |b, target| {
                b.iter(|| {
                    rt.block_on(async {
                        let result = manager.subscribe(black_box(target)).await;
                        black_box(result).expect("subscribe failed");
                    });
                });
            },
        );
    }

    group.finish();
}

fn bench_lookup_regex(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("failed to build tokio runtime");

    let mut group = c.benchmark_group("path_lookup_regex");

    for count in [10, 100, 1000] {
        let config = build_config_with_regex(count);
        let manager = PathManager::from_config(&config);

        // Publish via "all" pattern match (dynamic creation)
        let target = "dynamic-path-xyz";
        rt.block_on(async {
            manager
                .publish(target, test_tracks())
                .await
                .expect("publish failed");
        });

        group.bench_with_input(
            BenchmarkId::new("regex_patterns", count),
            &count,
            |b, _| {
                b.iter(|| {
                    rt.block_on(async {
                        // Subscribe to already-created path (cache hit in paths HashMap)
                        let result = manager.subscribe(black_box(target)).await;
                        black_box(result).expect("subscribe failed");
                    });
                });
            },
        );
    }

    group.finish();
}

criterion_group!(benches, bench_lookup_exact, bench_lookup_regex);
criterion_main!(benches);
