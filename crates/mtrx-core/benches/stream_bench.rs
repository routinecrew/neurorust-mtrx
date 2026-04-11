//! Stream publish/subscribe 성능 벤치마크.
//!
//! broadcast 채널의 send/recv 처리량과 페이로드 크기별 성능을 측정한다.

use bytes::Bytes;
use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion};
use mtrx_core::contracts::{CodecType, MediaUnit, StreamId, TrackInfo};
use mtrx_core::stream::Stream;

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

fn make_unit(payload_size: usize) -> MediaUnit {
    MediaUnit {
        pts: 0,
        dts: None,
        track_id: 0,
        codec: CodecType::H264,
        keyframe: true,
        payload: Bytes::from(vec![0u8; payload_size]),
    }
}

fn bench_publish(c: &mut Criterion) {
    let mut group = c.benchmark_group("stream_publish");

    for size in [64, 1024, 65536] {
        group.bench_with_input(
            BenchmarkId::new("payload_bytes", size),
            &size,
            |b, &size| {
                let stream = Stream::with_capacity(
                    StreamId("bench".to_string()),
                    test_tracks(),
                    4096,
                );
                // subscriber 1개 연결 (없으면 send가 즉시 드랍)
                let _rx = stream.subscribe();
                let unit = make_unit(size);

                b.iter(|| {
                    stream.publish(black_box(unit.clone()));
                });
            },
        );
    }

    group.finish();
}

fn bench_subscribe_recv(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("failed to build tokio runtime");

    let mut group = c.benchmark_group("stream_subscribe_recv");

    for size in [64, 1024, 65536] {
        group.bench_with_input(
            BenchmarkId::new("payload_bytes", size),
            &size,
            |b, &size| {
                let stream = Stream::with_capacity(
                    StreamId("bench".to_string()),
                    test_tracks(),
                    4096,
                );
                let mut rx = stream.subscribe();
                let unit = make_unit(size);

                b.iter(|| {
                    stream.publish(unit.clone());
                    rt.block_on(async {
                        let received = rx.recv().await.expect("recv failed");
                        black_box(received);
                    });
                });
            },
        );
    }

    group.finish();
}

criterion_group!(benches, bench_publish, bench_subscribe_recv);
criterion_main!(benches);
