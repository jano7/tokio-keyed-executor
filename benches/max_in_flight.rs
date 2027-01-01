mod common;

use common::{Work, keyed, prefilled_input, zipf_bursts};
use criterion::{BatchSize, BenchmarkId, Criterion, SamplingMode, Throughput, criterion_group, criterion_main};
use std::time::Duration;
use tokio::runtime::Builder;

fn max_in_flight(criterion: &mut Criterion) {
    let runtime = Builder::new_multi_thread().enable_time().build().unwrap();
    let workers = runtime.metrics().num_workers();
    if workers < 2 {
        eprintln!("Skipping max_in_flight sweep: KeyedExecutor requires at least two workers");
        return;
    }

    // Keep the original workloads and check a longer async sequence for end-of-input effects.
    for (work, items) in [(Work::Minimal, 50_000), (Work::Cpu, 8192), (Work::AsyncWait, 64), (Work::AsyncWait, 512)] {
        let keys = zipf_bursts(items);
        let mut group = criterion.benchmark_group(format!("max_in_flight/{workers}_workers/{work:?}_{items}"));
        group.sampling_mode(SamplingMode::Flat);
        group.throughput(Throughput::Elements(items as u64));

        for factor in [1, 2, 3, 4, 5, 6, 7, 8, 10, 12, 16, 32, 64] {
            let limit = workers * factor;
            group.bench_function(BenchmarkId::from_parameter(limit), |b| {
                b.iter_batched(|| prefilled_input(&keys), |input| runtime.block_on(keyed(input, work, workers, limit)), BatchSize::PerIteration);
            });
            if limit >= items {
                break;
            }
        }
        group.finish();
    }
}

criterion_group! {
    name = benches;
    config = Criterion::default().sample_size(10).warm_up_time(Duration::from_secs(1)).measurement_time(Duration::from_secs(3));
    targets = max_in_flight
}
criterion_main!(benches);
