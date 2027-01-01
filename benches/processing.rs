mod common;

use common::{Input, Work, keyed, prefilled_input, zipf_bursts};
use criterion::{BatchSize, BenchmarkId, Criterion, SamplingMode, Throughput, criterion_group, criterion_main};
use std::time::Duration;
use tokio::runtime::Builder;

const WORKERS: usize = 4;

async fn single_threaded(mut input: Input, work: Work) {
    while let Some((key, value)) = input.recv().await {
        work.process(key, value).await.unwrap();
    }
}

fn processing(criterion: &mut Criterion) {
    let single = Builder::new_current_thread().enable_time().build().unwrap();
    let multi = Builder::new_multi_thread().worker_threads(WORKERS).enable_time().build().unwrap();

    for (work, items) in [(Work::Minimal, 50_000), (Work::Cpu, 8192), (Work::AsyncWait, 64)] {
        let mut group = criterion.benchmark_group(format!("{work:?}"));
        group.sampling_mode(SamplingMode::Flat);
        group.throughput(Throughput::Elements(items as u64));

        let round_robin = (0..64).cycle().take(items).collect();
        for (pattern, keys) in [("1", vec![0; items]), ("64", round_robin), ("zipf_bursts", zipf_bursts(items))] {
            let setup = || prefilled_input(&keys);
            group.bench_function(BenchmarkId::new("single_threaded", pattern), |b| {
                b.iter_batched(setup, |input| single.block_on(single_threaded(input, work)), BatchSize::PerIteration);
            });
            group.bench_function(BenchmarkId::new("keyed", pattern), |b| {
                b.iter_batched(setup, |input| multi.block_on(keyed(input, work, WORKERS, 64)), BatchSize::PerIteration);
            });
        }
        group.finish();
    }
}

criterion_group! {
    name = benches;
    config = Criterion::default().sample_size(20).warm_up_time(Duration::from_secs(1)).measurement_time(Duration::from_secs(3));
    targets = processing
}
criterion_main!(benches);
