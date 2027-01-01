use criterion::{BatchSize, BenchmarkId, Criterion, SamplingMode, Throughput, criterion_group, criterion_main};
use rand_chacha::{ChaCha8Rng, rand_core::SeedableRng};
use rand_distr::{Distribution, Geometric, Zipf};
use std::{convert::Infallible, hint::black_box, time::Duration};
use tokio::{runtime::Builder, sync::mpsc, time::sleep};
use tokio_keyed_executor::KeyedExecutor;

const WORKERS: usize = 4;

#[derive(Clone, Copy, Debug)]
enum Work {
    Minimal,
    Cpu,
    AsyncWait,
}

impl Work {
    async fn process(self, key: usize, value: u64) -> Result<(), Infallible> {
        let mut result = value.wrapping_add(key as u64);
        match self {
            Self::Minimal => {}
            Self::Cpu => {
                for _ in 0..4096 {
                    result = result.rotate_left(7).wrapping_mul(0x9e37_79b9_7f4a_7c15);
                }
            }
            Self::AsyncWait => sleep(Duration::from_millis(1)).await,
        }
        black_box(result);
        Ok(())
    }
}

type Input = mpsc::Receiver<(usize, u64)>;

async fn single_threaded(mut input: Input, work: Work) {
    while let Some((key, value)) = input.recv().await {
        work.process(key, value).await.unwrap();
    }
}

async fn keyed(input: Input, work: Work) {
    let mut handle = KeyedExecutor::new(input).num_workers(WORKERS).max_in_flight(64).spawn(move |&key, value| work.process(key, value));
    handle.join().await.unwrap().unwrap();
}

fn zipf_bursts(items: usize) -> Vec<usize> {
    let mut rng = ChaCha8Rng::seed_from_u64(42);
    let ranks = Zipf::new(64.0, 1.1).unwrap();
    let repeats = Geometric::new(0.25).unwrap();
    let mut keys = Vec::with_capacity(items);
    while keys.len() < items {
        let key = ranks.sample(&mut rng) as usize - 1;
        // Geometric counts the repeats after the first item in a burst.
        let length = 1 + repeats.sample(&mut rng) as usize;
        keys.resize((keys.len() + length).min(items), key);
    }
    keys
}

fn prefilled_input(keys: &[usize]) -> Input {
    let (sender, input) = mpsc::channel(keys.len());
    for (i, &key) in keys.iter().enumerate() {
        sender.try_send((key, i as u64)).unwrap();
    }
    input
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
                b.iter_batched(setup, |input| multi.block_on(keyed(input, work)), BatchSize::PerIteration);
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
