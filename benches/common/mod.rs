use rand_chacha::{ChaCha8Rng, rand_core::SeedableRng};
use rand_distr::{Distribution, Geometric, Zipf};
use std::{convert::Infallible, hint::black_box, time::Duration};
use tokio::{sync::mpsc, time::sleep};
use tokio_keyed_executor::KeyedExecutor;

#[derive(Clone, Copy, Debug)]
pub enum Work {
    Minimal,
    Cpu,
    AsyncWait,
}

impl Work {
    pub async fn process(self, key: usize, value: u64) -> Result<(), Infallible> {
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

pub type Input = mpsc::Receiver<(usize, u64)>;

pub async fn keyed(input: Input, work: Work, workers: usize, max_in_flight: usize) {
    let mut handle = KeyedExecutor::new(input).num_workers(workers).max_in_flight(max_in_flight).spawn(move |&key, value| work.process(key, value));
    handle.join().await.unwrap().unwrap();
}

pub fn zipf_bursts(items: usize) -> Vec<usize> {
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

pub fn prefilled_input(keys: &[usize]) -> Input {
    let (sender, input) = mpsc::channel(keys.len());
    for (i, &key) in keys.iter().enumerate() {
        sender.try_send((key, i as u64)).unwrap();
    }
    input
}
