use hdrhistogram::Histogram;
use std::sync::{Arc, Mutex};

#[derive(Clone)]
pub struct LatencyMetrics {
    inner: Arc<Mutex<Histogram<u64>>>,
}

impl LatencyMetrics {
    pub fn new() -> Self {
        let hist = Histogram::<u64>::new_with_bounds(1, 10_000_000, 2).unwrap();
        Self {
            inner: Arc::new(Mutex::new(hist)),
        }
    }

    pub fn record(&self, latency_micros: u64) {
        let mut hist = self.inner.lock().unwrap();
        let _ = hist.record(latency_micros);
    }

    pub fn print_stats(&self) {
        let hist = self.inner.lock().unwrap();
        println!("--- Latency stats (µs) ---");
        println!("P50:  {} µs", hist.value_at_quantile(0.50));
        println!("P90:  {} µs", hist.value_at_quantile(0.90));
        println!("P99:  {} µs", hist.value_at_quantile(0.99));
        println!("Max:  {} µs", hist.max());
        println!("Count: {}", hist.len());
        println!("--------------------------");
    }
}
