//! What a client has learned about how fast a source delivers.
//!
//! A client times every fetch it makes. For each source it fits a straight
//! line through those timings:
//!
//! ```text
//! delivery time = latency + (bytes asked of the source) / rate
//! ```
//!
//! where "bytes asked of the source" is everything the client had on order
//! from that source at the moment it sent the request, including the new
//! blob. The intercept is what a request costs however small it is (the
//! round trip); the slope is what each further byte costs (the link, and
//! whoever else is using it). Recent fetches count for more than old ones.
//!
//! No clock, no I/O, no randomness: a model is a pure function of the
//! observations fed to it, in order.

/// Weight an observation keeps each time a newer one arrives.
const KEEP: f64 = 0.85;

/// Orders of fewer kilobytes than this, on average, say nothing about a rate.
const LEAST_KILOBYTES: f64 = 1.0;

/// Delivery time as a function of bytes on order, for one source.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Speed {
    // Exponentially weighted sums for a least-squares line through
    // (w = kilobytes on order, t = milliseconds until delivery).
    n: f64,
    sw: f64,
    st: f64,
    sww: f64,
    swt: f64,
}

impl Speed {
    /// A source nothing is known about.
    pub fn new() -> Speed {
        Speed::default()
    }

    /// Has anything been observed?
    pub fn known(&self) -> bool {
        self.n > 0.0
    }

    /// Record that a request sent with `bytes_on_order` bytes outstanding
    /// (including its own) was answered after `micros` microseconds. A
    /// refusal or "not found" is an observation with zero bytes: it shows
    /// the round trip alone.
    pub fn observe(&mut self, bytes_on_order: u64, micros: u64) {
        let w = bytes_on_order as f64 / 1e3;
        let t = micros as f64 / 1e3;
        self.n = self.n * KEEP + 1.0;
        self.sw = self.sw * KEEP + w;
        self.st = self.st * KEEP + t;
        self.sww = self.sww * KEEP + w * w;
        self.swt = self.swt * KEEP + w * t;
    }

    /// The fitted line as (latency in ms, ms per kilobyte), both >= 0.
    /// `None` if nothing has been observed.
    fn line(&self) -> Option<(f64, f64)> {
        if !self.known() {
            return None;
        }
        let mean_w = self.sw / self.n;
        let mean_t = self.st / self.n;
        // Weighted variance of w, and covariance of w and t.
        let var = self.sww / self.n - mean_w * mean_w;
        let cov = self.swt / self.n - mean_w * mean_t;
        // Too little spread in w to tell latency from rate (one observation,
        // or many of the same size): split the time evenly between the two,
        // unless there was next to nothing on order. That is latency.
        if var <= 1e-6 * (1.0 + mean_w * mean_w) {
            if mean_w < LEAST_KILOBYTES {
                return Some((mean_t, 0.0));
            }
            return Some((mean_t / 2.0, mean_t / 2.0 / mean_w));
        }
        let slope = cov / var;
        let latency = mean_t - slope * mean_w;
        if slope < 0.0 {
            // Bigger orders came back sooner: noise. All latency.
            return Some((mean_t, 0.0));
        }
        if latency < 0.0 {
            // All rate: a line through the origin.
            return Some((0.0, if self.sww > 0.0 { self.swt / self.sww } else { 0.0 }));
        }
        Some((latency, slope))
    }

    /// Expected microseconds until a request is answered if it is sent with
    /// `bytes_on_order` bytes outstanding (including its own). `None` if
    /// nothing has been observed.
    pub fn predict(&self, bytes_on_order: u64) -> Option<u64> {
        let (latency, per_kb) = self.line()?;
        let ms = latency + per_kb * (bytes_on_order as f64 / 1e3);
        Some((ms.max(0.0) * 1e3) as u64)
    }
}

/// A smoothed average of a quantity that is observed now and then.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Smoothed {
    value: f64,
    seen: bool,
}

impl Smoothed {
    /// An average that starts at `prior` until something is observed.
    pub fn starting_at(prior: f64) -> Smoothed {
        Smoothed { value: prior, seen: false }
    }

    /// Move the average a fraction `weight` of the way toward `x`. The first
    /// observation replaces the prior outright.
    pub fn observe(&mut self, x: f64, weight: f64) {
        if self.seen {
            self.value += weight * (x - self.value);
        } else {
            self.value = x;
            self.seen = true;
        }
    }

    /// Like [`Smoothed::observe`], but the prior is not thrown away: the
    /// first observation is blended in like any other.
    pub fn nudge(&mut self, x: f64, weight: f64) {
        self.value += weight * (x - self.value);
        self.seen = true;
    }

    /// The current average.
    pub fn get(&self) -> f64 {
        self.value
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_source_predicts_nothing() {
        let s = Speed::new();
        assert!(!s.known());
        assert_eq!(s.predict(100_000), None);
    }

    #[test]
    fn recovers_latency_and_rate_from_clean_timings() {
        // 50 ms latency, 80 ms per megabyte (a 100 Mbit/s link).
        let truth = |bytes: u64| 50_000 + bytes * 80 / 1000;
        let mut s = Speed::new();
        for bytes in [100_000u64, 200_000, 600_000, 50_000, 300_000, 120_000] {
            s.observe(bytes, truth(bytes));
        }
        for bytes in [10_000u64, 100_000, 1_000_000] {
            let got = s.predict(bytes).unwrap() as i64;
            let want = truth(bytes) as i64;
            assert!((got - want).abs() <= 50, "{bytes}: {got} vs {want}");
        }
    }

    #[test]
    fn one_observation_is_split_between_latency_and_rate() {
        let mut s = Speed::new();
        s.observe(100_000, 60_000);
        assert_eq!(s.predict(100_000), Some(60_000));
        assert_eq!(s.predict(200_000), Some(90_000)); // 30 ms latency + 2 x 30 ms
        assert_eq!(s.predict(0), Some(30_000));
    }

    #[test]
    fn a_refusal_shows_the_round_trip() {
        let mut s = Speed::new();
        s.observe(0, 40_000);
        assert_eq!(s.predict(0), Some(40_000));
        assert_eq!(s.predict(500_000), Some(40_000)); // nothing known about rate yet
        s.observe(100_000, 48_000);
        // 40 ms latency, 8 ms per 100 kB
        let p = s.predict(200_000).unwrap() as i64;
        assert!((p - 56_000).abs() <= 50, "{p}");
    }

    #[test]
    fn a_long_row_of_refusals_does_not_make_a_source_look_slow() {
        let mut s = Speed::new();
        s.observe(100_000, 48_000);
        for refusals in 1..2_000 {
            s.observe(0, 40_000);
            let p = s.predict(1_000_000).unwrap();
            assert!(p <= 200_000, "after {refusals} refusals: {p}");
        }
    }

    #[test]
    fn never_predicts_below_zero_and_never_a_negative_rate() {
        let mut s = Speed::new();
        // bigger orders came back sooner
        s.observe(100_000, 90_000);
        s.observe(400_000, 30_000);
        let small = s.predict(10_000).unwrap();
        let big = s.predict(2_000_000).unwrap();
        assert_eq!(small, big, "noise must not turn into a negative rate");
        // time proportional to bytes, with a little noise pulling latency below zero
        let mut s = Speed::new();
        s.observe(100_000, 39_000);
        s.observe(400_000, 161_000);
        assert!(s.predict(0).unwrap() < 1_000);
        assert!(s.predict(200_000).unwrap() > 70_000);
    }

    #[test]
    fn recent_fetches_outweigh_old_ones() {
        let mut s = Speed::new();
        for bytes in [100_000u64, 300_000, 200_000, 150_000] {
            s.observe(bytes, 20_000 + bytes / 10); // fast
        }
        let before = s.predict(200_000).unwrap();
        for _ in 0..12 {
            for bytes in [100_000u64, 300_000] {
                s.observe(bytes, 200_000 + bytes); // now slow
            }
        }
        let after = s.predict(200_000).unwrap();
        assert!(before < 50_000, "{before}");
        assert!(after > 350_000, "{after}");
    }

    #[test]
    fn smoothed_average() {
        let mut a = Smoothed::starting_at(1.0);
        assert_eq!(a.get(), 1.0);
        a.nudge(0.0, 0.25);
        assert_eq!(a.get(), 0.75);
        let mut b = Smoothed::starting_at(0.0);
        b.observe(40.0, 0.25);
        assert_eq!(b.get(), 40.0); // first observation replaces the prior
        b.observe(80.0, 0.25);
        assert_eq!(b.get(), 50.0);
    }
}
