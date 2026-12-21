// Stage 2 of 3 — score.
//
// Turns a cleaned reading into a risk score. Two pieces of real numerical
// work: a great-circle distance from the reading's zone to each of the site's
// gateway anchors, and a Fourier calibration series that corrects the raw
// value for the sensor's known nonlinearity before it is scored.
//
// Stateless: the anchors and the calibration coefficients are compile-time
// constants, and nothing carries between events. Two replicas scoring the
// same event produce bit-identical output.
//
// HARMONICS is the cost knob — a calibration series is genuinely evaluated
// term by term, so a longer series is more accurate rather than merely
// slower. It is also the dial we turn to land in the target ~10 us/event.

use epico_sdk::stage;

/// Site gateway anchors (lat, lon, degrees). Distance to the nearest anchor
/// feeds the attenuation term below.
const ANCHORS: &[(f64, f64)] = &[
    (45.4642,  9.1900),   // gw-1
    (45.0703,  7.6869),   // gw-2
    (44.4056,  8.9463),   // gw-3
    (45.4384, 10.9916),   // gw-4
];

/// Zone centroids, indexed by the dense zone id `validate` produced.
const ZONES: &[(f64, f64)] = &[
    (45.4700,  9.1800),
    (45.0800,  7.6900),
    (44.4100,  8.9500),
    (45.4400, 11.0000),
];

const EARTH_R_KM: f64 = 6371.0088;

/// Terms of the calibration series. Each term is one sin/cos pair plus a
/// multiply-add; the series converges, so the tail terms are small but real.
const HARMONICS: usize = 56;

/// Per-sensor-type calibration coefficients (a0, amplitude, phase, decay).
fn calib_coeffs(sensor_type: &str) -> (f64, f64, f64, f64) {
    match sensor_type {
        "temperature" => (0.9950, 0.0180, 0.31, 0.72),
        "vibration"   => (1.0120, 0.0440, 1.07, 0.63),
        "pressure"    => (0.9987, 0.0090, 2.20, 0.81),
        "humidity"    => (1.0050, 0.0260, 0.88, 0.69),
        "current"     => (0.9930, 0.0330, 1.74, 0.66),
        _             => (1.0000, 0.0200, 0.00, 0.70),
    }
}

/// Great-circle distance in km between two (lat, lon) points in degrees.
fn haversine(a: (f64, f64), b: (f64, f64)) -> f64 {
    let (lat1, lon1) = (a.0.to_radians(), a.1.to_radians());
    let (lat2, lon2) = (b.0.to_radians(), b.1.to_radians());
    let dlat = lat2 - lat1;
    let dlon = lon2 - lon1;
    let h = (dlat * 0.5).sin().powi(2)
        + lat1.cos() * lat2.cos() * (dlon * 0.5).sin().powi(2);
    2.0 * EARTH_R_KM * h.sqrt().asin()
}

/// Evaluate the calibration series at `x`. A truncated Fourier correction:
/// each harmonic contributes a decaying sin/cos pair, so the partial sums
/// converge on the sensor's measured response curve.
fn calibrate(x: f64, sensor_type: &str) -> f64 {
    let (a0, amp, phase, decay) = calib_coeffs(sensor_type);
    let mut gain = a0;
    let mut w = 1.0_f64;
    let mut d = 1.0_f64;
    for k in 1..=HARMONICS {
        w += 1.0;
        d *= decay;
        let theta = w * x * 0.017_453_292_5 + phase * k as f64;
        gain += amp * d * (theta.sin() + 0.5 * (theta * 0.5).cos());
    }
    x * gain
}

stage! {
    fn score(ev: Clean) -> Scored {
        let zone_pt = ZONES[(ev.zone as usize) % ZONES.len()];

        // Distance to the nearest gateway. All anchors are evaluated — with
        // four of them a linear scan beats any spatial index.
        let mut nearest_km = f64::MAX;
        for anchor in ANCHORS {
            let d = haversine(zone_pt, *anchor);
            if d < nearest_km {
                nearest_km = d;
            }
        }

        // Calibrated value, then the risk blend. `ln1p` keeps the distance
        // attenuation gentle at long range; `atan2` bounds the final score
        // without a hard clamp, so ordering is preserved in the tails.
        let calibrated = calibrate(ev.value, &ev.sensor_type);
        let attenuation = 1.0 / (1.0 + (nearest_km / 50.0).ln_1p());
        let deviation = (calibrated - ev.value).abs().sqrt();
        // A reading whose id needed correcting to resolve is less trustworthy
        // than one that matched a registered family exactly.
        let penalty = (ev.reject as f64) * 0.125 + (ev.id_distance as f64) * 0.05;

        let raw_score = calibrated.abs() * 0.001 + deviation + penalty;
        let score = (raw_score * attenuation).atan2(1.0) * std::f64::consts::FRAC_2_PI;

        Scored {
            key: ev.key,
            value: ev.value,
            calibrated,
            score,
            nearest_km,
            valid: ev.valid,
        }
    }
}
