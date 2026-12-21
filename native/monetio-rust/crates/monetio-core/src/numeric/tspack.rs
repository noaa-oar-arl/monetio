use rayon::prelude::*;

pub fn tspack_interp_2d(
    source_wvs: &[f64],
    values_2d: &[f64],
    n_points: usize,
    n_wvs: usize,
    target_wvs: &[f64],
    tension: f64,
) -> Vec<f64> {
    let n_new = target_wvs.len();
    let mut out = vec![f64::NAN; n_points * n_new];
    if n_points == 0 || n_wvs < 2 || n_new == 0 || source_wvs.len() < n_wvs {
        return out;
    }

    out.par_chunks_mut(n_new)
        .enumerate()
        .for_each(|(row_idx, out_row)| {
            let row = &values_2d[row_idx * n_wvs..(row_idx + 1) * n_wvs];
            let mut pts: Vec<(f64, f64)> = source_wvs[..n_wvs]
                .iter()
                .zip(row.iter())
                .filter(|(w, v)| w.is_finite() && v.is_finite())
                .map(|(&w, &v)| (w, v))
                .collect();

            if pts.len() < 2 {
                return;
            }
            if !pts.windows(2).all(|w| w[1].0 > w[0].0) {
                pts.sort_by(|a, b| a.0.total_cmp(&b.0));
                pts.dedup_by(|a, b| (a.0 - b.0).abs() < 1e-12);
            }
            if pts.len() < 2 {
                return;
            }

            let xs: Vec<f64> = pts.iter().map(|p| p.0).collect();
            let ys: Vec<f64> = pts.iter().map(|p| p.1).collect();
            let yp = compute_shape_preserving_slopes(&xs, &ys);

            for (j, &tq) in target_wvs.iter().enumerate() {
                if !tq.is_finite() {
                    continue;
                }
                out_row[j] = eval_tension_hermite(&xs, &ys, &yp, tq, tension);
            }
        });

    out
}

fn compute_shape_preserving_slopes(x: &[f64], y: &[f64]) -> Vec<f64> {
    let n = x.len();
    let mut h = vec![0.0; n - 1];
    let mut d = vec![0.0; n - 1];
    for i in 0..(n - 1) {
        h[i] = x[i + 1] - x[i];
        d[i] = (y[i + 1] - y[i]) / h[i];
    }

    let mut yp = vec![0.0; n];
    if n == 2 {
        yp[0] = d[0];
        yp[1] = d[0];
        return yp;
    }

    for i in 1..(n - 1) {
        if d[i - 1] * d[i] > 0.0 {
            let w1 = 2.0 * h[i] + h[i - 1];
            let w2 = h[i] + 2.0 * h[i - 1];
            yp[i] = (w1 + w2) / (w1 / d[i - 1] + w2 / d[i]);
        } else {
            yp[i] = 0.0;
        }
    }

    let mut d0 = ((2.0 * h[0] + h[1]) * d[0] - h[0] * d[1]) / (h[0] + h[1]);
    if d0.signum() != d[0].signum() {
        d0 = 0.0;
    } else if d[0].signum() != d[1].signum() && d0.abs() > 3.0 * d[0].abs() {
        d0 = 3.0 * d[0];
    }
    yp[0] = d0;

    let last = n - 2;
    let mut dn =
        ((2.0 * h[last] + h[last - 1]) * d[last] - h[last] * d[last - 1]) / (h[last] + h[last - 1]);
    if dn.signum() != d[last].signum() {
        dn = 0.0;
    } else if d[last].signum() != d[last - 1].signum() && dn.abs() > 3.0 * d[last].abs() {
        dn = 3.0 * d[last];
    }
    yp[n - 1] = dn;

    yp
}

fn eval_tension_hermite(x: &[f64], y: &[f64], yp: &[f64], t: f64, sigma: f64) -> f64 {
    let n = x.len();
    let i = if t <= x[0] {
        0
    } else if t >= x[n - 1] {
        n - 2
    } else {
        match x.binary_search_by(|v| v.total_cmp(&t)) {
            Ok(idx) => return y[idx],
            Err(idx) => idx - 1,
        }
    };

    let dx = x[i + 1] - x[i];
    let s = (t - x[i]) / dx;
    let s2 = 1.0 - s;

    if sigma.abs() < 1e-6 {
        let h00 = (1.0 + 2.0 * s) * s2 * s2;
        let h10 = s * s2 * s2;
        let h01 = s * s * (3.0 - 2.0 * s);
        let h11 = s * s * (s - 1.0);
        return h00 * y[i] + h10 * dx * yp[i] + h01 * y[i + 1] + h11 * dx * yp[i + 1];
    }

    let sig = sigma.abs();
    let d1 = y[i + 1] - y[i];
    let s1 = dx * yp[i] - d1;
    let s2_slope = dx * yp[i + 1] - d1;

    let sinh_sig = sig.sinh();
    let cosh_sig = sig.cosh();
    let denom = sig * cosh_sig - sinh_sig;
    if denom.abs() < 1e-12 {
        return y[i] + s * d1;
    }

    let c1 = (s2_slope * (sig * cosh_sig - sinh_sig) + s1 * (sinh_sig - sig)) / (sig * sig * denom);
    let c2 = (s1 * (sig * cosh_sig - sinh_sig) + s2_slope * (sinh_sig - sig)) / (sig * sig * denom);

    y[i] + s * d1 + c1 * ((sig * s).sinh() - s * sinh_sig)
        - c2 * ((sig * s2).sinh() - s2 * sinh_sig)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tspack_exact_knots_and_tension() {
        let wvs = vec![340.0, 440.0, 500.0, 675.0, 870.0, 1020.0];
        let row: Vec<f64> = wvs
            .iter()
            .map(|&w| 0.5 * (w / 500.0_f64).powf(-1.3))
            .collect();
        let target = vec![440.0, 550.0, 870.0];
        for tension in [0.0, 2.5] {
            let out = tspack_interp_2d(&wvs, &row, 1, wvs.len(), &target, tension);
            assert!((out[0] - row[1]).abs() < 1e-12);
            let expected_550 = 0.5 * (550.0 / 500.0_f64).powf(-1.3);
            assert!((out[1] - expected_550).abs() < 1e-2);
            assert!((out[2] - row[4]).abs() < 1e-12);
        }
    }
}
