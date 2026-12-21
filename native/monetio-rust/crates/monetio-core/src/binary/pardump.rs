use std::collections::HashSet;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};

use crate::binary::{checked_record_bytes, read_f32_be, read_i32_be};
use crate::error::{CoreError, CoreResult};
use crate::numeric::time::ymd_hms_ns;

const HDR_SIZE: usize = 32;
const PARTICLE_SIZE: usize = 72;

#[derive(Debug, Clone)]
pub struct PardumpRecordRef {
    pub time_ns: i64,
    pub byte_offset: u64,
    pub parnum: u32,
    pub active_count: u32,
}

#[derive(Debug, Clone)]
pub struct PardumpIndex {
    pub path: String,
    pub trajectory_ids: Vec<i32>,
    pub records: Vec<PardumpRecordRef>,
}

#[derive(Debug, Clone)]
pub struct PardumpBatch {
    pub times_ns: Vec<i64>,
    pub sorti: Vec<i32>,
    pub trajectory_index: Vec<i32>,
    pub latitude: Vec<f32>,
    pub longitude: Vec<f32>,
    pub height: Vec<f32>,
    pub pmass: Vec<f32>,
    pub age: Vec<i32>,
    pub dist: Vec<i32>,
    pub poll: Vec<i32>,
}

pub fn scan_pardump_index(
    path: &str,
    drange_ns: Option<(i64, i64)>,
    century: i32,
    sorti_filter: Option<&[i32]>,
) -> CoreResult<PardumpIndex> {
    let mut file = File::open(path).map_err(|e| CoreError::io(path, e))?;
    let file_size = file.metadata().map_err(|e| CoreError::io(path, e))?.len();
    let mut records = Vec::new();
    let mut unique_sorti = HashSet::new();
    let allowed: Option<HashSet<i32>> = sorti_filter.map(|ids| ids.iter().copied().collect());
    let mut hdr = [0u8; HDR_SIZE];
    let mut buf = Vec::new();
    let mut seen_record = false;

    loop {
        let pos = file.stream_position().map_err(|e| CoreError::io(path, e))?;
        if pos == file_size {
            break;
        }
        file.read_exact(&mut hdr)
            .map_err(|e| CoreError::malformed(path, format!("truncated particle header: {e}")))?;

        let parnum = read_i32_be(&hdr, 4);
        let mut year = read_i32_be(&hdr, 12);
        if year < 1000 {
            year = year
                .checked_add(century)
                .ok_or_else(|| CoreError::malformed(path, "invalid particle year"))?;
        }
        let month = read_i32_be(&hdr, 16) as u32;
        let day = read_i32_be(&hdr, 20) as u32;
        let hour = read_i32_be(&hdr, 24) as u32;
        let minute = read_i32_be(&hdr, 28) as u32;

        let Some(pdate_ns) = ymd_hms_ns(year, month, day, hour, minute, 0, 0) else {
            return Err(CoreError::malformed(path, "invalid particle timestamp"));
        };

        let data_offset = file.stream_position().map_err(|e| CoreError::io(path, e))?;
        let data_bytes = checked_record_bytes(
            parnum,
            PARTICLE_SIZE,
            (file_size - data_offset).saturating_sub(4),
            path,
            "particle",
        )?;

        let in_range = match drange_ns {
            None => true,
            Some((d0, d1)) => pdate_ns >= d0 && pdate_ns <= d1,
        };

        if in_range && parnum > 0 {
            buf.resize(data_bytes as usize, 0);
            file.read_exact(&mut buf).map_err(|e| {
                CoreError::malformed(path, format!("truncated particle block: {e}"))
            })?;
            let mut active = 0u32;
            for i in 0..(parnum as usize) {
                let o = i * PARTICLE_SIZE;
                let lat = read_f32_be(&buf, o + 20);
                if lat == 0.0 {
                    continue;
                }
                let s_id = read_i32_be(&buf, o + 68);
                if let Some(allowed) = &allowed {
                    if !allowed.contains(&s_id) {
                        continue;
                    }
                }
                unique_sorti.insert(s_id);
                active += 1;
            }
            if active > 0 {
                records.push(PardumpRecordRef {
                    time_ns: pdate_ns,
                    byte_offset: data_offset,
                    parnum: parnum as u32,
                    active_count: active,
                });
            }
        }

        file.seek(SeekFrom::Start(data_offset + data_bytes))
            .map_err(|e| CoreError::io(path, e))?;
        let mut trailer = [0; 4];
        file.read_exact(&mut trailer)
            .map_err(|e| CoreError::malformed(path, format!("truncated particle trailer: {e}")))?;
        if trailer != hdr[..4] {
            return Err(CoreError::malformed(
                path,
                "mismatched particle record markers",
            ));
        }
        seen_record = true;

        if let Some((_, d1)) = drange_ns {
            if pdate_ns > d1 {
                break;
            }
        }
    }

    if !seen_record {
        return Err(CoreError::malformed(
            path,
            "no particle records found in PARDUMP input",
        ));
    }

    let mut trajectory_ids: Vec<_> = unique_sorti.into_iter().collect();
    trajectory_ids.sort_unstable();
    Ok(PardumpIndex {
        path: path.to_string(),
        trajectory_ids,
        records,
    })
}

pub fn read_pardump_records(
    path: &str,
    records: &[(i64, u64, u32)],
    sorti_filter: Option<&[i32]>,
    trajectory_ids: Option<&[i32]>,
) -> CoreResult<PardumpBatch> {
    let mut file = File::open(path).map_err(|e| CoreError::io(path, e))?;
    let file_size = file.metadata().map_err(|e| CoreError::io(path, e))?.len();
    let allowed: Option<HashSet<i32>> = sorti_filter.map(|ids| ids.iter().copied().collect());

    let mut times_ns = Vec::new();
    let mut sorti = Vec::new();
    let mut trajectory_index = Vec::new();
    let mut latitude = Vec::new();
    let mut longitude = Vec::new();
    let mut height = Vec::new();
    let mut pmass = Vec::new();
    let mut age = Vec::new();
    let mut dist = Vec::new();
    let mut poll = Vec::new();

    let mut buf = Vec::new();
    for &(t_ns, offset, parnum) in records {
        let nbytes = usize::try_from(u64::from(parnum) * PARTICLE_SIZE as u64)
            .ok()
            .filter(|&n| (n as u64) <= file_size.saturating_sub(offset))
            .ok_or_else(|| CoreError::malformed(path, "truncated particle payload"))?;
        buf.resize(nbytes, 0);
        file.seek(SeekFrom::Start(offset))
            .map_err(|e| CoreError::io(path, e))?;
        file.read_exact(&mut buf)
            .map_err(|e| CoreError::malformed(path, format!("truncated particle block: {e}")))?;

        for i in 0..(parnum as usize) {
            let o = i * PARTICLE_SIZE;
            let lat = read_f32_be(&buf, o + 20);
            if lat == 0.0 {
                continue;
            }
            let s_id = read_i32_be(&buf, o + 68);
            if let Some(allowed) = &allowed {
                if !allowed.contains(&s_id) {
                    continue;
                }
            }
            let t_idx = if let Some(ids) = trajectory_ids {
                ids.binary_search(&s_id).map_err(|_| {
                    CoreError::malformed(path, "particle data changed after indexing")
                })? as i32
            } else {
                0
            };

            times_ns.push(t_ns);
            sorti.push(s_id);
            trajectory_index.push(t_idx);
            latitude.push(lat);
            longitude.push(read_f32_be(&buf, o + 24));
            height.push(read_f32_be(&buf, o + 28));
            pmass.push(read_f32_be(&buf, o + 8));
            age.push(read_i32_be(&buf, o + 52));
            dist.push(read_i32_be(&buf, o + 56));
            poll.push(read_i32_be(&buf, o + 60));
        }
    }

    Ok(PardumpBatch {
        times_ns,
        sorti,
        trajectory_index,
        latitude,
        longitude,
        height,
        pmass,
        age,
        dist,
        poll,
    })
}
