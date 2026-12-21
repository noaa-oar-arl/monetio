use std::collections::HashMap;
use std::fs::File;
use std::io::{BufReader, Read, Seek, SeekFrom};

use crate::binary::{checked_record_bytes, read_f32_be, read_i16_be, read_i32_be};
use crate::error::{CoreError, CoreResult};
use crate::numeric::time::ymd_hms_ns;

#[derive(Debug, Clone)]
pub struct CdumpBlockRef {
    pub time_idx: usize,
    pub level_idx: usize,
    pub species_idx: usize,
    pub byte_offset: u64,
    pub ne: u32,
}

#[derive(Debug, Clone)]
pub struct CdumpIndex {
    pub path: String,
    pub model_id: String,
    pub nlat: usize,
    pub nlon: usize,
    pub dlat: f32,
    pub dlon: f32,
    pub llcrnr_lat: f32,
    pub llcrnr_lon: f32,
    pub levels: Vec<i32>,
    pub species: Vec<String>,
    pub times_ns: Vec<i64>,
    pub blocks: Vec<CdumpBlockRef>,
}

#[derive(Debug, Clone)]
pub struct CdumpEagerData {
    pub index: CdumpIndex,
    pub arrays: HashMap<String, Vec<f32>>,
}

pub fn scan_cdump_index(
    path: &str,
    drange_ns: Option<(i64, i64)>,
    century: Option<i32>,
    sample_time_stamp: &str,
) -> CoreResult<CdumpIndex> {
    if !matches!(sample_time_stamp, "start" | "end") {
        return Err(CoreError::InvalidArgument(
            "sample_time_stamp must be 'start' or 'end'".into(),
        ));
    }
    let file = File::open(path).map_err(|e| CoreError::io(path, e))?;
    let file_size = file.metadata().map_err(|e| CoreError::io(path, e))?.len();
    let mut file = BufReader::new(file);

    let read_exact_checked = |f: &mut BufReader<File>, buf: &mut [u8]| -> CoreResult<()> {
        f.read_exact(buf)
            .map_err(|e| CoreError::malformed(path, format!("unexpected EOF: {e}")))
    };

    let mut rec1 = [0u8; 40];
    read_exact_checked(&mut file, &mut rec1)?;
    let model_id = String::from_utf8_lossy(&rec1[4..8]).trim().to_string();
    let nstartloc = read_i32_be(&rec1, 28);
    let pos = file.stream_position().map_err(|e| CoreError::io(path, e))?;
    let rec2_bytes =
        checked_record_bytes(nstartloc, 40, file_size - pos, path, "starting-location")?;
    if read_i32_be(&rec1, 32) != 1 {
        return Err(CoreError::malformed(
            path,
            "only packed cdump concentration data are supported",
        ));
    }

    let mut resolved_century = century;
    if nstartloc > 0 {
        let mut first_rec2 = [0u8; 40];
        read_exact_checked(&mut file, &mut first_rec2)?;
        if resolved_century.is_none() {
            let r_year = read_i32_be(&first_rec2, 4);
            resolved_century = Some(if r_year < 50 { 2000 } else { 1900 });
        }
        if rec2_bytes > 40 {
            file.seek_relative((rec2_bytes - 40) as i64)
                .map_err(|e| CoreError::io(path, e))?;
        }
    }
    let cent = resolved_century.unwrap_or(2000);

    let mut rec3 = [0u8; 32];
    read_exact_checked(&mut file, &mut rec3)?;
    let nlat_i = read_i32_be(&rec3, 4);
    let nlon_i = read_i32_be(&rec3, 8);
    if !(1..=i32::from(i16::MAX)).contains(&nlat_i) || !(1..=i32::from(i16::MAX)).contains(&nlon_i)
    {
        return Err(CoreError::malformed(
            path,
            format!("invalid grid dimensions nlat={nlat_i}, nlon={nlon_i}"),
        ));
    }
    let nlat = nlat_i as usize;
    let nlon = nlon_i as usize;
    let dlat = read_f32_be(&rec3, 12);
    let dlon = read_f32_be(&rec3, 16);
    let llcrnr_lat = read_f32_be(&rec3, 20);
    let llcrnr_lon = read_f32_be(&rec3, 24);

    let mut rec4a = [0u8; 8];
    read_exact_checked(&mut file, &mut rec4a)?;
    let nlev = read_i32_be(&rec4a, 4);
    if nlev == 0 {
        return Err(CoreError::malformed(path, "cdump declares no levels"));
    }
    let pos = file.stream_position().map_err(|e| CoreError::io(path, e))?;
    let rec4b_bytes = checked_record_bytes(nlev, 4, file_size - pos, path, "level")?;
    let mut rec4b = vec![0u8; rec4b_bytes as usize];
    read_exact_checked(&mut file, &mut rec4b)?;
    let levels: Vec<i32> = (0..nlev as usize)
        .map(|i| read_i32_be(&rec4b, i * 4))
        .collect();

    let mut rec5a = [0u8; 12];
    read_exact_checked(&mut file, &mut rec5a)?;
    let pollnum = read_i32_be(&rec5a, 8);
    if pollnum == 0 {
        return Err(CoreError::malformed(path, "cdump declares no species"));
    }
    let pos = file.stream_position().map_err(|e| CoreError::io(path, e))?;
    let rec5b_bytes = checked_record_bytes(pollnum, 4, file_size - pos, path, "species")?;
    let mut rec5b = vec![0u8; rec5b_bytes as usize];
    read_exact_checked(&mut file, &mut rec5b)?;
    let species: Vec<String> = (0..pollnum as usize)
        .map(|i| {
            String::from_utf8_lossy(&rec5b[i * 4..(i + 1) * 4])
                .trim()
                .to_string()
        })
        .collect();
    let mut rec5c = [0u8; 4];
    read_exact_checked(&mut file, &mut rec5c)?;

    let mut times_ns = Vec::new();
    let mut blocks = Vec::new();
    let mut saw_sample = false;

    loop {
        let pos = file.stream_position().map_err(|e| CoreError::io(path, e))?;
        if pos == file_size {
            break;
        }
        let mut rec6 = [0u8; 32];
        let mut rec7 = [0u8; 32];
        read_exact_checked(&mut file, &mut rec6)?;
        read_exact_checked(&mut file, &mut rec7)?;

        let pdate1 = ymd_hms_ns(
            cent.checked_add(read_i32_be(&rec6, 4))
                .ok_or_else(|| CoreError::malformed(path, "invalid start year in rec6"))?,
            read_i32_be(&rec6, 8) as u32,
            read_i32_be(&rec6, 12) as u32,
            read_i32_be(&rec6, 16) as u32,
            read_i32_be(&rec6, 20) as u32,
            0,
            0,
        )
        .ok_or_else(|| CoreError::malformed(path, "invalid start timestamp in rec6"))?;

        let pdate2 = ymd_hms_ns(
            cent.checked_add(read_i32_be(&rec7, 4))
                .ok_or_else(|| CoreError::malformed(path, "invalid end year in rec7"))?,
            read_i32_be(&rec7, 8) as u32,
            read_i32_be(&rec7, 12) as u32,
            read_i32_be(&rec7, 16) as u32,
            read_i32_be(&rec7, 20) as u32,
            0,
            0,
        )
        .ok_or_else(|| CoreError::malformed(path, "invalid end timestamp in rec7"))?;

        let (keep, stop_after) = match drange_ns {
            None => (true, false),
            Some((d0, d1)) => {
                if pdate1 >= d0 && pdate1 <= d1 && pdate2 <= d1 {
                    (true, false)
                } else if pdate1 > d1 || pdate2 > d1 {
                    (false, true)
                } else {
                    (false, false)
                }
            }
        };

        let time_idx = if keep {
            let idx = times_ns.len();
            times_ns.push(if sample_time_stamp == "end" {
                pdate2
            } else {
                pdate1
            });
            idx
        } else {
            usize::MAX
        };

        for (lev_i, &level) in levels.iter().enumerate() {
            for (sp_i, species_code) in rec5b.chunks_exact(4).enumerate() {
                let mut rec8a = [0u8; 16];
                read_exact_checked(&mut file, &mut rec8a)?;
                let record_level = read_i32_be(&rec8a, 8);
                if &rec8a[4..8] != species_code
                    || (record_level != level && record_level != (lev_i + 1) as i32)
                {
                    return Err(CoreError::malformed(
                        path,
                        "unexpected concentration species or level",
                    ));
                }
                let ne = read_i32_be(&rec8a, 12);
                let data_offset = file.stream_position().map_err(|e| CoreError::io(path, e))?;
                let payload_bytes = checked_record_bytes(
                    ne,
                    8,
                    (file_size - data_offset).saturating_sub(4),
                    path,
                    "concentration",
                )?;

                if keep && ne > 0 {
                    blocks.push(CdumpBlockRef {
                        time_idx,
                        level_idx: lev_i,
                        species_idx: sp_i,
                        byte_offset: data_offset,
                        ne: ne as u32,
                    });
                }

                file.seek_relative(payload_bytes as i64)
                    .map_err(|e| CoreError::io(path, e))?;
                let mut trailer = [0; 4];
                read_exact_checked(&mut file, &mut trailer)?;
                if trailer != rec8a[..4] {
                    return Err(CoreError::malformed(
                        path,
                        "mismatched concentration record markers",
                    ));
                }
            }
        }
        saw_sample = true;

        if stop_after {
            break;
        }
    }

    if !saw_sample {
        return Err(CoreError::malformed(
            path,
            "no concentration time steps found in cdump input",
        ));
    }

    Ok(CdumpIndex {
        path: path.to_string(),
        model_id,
        nlat,
        nlon,
        dlat,
        dlon,
        llcrnr_lat,
        llcrnr_lon,
        levels,
        species,
        times_ns,
        blocks,
    })
}

pub fn read_cdump_chunk(
    path: &str,
    block_tuples: &[(usize, usize, u64, u32)],
    shape: (usize, usize, usize, usize),
) -> CoreResult<Vec<f32>> {
    let (nt, nz, nlat, nlon) = shape;
    let total = [nt, nz, nlat, nlon]
        .into_iter()
        .try_fold(1usize, usize::checked_mul)
        .ok_or_else(|| CoreError::malformed(path, "cdump array shape overflows"))?;
    let mut out = Vec::new();
    out.try_reserve_exact(total)
        .map_err(|e| CoreError::malformed(path, format!("cannot allocate cdump array: {e}")))?;
    out.resize(total, 0.0);
    if block_tuples.is_empty() {
        return Ok(out);
    }

    let mut file = File::open(path).map_err(|e| CoreError::io(path, e))?;
    let file_size = file.metadata().map_err(|e| CoreError::io(path, e))?.len();
    let mut scratch = Vec::new();

    for &(t_i, z_i, offset, ne) in block_tuples {
        if t_i >= nt || z_i >= nz {
            return Err(CoreError::malformed(
                path,
                "chunk block points outside the time/level axes",
            ));
        }
        if ne == 0 {
            continue;
        }
        let nbytes = usize::try_from(u64::from(ne) * 8)
            .ok()
            .filter(|&n| (n as u64) <= file_size.saturating_sub(offset))
            .ok_or_else(|| CoreError::malformed(path, "truncated concentration chunk payload"))?;
        scratch.resize(nbytes, 0);
        file.seek(SeekFrom::Start(offset))
            .map_err(|e| CoreError::io(path, e))?;
        file.read_exact(&mut scratch)
            .map_err(|e| CoreError::malformed(path, format!("truncated chunk block: {e}")))?;

        let base = (t_i * nz + z_i) * nlat * nlon;
        for k in 0..(ne as usize) {
            let off = k * 8;
            let indx_1based = read_i16_be(&scratch, off) as isize;
            let jndx_1based = read_i16_be(&scratch, off + 2) as isize;
            if indx_1based <= 0
                || (indx_1based as usize) > nlon
                || jndx_1based <= 0
                || (jndx_1based as usize) > nlat
            {
                return Err(CoreError::malformed(
                    path,
                    format!(
                        "HYSPLIT grid index ({indx_1based}, {jndx_1based}) out of bounds for grid ({nlon}, {nlat})"
                    ),
                ));
            }
            let conc = read_f32_be(&scratch, off + 4);
            out[base + ((jndx_1based as usize) - 1) * nlon + ((indx_1based as usize) - 1)] = conc;
        }
    }

    Ok(out)
}

pub fn read_cdump_eager(
    path: &str,
    drange_ns: Option<(i64, i64)>,
    century: Option<i32>,
    sample_time_stamp: &str,
) -> CoreResult<CdumpEagerData> {
    let index = scan_cdump_index(path, drange_ns, century, sample_time_stamp)?;
    let nt = index.times_ns.len();
    let nz = index.levels.len();
    let nlat = index.nlat;
    let nlon = index.nlon;

    let mut arrays = HashMap::new();
    for (sp_i, sp_name) in index.species.iter().enumerate() {
        let tuples: Vec<(usize, usize, u64, u32)> = index
            .blocks
            .iter()
            .filter(|b| b.species_idx == sp_i)
            .map(|b| (b.time_idx, b.level_idx, b.byte_offset, b.ne))
            .collect();
        let data = read_cdump_chunk(path, &tuples, (nt, nz, nlat, nlon))?;
        arrays.insert(sp_name.clone(), data);
    }

    Ok(CdumpEagerData { index, arrays })
}
