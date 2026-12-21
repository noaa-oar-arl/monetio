use serde::{Deserialize, Deserializer};
use std::collections::HashMap;

use crate::ascii::{collect_with_tolerance, read_decompressed_bytes};
use crate::dsg::{scatter_orthogonal_timeseries, OrthogonalTimeSeries};
use crate::error::{CoreError, CoreResult, SkippedInput};
use crate::input::OpenInput;
use crate::numeric::time::{parse_iso8601_utc_ns, parse_ymd_hm_str_ns};

fn de_str_or_int<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum StrOrInt {
        Str(String),
        Int(i64),
        UInt(u64),
    }
    match StrOrInt::deserialize(deserializer)? {
        StrOrInt::Str(s) => Ok(s),
        StrOrInt::Int(i) => Ok(i.to_string()),
        StrOrInt::UInt(u) => Ok(u.to_string()),
    }
}

fn de_opt_str_or_int<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum OptStrOrInt {
        Str(String),
        Int(i64),
        UInt(u64),
    }
    let opt = Option::<OptStrOrInt>::deserialize(deserializer)?;
    Ok(opt.map(|v| match v {
        OptStrOrInt::Str(s) => s,
        OptStrOrInt::Int(i) => i.to_string(),
        OptStrOrInt::UInt(u) => u.to_string(),
    }))
}

#[derive(Debug, Deserialize)]
struct PamsEnvelope {
    #[serde(rename = "Data", default)]
    data: Vec<PamsRow>,
}

#[derive(Debug, Deserialize)]
struct PamsRow {
    #[serde(deserialize_with = "de_str_or_int")]
    state_code: String,
    #[serde(deserialize_with = "de_str_or_int")]
    county_code: String,
    #[serde(deserialize_with = "de_str_or_int")]
    site_number: String,
    parameter: String,
    date_gmt: String,
    time_gmt: String,
    latitude: Option<f64>,
    longitude: Option<f64>,
    sample_measurement: Option<f64>,
    units_of_measure: Option<String>,
}

#[derive(Debug, Clone)]
pub struct PamsParsed {
    pub dsg: OrthogonalTimeSeries,
    pub unit_mapping: HashMap<String, String>,
    pub skipped: Vec<SkippedInput>,
}

fn normalize_pams_unit(raw: &str) -> String {
    match raw.trim() {
        "Parts per billion Carbon" => "ppbC".into(),
        "Parts per billion" => "ppb".into(),
        "Parts per million" => "ppm".into(),
        other => other.to_string(),
    }
}

pub fn read_pams_json_files(
    files: &[String],
    tolerate_input: bool,
    open: &OpenInput<'_>,
) -> CoreResult<PamsParsed> {
    let mut times_ns = Vec::new();
    let mut site_ids = Vec::new();
    let mut lats = Vec::new();
    let mut lons = Vec::new();
    let mut var_names = Vec::new();
    let mut values = Vec::new();
    let mut unit_mapping: HashMap<String, String> = HashMap::new();

    let (_, skipped) = collect_with_tolerance(files, tolerate_input, |path| {
        let bytes = read_decompressed_bytes(path, open)?;
        let env: PamsEnvelope = serde_json::from_slice(&bytes)
            .map_err(|e| CoreError::malformed(path, format!("invalid PAMS JSON: {e}")))?;

        let before = times_ns.len();
        for row in env.data {
            let Some(t_ns) = parse_ymd_hm_str_ns(&row.date_gmt, &row.time_gmt) else {
                continue;
            };
            let siteid = format!(
                "{:0>2}{:0>3}{:0>4}",
                row.state_code.trim(),
                row.county_code.trim(),
                row.site_number.trim()
            );
            if let Some(ref u) = row.units_of_measure {
                unit_mapping
                    .entry(row.parameter.clone())
                    .or_insert_with(|| normalize_pams_unit(u));
            }
            times_ns.push(t_ns);
            site_ids.push(siteid);
            lats.push(row.latitude.unwrap_or(f64::NAN));
            lons.push(row.longitude.unwrap_or(f64::NAN));
            var_names.push(row.parameter);
            values.push(row.sample_measurement.unwrap_or(f64::NAN));
        }
        if times_ns.len() == before {
            return Err(CoreError::malformed(
                path,
                "PAMS JSON contained zero valid measurement records",
            ));
        }
        Ok(())
    })?;

    let dsg = scatter_orthogonal_timeseries(
        &times_ns,
        &site_ids,
        Some(&lats),
        Some(&lons),
        None,
        &[],
        Some(&var_names),
        Some(&values),
    )?;

    Ok(PamsParsed {
        dsg,
        unit_mapping,
        skipped,
    })
}

#[derive(Debug, Deserialize)]
struct OpenAqEnvelope {
    results: Vec<OpenAqRow>,
}

#[derive(Debug, Deserialize)]
struct OpenAqCoords {
    latitude: Option<f64>,
    longitude: Option<f64>,
}

#[derive(Debug, Deserialize)]
struct OpenAqDate {
    utc: String,
}

#[derive(Debug, Deserialize)]
struct OpenAqPeriod {
    #[serde(alias = "datetimeFrom", alias = "datetime_from")]
    datetime_from: Option<OpenAqDate>,
    #[serde(alias = "datetimeTo", alias = "datetime_to")]
    datetime_to: Option<OpenAqDate>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum OpenAqParam {
    Name(String),
    Obj {
        name: String,
        #[serde(default)]
        units: Option<String>,
    },
}

impl OpenAqParam {
    fn name_and_units(&self) -> (String, Option<String>) {
        match self {
            Self::Name(s) => (s.trim().to_ascii_lowercase(), None),
            Self::Obj { name, units } => (name.trim().to_ascii_lowercase(), units.clone()),
        }
    }
}

#[derive(Debug, Deserialize)]
struct OpenAqRow {
    #[serde(
        default,
        alias = "locationId",
        alias = "location_id",
        alias = "locationsId",
        deserialize_with = "de_opt_str_or_int"
    )]
    location_id: Option<String>,
    #[serde(default)]
    location: Option<String>,
    #[serde(
        default,
        alias = "sensorsId",
        alias = "sensors_id",
        alias = "sensorId",
        deserialize_with = "de_opt_str_or_int"
    )]
    sensors_id: Option<String>,
    parameter: OpenAqParam,
    value: Option<f64>,
    #[serde(default, alias = "units")]
    unit: Option<String>,
    #[serde(default)]
    date: Option<OpenAqDate>,
    #[serde(default)]
    datetime: Option<OpenAqDate>,
    #[serde(default)]
    period: Option<OpenAqPeriod>,
    #[serde(default)]
    coordinates: Option<OpenAqCoords>,
}

impl OpenAqRow {
    fn utc_str(&self) -> Option<&str> {
        if let Some(ref d) = self.date {
            return Some(d.utc.as_str());
        }
        if let Some(ref dt) = self.datetime {
            return Some(dt.utc.as_str());
        }
        if let Some(ref p) = self.period {
            if let Some(ref df) = p.datetime_from {
                return Some(df.utc.as_str());
            }
            if let Some(ref dt) = p.datetime_to {
                return Some(dt.utc.as_str());
            }
        }
        None
    }
}

/// Stream-deserialize OpenAQ v2 and v3 (`/v3/measurements`) REST JSON payloads into CF-1.12 `timeSeries`.
pub fn read_openaq_json_files(
    files: &[String],
    tolerate_input: bool,
    open: &OpenInput<'_>,
) -> CoreResult<PamsParsed> {
    let mut times_ns = Vec::new();
    let mut site_ids = Vec::new();
    let mut lats = Vec::new();
    let mut lons = Vec::new();
    let mut var_names = Vec::new();
    let mut values = Vec::new();
    let mut unit_mapping: HashMap<String, String> = HashMap::new();
    let mut has_any_coords = false;

    let (_, skipped) = collect_with_tolerance(files, tolerate_input, |path| {
        let bytes = read_decompressed_bytes(path, open)?;
        let rows = match serde_json::from_slice::<OpenAqEnvelope>(&bytes) {
            Ok(envelope) => envelope.results,
            Err(_) => serde_json::Deserializer::from_slice(&bytes)
                .into_iter::<OpenAqRow>()
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| CoreError::malformed(path, format!("invalid OpenAQ JSON: {e}")))?,
        };

        let before = times_ns.len();
        for row in rows {
            let Some(utc_s) = row.utc_str() else {
                continue;
            };
            let Some(t_ns) = parse_iso8601_utc_ns(utc_s) else {
                continue;
            };
            let (param, param_unit) = row.parameter.name_and_units();
            if let Some(u) = row.unit.or(param_unit) {
                if !u.trim().is_empty() {
                    unit_mapping.entry(param.clone()).or_insert(u);
                }
            }
            let (lat, lon) = match row.coordinates {
                Some(c) => {
                    let la = c.latitude.unwrap_or(f64::NAN);
                    let lo = c.longitude.unwrap_or(f64::NAN);
                    if la.is_finite() && lo.is_finite() {
                        has_any_coords = true;
                    }
                    (la, lo)
                }
                None => (f64::NAN, f64::NAN),
            };
            let sid = row
                .location_id
                .or(row.sensors_id)
                .or(row.location)
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "openaq_site".into());

            times_ns.push(t_ns);
            site_ids.push(sid);
            lats.push(lat);
            lons.push(lon);
            var_names.push(param);
            values.push(row.value.unwrap_or(f64::NAN));
        }
        if times_ns.len() == before {
            return Err(CoreError::malformed(
                path,
                "OpenAQ JSON contained zero valid measurement records",
            ));
        }
        Ok(())
    })?;

    let dsg = scatter_orthogonal_timeseries(
        &times_ns,
        &site_ids,
        if has_any_coords { Some(&lats) } else { None },
        if has_any_coords { Some(&lons) } else { None },
        None,
        &[],
        Some(&var_names),
        Some(&values),
    )?;

    Ok(PamsParsed {
        dsg,
        unit_mapping,
        skipped,
    })
}
