//! The cron parser and the schedule calculator used by the pipeline routes: the five-field
//! rules of the loader ([`validate_cron`]), the parsed field sets ([`CronSchedule`]) and the next
//! fire times of a schedule in its zone ([`next_runs`], #223).

use std::collections::BTreeSet;
use std::str::FromStr;

use chrono::{DateTime, Datelike, Days, LocalResult, TimeZone, Utc};
use chrono_tz::Tz;

use crate::pipelines::ScheduleRequest;

pub(crate) const CRON_FIELDS: &str = "a schedule has five fields: minute hour day month weekday";
pub(crate) const CRON_RANGE: &str = "a field is out of range";
pub(crate) const CRON_TOO_OFTEN: &str = "at most one run every 5 minutes";

const MONTH_NAMES: [&str; 12] = [
    "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
];
const WEEKDAY_NAMES: [&str; 7] = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"];

/// One number or name in a cron field, mapped to its value (months count from 1, weekdays from
/// Sunday = 0) and checked against the field's range.
fn cron_value(text: &str, min: u32, max: u32, names: &[&str]) -> Result<u32, String> {
    let value = if let Ok(number) = text.parse::<u32>() {
        number
    } else if let Some(index) = names
        .iter()
        .position(|name| name.eq_ignore_ascii_case(text))
    {
        min + index as u32
    } else {
        return Err(CRON_RANGE.into());
    };
    if value < min || value > max {
        return Err(CRON_RANGE.into());
    }
    Ok(value)
}

/// One field: a comma list of `*`, `*/n`, `a`, `a-b` and `a-b/n`, with every number in range.
fn cron_field(field: &str, min: u32, max: u32, names: &[&str]) -> Result<BTreeSet<u32>, String> {
    let mut values = BTreeSet::new();
    for part in field.split(',') {
        if part.is_empty() {
            return Err(CRON_RANGE.into());
        }
        let (body, step) = match part.split_once('/') {
            Some((body, step)) if !step.contains('/') => (body, Some(step)),
            Some(_) => return Err(CRON_RANGE.into()),
            None => (part, None),
        };
        let step = match step {
            Some(step) => step
                .parse::<u32>()
                .ok()
                .filter(|step| *step >= 1)
                .ok_or_else(|| CRON_RANGE.to_string())?,
            None => 1,
        };
        let (start, end) = if body == "*" {
            (min, max)
        } else if let Some((start, end)) = body.split_once('-') {
            let start = cron_value(start, min, max, names)?;
            let end = cron_value(end, min, max, names)?;
            if start > end {
                return Err(CRON_RANGE.into());
            }
            (start, end)
        } else {
            let single = cron_value(body, min, max, names)?;
            // `a/n` is not one of the five shapes: only `*/n` and `a-b/n` take a step.
            if step != 1 {
                return Err(CRON_RANGE.into());
            }
            (single, single)
        };
        let mut value = start;
        while value <= end {
            values.insert(value);
            value += step;
        }
    }
    Ok(values)
}

/// The minutes of an hour a cron fires on, from its minute field.
fn cron_minutes(field: &str) -> Result<BTreeSet<u32>, String> {
    cron_field(field, 0, 59, &[])
}

/// `true` when two fires are closer than five minutes, or more than twelve fire in an hour.
/// Only the minute field can make an hourly schedule fire more often than hourly; a set with a
/// gap under five minutes (including the wrap from the last minute to the first) is refused.
fn fires_too_often(minutes: &BTreeSet<u32>) -> bool {
    if minutes.len() > 12 {
        return true;
    }
    let values: Vec<u32> = minutes.iter().copied().collect();
    let adjacently_too_close = values.windows(2).any(|pair| pair[1] - pair[0] < 5);
    let wrap_too_close = match (values.first(), values.last()) {
        (Some(first), Some(last)) if values.len() > 1 => (60 - last) + first < 5,
        _ => false,
    };
    adjacently_too_close || wrap_too_close
}

/// The schedule rules of the loader: five fields, in range, no `@daily` shortcut, no seconds,
/// and never more often than every five minutes. `Err` is the sentence the caller sees.
pub fn validate_cron(cron: &str) -> Result<(), String> {
    parse_cron(cron).map(|_| ())
}

/// A parsed cron: the values each field names. The preview walks it (#223); `validate_cron` is
/// this parser's verdict.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CronSchedule {
    minutes: BTreeSet<u32>,
    hours: BTreeSet<u32>,
    days: BTreeSet<u32>,
    months: BTreeSet<u32>,
    weekdays: BTreeSet<u32>,
}

/// Parse and validate in one place, so the preview and the create route cannot drift: the field
/// sets, the `7` = Sunday spelling, and the same sentences.
pub(crate) fn parse_cron(cron: &str) -> Result<CronSchedule, String> {
    let fields: Vec<&str> = cron.split_whitespace().collect();
    if fields.len() != 5 {
        return Err(CRON_FIELDS.into());
    }
    let minutes = cron_minutes(fields[0])?;
    let hours = cron_field(fields[1], 0, 23, &[])?;
    let days = cron_field(fields[2], 1, 31, &[])?;
    let months = cron_field(fields[3], 1, 12, &MONTH_NAMES)?;
    let mut weekdays = cron_field(fields[4], 0, 7, &WEEKDAY_NAMES)?;
    if weekdays.remove(&7) {
        weekdays.insert(0);
    }
    if fires_too_often(&minutes) {
        return Err(CRON_TOO_OFTEN.into());
    }
    Ok(CronSchedule {
        minutes,
        hours,
        days,
        months,
        weekdays,
    })
}

/// The next `count` times the schedule fires in `zone`, strictly after `now`.
///
/// Walks the local days the cron names (at most 366 of them, so a schedule that can never fire —
/// `0 0 31 2 *` — answers fewer runs instead of spinning), then their hours and minutes. Like
/// croniter, a day matches when both day fields are restricted and either matches, and when one
/// of them is unrestricted and the other matches. A wall-clock time the zone skips at a DST jump
/// does not exist and is not a run; a wall-clock time that happens twice (the clocks going back)
/// is answered with its first occurrence.
pub(crate) fn next_runs(
    schedule: &CronSchedule,
    zone: Tz,
    count: usize,
    now: DateTime<Utc>,
) -> Vec<DateTime<Tz>> {
    let mut runs = Vec::with_capacity(count);
    // `*` and any expression that selects every day mean the same thing; the dom/dow rule only
    // cares whether a field actually restricts the day.
    let day_restricted = schedule.days.len() < 31;
    let weekday_restricted = schedule.weekdays.len() < 7;
    let today = now.with_timezone(&zone).date_naive();
    for offset in 0..=366 {
        if runs.len() == count {
            break;
        }
        let Some(day) = today.checked_add_days(Days::new(offset)) else {
            break;
        };
        if !schedule.months.contains(&day.month()) {
            continue;
        }
        let day_of_month = schedule.days.contains(&day.day());
        let day_of_week = schedule
            .weekdays
            .contains(&day.weekday().num_days_from_sunday());
        let matches = if day_restricted && weekday_restricted {
            day_of_month || day_of_week
        } else {
            day_of_month && day_of_week
        };
        if !matches {
            continue;
        }
        for hour in &schedule.hours {
            for minute in &schedule.minutes {
                let Some(local) = day.and_hms_opt(*hour, *minute, 0) else {
                    continue;
                };
                let fires_at = match zone.from_local_datetime(&local) {
                    LocalResult::None => continue,
                    LocalResult::Single(fires_at) => fires_at,
                    LocalResult::Ambiguous(first, _) => first,
                };
                if fires_at.with_timezone(&Utc) > now {
                    runs.push(fires_at);
                    if runs.len() == count {
                        return runs;
                    }
                }
            }
        }
    }
    runs
}

/// The validated schedule: the cron text and the IANA zone, as they go into the resource.
pub(crate) fn validate_schedule(
    schedule: Option<&ScheduleRequest>,
) -> Result<Option<(String, String)>, String> {
    let Some(schedule) = schedule else {
        return Ok(None);
    };
    let cron = schedule.cron.trim();
    validate_cron(cron)?;
    let timezone = schedule.timezone.trim();
    if Tz::from_str(timezone).is_err() {
        return Err("unknown timezone".into());
    }
    Ok(Some((cron.to_string(), timezone.to_string())))
}
