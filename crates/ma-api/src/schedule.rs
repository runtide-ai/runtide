// SPDX-License-Identifier: Apache-2.0

//! Strict 5-field POSIX cron parsing and IANA timezone occurrence scheduling.

use jiff::civil::{Date, DateTime};
use jiff::tz::TimeZone;
use time::OffsetDateTime;

const MONTH_NAMES: &[(&str, u32)] = &[
    ("JAN", 1),
    ("FEB", 2),
    ("MAR", 3),
    ("APR", 4),
    ("MAY", 5),
    ("JUN", 6),
    ("JUL", 7),
    ("AUG", 8),
    ("SEP", 9),
    ("OCT", 10),
    ("NOV", 11),
    ("DEC", 12),
];

const DOW_NAMES: &[(&str, u32)] = &[
    ("SUN", 0),
    ("MON", 1),
    ("TUE", 2),
    ("WED", 3),
    ("THU", 4),
    ("FRI", 5),
    ("SAT", 6),
];

struct FieldSpec {
    label: &'static str,
    min: u32,
    max: u32,
    names: &'static [(&'static str, u32)],
    sunday_seven: bool,
}

/// A validated 5-field POSIX cron schedule bound to an IANA timezone.
#[derive(Debug, Clone)]
pub struct CronSchedule {
    expression: String,
    timezone_name: String,
    timezone: TimeZone,
    minutes: u64,
    hours: u64,
    days_of_month: u64,
    months: u64,
    days_of_week: u64,
    dom_any: bool,
    dow_any: bool,
}

impl CronSchedule {
    /// Parses and validates a 5-field POSIX cron expression and IANA timezone.
    pub fn parse(expression: &str, timezone: &str) -> Result<Self, String> {
        let trimmed = expression.trim_matches(|character: char| character.is_ascii_whitespace());
        if trimmed.is_empty() || trimmed.chars().count() > 256 {
            return Err("schedule expression must be 1-256 characters".to_owned());
        }
        if !trimmed.is_ascii() {
            return Err("schedule expression contains unsupported characters".to_owned());
        }
        if timezone.is_empty() || timezone.chars().count() > 255 {
            return Err("schedule timezone must be 1-255 characters".to_owned());
        }
        let tz = TimeZone::get(timezone)
            .map_err(|_| format!("schedule timezone {timezone:?} is not a valid IANA timezone"))?;
        let fields: Vec<&str> = trimmed.split_ascii_whitespace().collect();
        if fields.len() != 5 {
            return Err(
                "schedule expression must have exactly 5 fields (minute hour day-of-month month day-of-week)"
                    .to_owned(),
            );
        }
        for field in &fields {
            if field.contains(['?', '#']) || field.starts_with('@') {
                return Err("extended cron syntax is not supported".to_owned());
            }
        }
        let minute_spec = FieldSpec {
            label: "minute",
            min: 0,
            max: 59,
            names: &[],
            sunday_seven: false,
        };
        let hour_spec = FieldSpec {
            label: "hour",
            min: 0,
            max: 23,
            names: &[],
            sunday_seven: false,
        };
        let dom_spec = FieldSpec {
            label: "day-of-month",
            min: 1,
            max: 31,
            names: &[],
            sunday_seven: false,
        };
        let month_spec = FieldSpec {
            label: "month",
            min: 1,
            max: 12,
            names: MONTH_NAMES,
            sunday_seven: false,
        };
        let dow_spec = FieldSpec {
            label: "day-of-week",
            min: 0,
            max: 7,
            names: DOW_NAMES,
            sunday_seven: true,
        };
        let minutes = parse_field(fields[0], &minute_spec)?;
        let hours = parse_field(fields[1], &hour_spec)?;
        let days_of_month = parse_field(fields[2], &dom_spec)?;
        let months = parse_field(fields[3], &month_spec)?;
        let days_of_week = parse_field(fields[4], &dow_spec)?;
        Ok(Self {
            expression: trimmed.to_owned(),
            timezone_name: timezone.to_owned(),
            timezone: tz,
            minutes,
            hours,
            days_of_month,
            months,
            days_of_week,
            dom_any: fields[2] == "*",
            dow_any: fields[4] == "*",
        })
    }

    /// Returns the normalized cron expression.
    #[must_use]
    pub fn expression(&self) -> &str {
        &self.expression
    }

    /// Returns the validated IANA timezone name.
    #[must_use]
    pub fn timezone(&self) -> &str {
        &self.timezone_name
    }

    /// Returns up to `count` occurrences strictly after `after`.
    #[must_use]
    pub fn next_runs(&self, after: OffsetDateTime, count: usize) -> Vec<OffsetDateTime> {
        if count == 0 {
            return Vec::new();
        }
        let Some(mut date) = self.local_date(after) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for _ in 0..3660 {
            self.collect_day(date, after, None, &mut out);
            if out.len() >= count {
                out.sort_unstable();
                out.dedup();
                out.truncate(count);
                return out;
            }
            let Ok(next) = date.tomorrow() else {
                break;
            };
            date = next;
        }
        out.sort_unstable();
        out.dedup();
        out.truncate(count);
        out
    }

    /// Returns up to `limit` occurrences in `(after, until]` in ascending order.
    #[must_use]
    pub fn occurrences_between(
        &self,
        after: OffsetDateTime,
        until: OffsetDateTime,
        limit: usize,
    ) -> Vec<OffsetDateTime> {
        if limit == 0 || until <= after {
            return Vec::new();
        }
        let (Some(mut date), Some(end_date)) = (self.local_date(after), self.local_date(until))
        else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for _ in 0..3660 {
            if date > end_date {
                break;
            }
            self.collect_day(date, after, Some(until), &mut out);
            if out.len() >= limit {
                break;
            }
            let Ok(next) = date.tomorrow() else {
                break;
            };
            date = next;
        }
        out.sort_unstable();
        out.dedup();
        out.truncate(limit);
        out
    }

    fn local_date(&self, instant: OffsetDateTime) -> Option<Date> {
        let timestamp = jiff::Timestamp::from_second(instant.unix_timestamp()).ok()?;
        Some(timestamp.to_zoned_datetime(self.timezone.clone()).date())
    }

    fn collect_day(
        &self,
        date: Date,
        after: OffsetDateTime,
        until: Option<OffsetDateTime>,
        out: &mut Vec<OffsetDateTime>,
    ) {
        if !self.matches_date(date) {
            return;
        }
        for hour in 0..24u32 {
            if !has_bit(self.hours, hour) {
                continue;
            }
            for minute in 0..60u32 {
                if !has_bit(self.minutes, minute) {
                    continue;
                }
                let (Ok(hour), Ok(minute)) = (i8::try_from(hour), i8::try_from(minute)) else {
                    continue;
                };
                let civil = date.at(hour, minute, 0, 0);
                let Some(occurrence) = self.resolve_local(civil) else {
                    continue;
                };
                if occurrence <= after {
                    continue;
                }
                if let Some(until) = until
                    && occurrence > until
                {
                    continue;
                }
                out.push(occurrence);
            }
        }
    }

    fn matches_date(&self, date: Date) -> bool {
        let month = u32::try_from(date.month()).unwrap_or(0);
        let day = u32::try_from(date.day()).unwrap_or(0);
        if !has_bit(self.months, month) {
            return false;
        }
        let dom_match = has_bit(self.days_of_month, day);
        let dow_match = has_bit(
            self.days_of_week,
            u32::try_from(date.weekday().to_sunday_zero_offset()).unwrap_or(0),
        );
        match (self.dom_any, self.dow_any) {
            (true, true) => true,
            (true, false) => dow_match,
            (false, true) => dom_match,
            (false, false) => dom_match || dow_match,
        }
    }

    fn resolve_local(&self, civil: DateTime) -> Option<OffsetDateTime> {
        let zoned = civil.to_zoned_datetime(self.timezone.clone()).ok()?;
        // Literal wall-clock matching: a civil time the zone never shows (DST gap) has no
        // occurrence. A repeated civil time (DST fold) resolves to its first occurrence.
        if zoned.datetime() != civil {
            return None;
        }
        OffsetDateTime::from_unix_timestamp(zoned.timestamp().as_second()).ok()
    }
}

/// Parses and validates a cron schedule, requiring at least one upcoming run.
pub fn parse_schedule(expression: &str, timezone: &str) -> Result<CronSchedule, String> {
    let schedule = CronSchedule::parse(expression, timezone)?;
    let now = OffsetDateTime::now_utc();
    if schedule.next_runs(now, 1).is_empty() {
        return Err("deployment schedule has no upcoming runs".to_owned());
    }
    Ok(schedule)
}

fn parse_field(raw: &str, spec: &FieldSpec) -> Result<u64, String> {
    if raw.is_empty() {
        return Err(format!("{} field must not be empty", spec.label));
    }
    let mut bits = 0u64;
    for part in raw.split(',') {
        if part.is_empty() {
            return Err(format!("{} field has an empty list entry", spec.label));
        }
        let (base, step) = match part.split_once('/') {
            Some((base, step)) => {
                if step.is_empty() || step.contains('/') {
                    return Err(format!("{} field has an invalid step", spec.label));
                }
                if !step.bytes().all(|byte| byte.is_ascii_digit()) {
                    return Err(format!("{} field step must be an integer", spec.label));
                }
                let parsed = step
                    .parse::<u32>()
                    .map_err(|_| format!("{} field step must be an integer", spec.label))?;
                if parsed == 0 {
                    return Err(format!("{} field step must be positive", spec.label));
                }
                (base, Some(parsed))
            }
            None => (part, None),
        };
        let (start, end) = if base == "*" {
            (spec.min, spec.max)
        } else if let Some((start_text, end_text)) = base.split_once('-') {
            let start = parse_value(start_text, spec)?;
            let end = parse_value(end_text, spec)?;
            if end < start {
                return Err(format!("{} field range is descending", spec.label));
            }
            (start, end)
        } else {
            let value = parse_value(base, spec)?;
            if step.is_some() {
                (value, spec.max)
            } else {
                (value, value)
            }
        };
        let step = step.unwrap_or(1);
        let mut value = start;
        while value <= end {
            let index = if spec.sunday_seven && value == 7 {
                0
            } else {
                value
            };
            bits |= 1u64 << index;
            match value.checked_add(step) {
                Some(next) => value = next,
                None => break,
            }
        }
    }
    if bits == 0 {
        return Err(format!("{} field matches no values", spec.label));
    }
    Ok(bits)
}

fn parse_value(raw: &str, spec: &FieldSpec) -> Result<u32, String> {
    if raw.is_empty() {
        return Err(format!("{} field has an empty value", spec.label));
    }
    if raw.bytes().all(|byte| byte.is_ascii_digit())
        && let Ok(value) = raw.parse::<u32>()
    {
        if value < spec.min || value > spec.max {
            return Err(format!(
                "{} field value {value} is out of range {}..{}",
                spec.label, spec.min, spec.max
            ));
        }
        return Ok(value);
    }
    let upper = raw.to_ascii_uppercase();
    if let Some((_, value)) = spec.names.iter().find(|(name, _)| *name == upper) {
        return Ok(*value);
    }
    Err(format!("{} field value {raw:?} is invalid", spec.label))
}

fn has_bit(bits: u64, index: u32) -> bool {
    bits & (1u64 << index) != 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use time::Duration;

    fn utc(value: &str) -> OffsetDateTime {
        OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339)
            .expect("timestamp")
    }

    #[test]
    fn parses_five_field_expressions_and_rejects_extended_syntax() {
        assert!(CronSchedule::parse("0 9 * * 1-5", "America/Los_Angeles").is_ok());
        assert!(CronSchedule::parse("*/15 0-6 * JAN-MAR MON", "UTC").is_ok());
        assert!(CronSchedule::parse("0 9 * JUL WED", "UTC").is_ok());
        assert!(CronSchedule::parse("0 9 * * WED-FRI", "UTC").is_ok());
        for bad in [
            "",
            "0 9 * *",
            "0 0 9 * * *",
            "0 9 * * * 2026",
            "0 9 L * *",
            "0 9 * * ?",
            "0 9 ? * 1#2",
            "@daily",
            "60 9 * * *",
            "0 9 32 * *",
            "0 9 * 13 *",
            "0 9 * * 8",
            "0 9 * * 5-1",
            "0 9 * * */0",
        ] {
            assert!(
                CronSchedule::parse(bad, "UTC").is_err(),
                "{bad} should be rejected"
            );
        }
        assert!(CronSchedule::parse("0 9 * * *", "Not/AZone").is_err());
        assert!(CronSchedule::parse("0 9 * * *", "").is_err());
    }

    #[test]
    fn next_runs_respect_timezone_and_dst() {
        let schedule = CronSchedule::parse("0 9 * * 1-5", "America/Los_Angeles").expect("schedule");
        let after = utc("2026-03-06T20:00:00Z");
        let runs = schedule.next_runs(after, 5);
        let formatted: Vec<String> = runs.iter().map(|value| ma_api_format(*value)).collect();
        assert_eq!(
            formatted,
            vec![
                "2026-03-09T16:00:00.000Z",
                "2026-03-10T16:00:00.000Z",
                "2026-03-11T16:00:00.000Z",
                "2026-03-12T16:00:00.000Z",
                "2026-03-13T16:00:00.000Z",
            ]
        );
    }

    fn ma_api_format(value: OffsetDateTime) -> String {
        crate::format_timestamp(value)
    }

    #[test]
    fn sunday_matches_zero_and_seven_and_posix_dow_dom_or() {
        let sunday = CronSchedule::parse("0 0 * * 7", "UTC").expect("schedule");
        let runs = sunday.next_runs(utc("2026-03-15T00:00:00Z"), 2);
        assert_eq!(ma_api_format(runs[0]), "2026-03-22T00:00:00.000Z");
        let both = CronSchedule::parse("0 0 15 * 1", "UTC").expect("schedule");
        let runs = both.next_runs(utc("2026-03-01T00:00:00Z"), 4);
        assert!(
            runs.iter()
                .any(|run| ma_api_format(*run) == "2026-03-02T00:00:00.000Z")
        );
        assert!(
            runs.iter()
                .any(|run| ma_api_format(*run) == "2026-03-15T00:00:00.000Z")
        );
    }

    #[test]
    fn occurrences_between_is_bounded_and_deduplicated() {
        let schedule = CronSchedule::parse("* * * * *", "UTC").expect("schedule");
        let after = utc("2026-03-15T10:00:30Z");
        let until = after + Duration::minutes(2);
        let runs = schedule.occurrences_between(after, until, 10);
        assert_eq!(runs.len(), 2);
        assert_eq!(ma_api_format(runs[0]), "2026-03-15T10:01:00.000Z");
        assert_eq!(ma_api_format(runs[1]), "2026-03-15T10:02:00.000Z");
    }

    #[test]
    fn impossible_dates_have_no_upcoming_runs() {
        let schedule = CronSchedule::parse("0 0 30 2 *", "UTC").expect("syntax");
        assert!(schedule.next_runs(OffsetDateTime::now_utc(), 1).is_empty());
        assert!(parse_schedule("0 0 30 2 *", "UTC").is_err());
    }
}
