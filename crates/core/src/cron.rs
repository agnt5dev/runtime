//! Cron expressions and their occurrences in a time zone.
//!
//! One parser serves both component crons, which the coordinator matches
//! against each UTC minute, and agent instance crons, which fire at each
//! occurrence of an expression in a named IANA time zone. The grammar is
//! five fields (minute, hour, day of month, month, day of week) of numbers,
//! `*`, ranges, steps and comma lists; day of week runs 0 to 7, with 0 and 7
//! both Sunday; and when both day fields are restricted, a day matching
//! either matches.
//!
//! Occurrences are computed only by the writers of the journal: the service
//! when a cron is set and the partition leader when it fires one. The fold
//! never computes one, since the zone rules are compiled into the binary and
//! two releases could disagree about them.

use chrono::{Datelike, NaiveDate, NaiveDateTime, Offset, TimeZone, Timelike, Utc};
use chrono_tz::Tz;

/// How far ahead the search for an occurrence looks: eight years and a day,
/// the longest gap between two occurrences any expression has. That is 29
/// February around a century year that isn't a leap year, such as 2096 to
/// 2104; any other date comes round each year. An expression with no
/// occurrence in that time, such as `0 0 30 2 *`, has none. The search skips
/// a day that doesn't match in one step, so even a full search is about
/// three thousand cheap steps.
pub const SEARCH_HORIZON_DAYS: i64 = 8 * 366 + 1;

const NANOS_PER_SECOND: i64 = 1_000_000_000;

/// A parsed five-field cron expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CronExpression {
    minutes: CronField,
    hours: CronField,
    days_of_month: CronField,
    months: CronField,
    days_of_week: CronField,
}

impl CronExpression {
    pub fn parse(expr: &str) -> Result<Self, String> {
        let parts: Vec<&str> = expr.split_whitespace().collect();
        if parts.len() != 5 {
            return Err("expected five fields: minute hour day-of-month month day-of-week".into());
        }
        Ok(Self {
            minutes: CronField::parse(parts[0], 0, 59)?,
            hours: CronField::parse(parts[1], 0, 23)?,
            days_of_month: CronField::parse(parts[2], 1, 31)?,
            months: CronField::parse(parts[3], 1, 12)?,
            days_of_week: CronField::parse(parts[4], 0, 7)?,
        })
    }

    /// Whether the UTC minute starting at `unix_secs` matches.
    pub fn matches_minute(&self, unix_secs: i64) -> bool {
        let Some(dt) = Utc.timestamp_opt(unix_secs, 0).single() else {
            return false;
        };
        self.matches_local(dt.naive_utc())
    }

    /// Whether a wall-clock minute matches, in whatever zone it is read.
    fn matches_local(&self, local: NaiveDateTime) -> bool {
        self.minutes.contains(local.minute())
            && self.hours.contains(local.hour())
            && self.matches_day(local.date())
    }

    fn matches_day(&self, date: NaiveDate) -> bool {
        if !self.months.contains(date.month()) {
            return false;
        }
        let dom_match = self.days_of_month.contains(date.day());
        let dow = date.weekday().num_days_from_sunday();
        let dow_match =
            self.days_of_week.contains(dow) || (dow == 0 && self.days_of_week.contains(7));
        match (
            self.days_of_month.is_wildcard(),
            self.days_of_week.is_wildcard(),
        ) {
            (true, true) => true,
            (true, false) => dow_match,
            (false, true) => dom_match,
            (false, false) => dom_match || dow_match,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CronField {
    min: u32,
    max: u32,
    values: Vec<bool>,
    wildcard: bool,
}

impl CronField {
    fn parse(expr: &str, min: u32, max: u32) -> Result<Self, String> {
        let mut values = vec![false; (max - min + 1) as usize];
        let mut wildcard = false;
        for item in expr.split(',') {
            let item = item.trim();
            if item.is_empty() {
                return Err("empty cron field item".into());
            }
            let (base, step) = match item.split_once('/') {
                Some((base, step)) => {
                    let step = step
                        .parse::<u32>()
                        .map_err(|_| format!("invalid step in field {expr:?}"))?;
                    if step == 0 {
                        return Err(format!("step must be greater than zero in field {expr:?}"));
                    }
                    (base, step)
                }
                None => (item, 1),
            };
            let (start, end, item_wildcard) = if base == "*" {
                (min, max, true)
            } else if let Some((start, end)) = base.split_once('-') {
                (
                    parse_field_number(start, min, max)?,
                    parse_field_number(end, min, max)?,
                    false,
                )
            } else {
                let value = parse_field_number(base, min, max)?;
                // `a/n` means every n-th value from a to the field's maximum,
                // as in cronie, Quartz and croniter; a bare `a` is one value.
                let end = if item.contains('/') { max } else { value };
                (value, end, false)
            };
            if start > end {
                return Err(format!("invalid descending range {base:?}"));
            }
            wildcard |= item_wildcard && step == 1;
            let mut value = start;
            while value <= end {
                values[(value - min) as usize] = true;
                value = match value.checked_add(step) {
                    Some(next) => next,
                    None => break,
                };
            }
        }
        Ok(Self {
            min,
            max,
            values,
            wildcard,
        })
    }

    fn contains(&self, value: u32) -> bool {
        if value < self.min || value > self.max {
            return false;
        }
        self.values[(value - self.min) as usize]
    }

    fn is_wildcard(&self) -> bool {
        self.wildcard
    }
}

fn parse_field_number(value: &str, min: u32, max: u32) -> Result<u32, String> {
    let n = value
        .parse::<u32>()
        .map_err(|_| format!("invalid cron value {value:?}"))?;
    if n < min || n > max {
        return Err(format!("cron value {n} outside range {min}-{max}"));
    }
    Ok(n)
}

/// A cron expression in a named time zone: what an instance cron fires on.
#[derive(Debug, Clone)]
pub struct CronSchedule {
    expression: CronExpression,
    zone: Tz,
}

impl CronSchedule {
    /// Parse an expression and an IANA zone name. The zone is matched as
    /// written, so `europe/berlin` is refused. The error is the reason an
    /// `INVALID_CRON` answer gives.
    pub fn new(expression: &str, zone: &str) -> Result<Self, String> {
        let expression = CronExpression::parse(expression)?;
        let zone = zone
            .parse::<Tz>()
            .map_err(|_| format!("unknown time zone {zone:?}: name an IANA zone"))?;
        Ok(Self { expression, zone })
    }

    /// The first occurrence strictly after `after_ns`, in nanoseconds since
    /// the epoch, or `None` when there is none within the search horizon.
    ///
    /// A local time the spring-forward gap skips fires at the first instant
    /// after the gap. One the fall-back night repeats fires once, at its
    /// first instant, unless the hour field is `*`: then at both.
    pub fn next_after(&self, after_ns: i64) -> Option<i64> {
        let after_secs = after_ns.div_euclid(NANOS_PER_SECOND);
        let after_local = Utc
            .timestamp_opt(after_secs, 0)
            .single()?
            .with_timezone(&self.zone)
            .naive_local();
        // A local minute can map to an instant earlier than a local minute
        // before it, on the fall-back night, so the walk starts a little
        // before `after`'s own local time and keeps the earliest instant past
        // it. Once one is found, no local minute more than the widest offset
        // change past it can map before it.
        let start = truncate_to_minute(after_local) - chrono::Duration::hours(OFFSET_MARGIN_HOURS);
        let end = after_local + chrono::Duration::days(SEARCH_HORIZON_DAYS);
        let mut best: Option<(i64, NaiveDateTime)> = None;
        let mut local = start;
        while local <= end {
            if let Some((_, found_local)) = best {
                if local > found_local + chrono::Duration::hours(OFFSET_MARGIN_HOURS) {
                    break;
                }
            }
            if !self.expression.matches_day(local.date()) {
                local = (local.date() + chrono::Duration::days(1)).and_hms_opt(0, 0, 0)?;
                continue;
            }
            if !self.expression.hours.contains(local.hour()) {
                local = truncate_to_hour(local) + chrono::Duration::hours(1);
                continue;
            }
            if self.expression.minutes.contains(local.minute()) {
                for instant in self.instants_of(local).into_iter().flatten() {
                    if instant > after_ns && best.is_none_or(|(at, _)| instant < at) {
                        best = Some((instant, local));
                    }
                }
            }
            local += chrono::Duration::minutes(1);
        }
        best.map(|(at, _)| at)
    }

    /// The occurrences after `after_ns` and up to `until_ns`: the first, the
    /// last, and how many. `None` when there are none. A fire that stands for
    /// missed or held occurrences reports this stretch.
    pub fn occurrences_between(&self, after_ns: i64, until_ns: i64) -> Option<Stretch> {
        self.walk_between(after_ns, until_ns, true).0
    }

    /// [`Self::occurrences_between`], and how many steps the walk took.
    /// `whole_days` lets it count a day with no change of UTC offset in one
    /// step; without it, every matching minute is a step, which is what a
    /// test compares the quick walk against.
    fn walk_between(
        &self,
        after_ns: i64,
        until_ns: i64,
        whole_days: bool,
    ) -> (Option<Stretch>, u64) {
        let mut steps = 0_u64;
        if until_ns <= after_ns {
            return (None, steps);
        }
        let local_of = |at_ns: i64| {
            Utc.timestamp_opt(at_ns.div_euclid(NANOS_PER_SECOND), 0)
                .single()
                .map(|at| at.with_timezone(&self.zone).naive_local())
        };
        let (Some(after_local), Some(until_local)) = (local_of(after_ns), local_of(until_ns))
        else {
            return (None, steps);
        };
        // Local minutes near either end can map across it on a transition
        // night, so the walk reaches past both and keeps the instants inside.
        let margin = chrono::Duration::hours(OFFSET_MARGIN_HOURS);
        let mut local = truncate_to_minute(after_local) - margin;
        let end = until_local + margin;
        let mut stretch: Option<Stretch> = None;
        let add = |stretch: &mut Option<Stretch>, found: Stretch| {
            *stretch = Some(match *stretch {
                None => found,
                Some(seen) => Stretch {
                    first_ns: seen.first_ns.min(found.first_ns),
                    last_ns: seen.last_ns.max(found.last_ns),
                    count: seen.count + found.count,
                },
            });
        };
        while local <= end {
            steps += 1;
            if !self.expression.matches_day(local.date()) {
                let Some(next) = (local.date() + chrono::Duration::days(1)).and_hms_opt(0, 0, 0)
                else {
                    break;
                };
                local = next;
                continue;
            }
            // A catch-up after a long outage would otherwise walk every
            // matching minute in between, each a time zone conversion, inside
            // the poll loop. A whole day inside the stretch whose offset
            // doesn't change is counted at once instead.
            if whole_days && local.time() == chrono::NaiveTime::MIN {
                if let Some(day) = self.steady_day(local.date(), after_ns, until_ns) {
                    if let Some(found) = day {
                        add(&mut stretch, found);
                    }
                    local += chrono::Duration::days(1);
                    continue;
                }
            }
            if !self.expression.hours.contains(local.hour()) {
                local = truncate_to_hour(local) + chrono::Duration::hours(1);
                continue;
            }
            if self.expression.minutes.contains(local.minute()) {
                for instant in self
                    .instants_of(local)
                    .into_iter()
                    .flatten()
                    .filter(|at| *at > after_ns && *at <= until_ns)
                {
                    add(
                        &mut stretch,
                        Stretch {
                            first_ns: instant,
                            last_ns: instant,
                            count: 1,
                        },
                    );
                }
            }
            local += chrono::Duration::minutes(1);
        }
        (stretch, steps)
    }

    /// The occurrences of a matching day as one stretch (`Some(None)` when
    /// none of its minutes match), or `None` when the day can't be counted at
    /// once: its UTC offset changes, or an occurrence of it falls outside
    /// `(after_ns, until_ns]`. Such a day is walked minute by minute.
    fn steady_day(&self, date: NaiveDate, after_ns: i64, until_ns: i64) -> Option<Option<Stretch>> {
        let offset_at = |local: NaiveDateTime| match self.zone.from_local_datetime(&local) {
            chrono::LocalResult::Single(at) => Some(at.offset().fix()),
            _ => None,
        };
        let start = date.and_hms_opt(0, 0, 0)?;
        let last_minute = date.and_hms_opt(23, 59, 0)?;
        // A zone changes its offset at most once a day, so an offset the
        // same at both ends holds all day.
        if offset_at(start)? != offset_at(last_minute)? {
            return None;
        }
        let hours: Vec<u32> = (0..24)
            .filter(|h| self.expression.hours.contains(*h))
            .collect();
        let minutes: Vec<u32> = (0..60)
            .filter(|m| self.expression.minutes.contains(*m))
            .collect();
        let (Some(first_hour), Some(last_hour), Some(first_minute), Some(last_minute)) =
            (hours.first(), hours.last(), minutes.first(), minutes.last())
        else {
            return Some(None);
        };
        let instant = |hour: u32, minute: u32| {
            self.zone
                .from_local_datetime(&date.and_hms_opt(hour, minute, 0)?)
                .single()
                .map(|at| at.timestamp() * NANOS_PER_SECOND)
        };
        let first_ns = instant(*first_hour, *first_minute)?;
        let last_ns = instant(*last_hour, *last_minute)?;
        if first_ns <= after_ns || last_ns > until_ns {
            return None;
        }
        Some(Some(Stretch {
            first_ns,
            last_ns,
            count: (hours.len() * minutes.len()) as u64,
        }))
    }

    /// The instants a matching local minute fires at. An expression that
    /// names its hours fires a minute the spring-forward gap skips at the end
    /// of the gap, and a repeated minute once, at its first instant. One with
    /// `*` in the hour field fires by matching instant: both copies of a
    /// repeated minute, and none of the skipped ones, since the hours on each
    /// side of the gap fire as usual.
    fn instants_of(&self, local: NaiveDateTime) -> [Option<i64>; 2] {
        use chrono::LocalResult;
        let ns = |at: chrono::DateTime<Tz>| Some(at.timestamp() * NANOS_PER_SECOND);
        match self.zone.from_local_datetime(&local) {
            LocalResult::Single(at) => [ns(at), None],
            LocalResult::Ambiguous(first, second) if self.expression.hours.is_wildcard() => {
                [ns(first), ns(second)]
            }
            LocalResult::Ambiguous(first, _) => [ns(first), None],
            LocalResult::None if self.expression.hours.is_wildcard() => [None, None],
            LocalResult::None => [self.end_of_gap(local), None],
        }
    }

    /// The first instant after the spring-forward gap `local` falls in: the
    /// first later local minute that exists.
    fn end_of_gap(&self, local: NaiveDateTime) -> Option<i64> {
        let mut probe = local;
        // No zone skips more than a day.
        for _ in 0..=(24 * 60) {
            probe += chrono::Duration::minutes(1);
            if let Some(at) = self.zone.from_local_datetime(&probe).earliest() {
                return Some(at.timestamp() * NANOS_PER_SECOND);
            }
        }
        None
    }
}

/// A run of occurrences: the first and last instants, in nanoseconds since
/// the epoch, and how many there are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stretch {
    pub first_ns: i64,
    pub last_ns: i64,
    pub count: u64,
}

/// Wider than any change of a zone's UTC offset at one transition.
const OFFSET_MARGIN_HOURS: i64 = 3;

fn truncate_to_minute(local: NaiveDateTime) -> NaiveDateTime {
    local
        .with_second(0)
        .and_then(|t| t.with_nanosecond(0))
        .unwrap_or(local)
}

fn truncate_to_hour(local: NaiveDateTime) -> NaiveDateTime {
    truncate_to_minute(local).with_minute(0).unwrap_or(local)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A zone's spring-forward and fall-back dates in 2026, as (month, day)
    /// pairs, or `None` for a zone without daylight saving.
    type Transitions = Option<((u32, u32), (u32, u32))>;

    fn ts(year: i32, month: u32, day: u32, hour: u32, minute: u32) -> i64 {
        Utc.with_ymd_and_hms(year, month, day, hour, minute, 0)
            .single()
            .unwrap()
            .timestamp()
    }

    fn ns(year: i32, month: u32, day: u32, hour: u32, minute: u32) -> i64 {
        ts(year, month, day, hour, minute) * NANOS_PER_SECOND
    }

    // A stretch counts each occurrence after its start and up to its end.
    #[test]
    fn a_stretch_counts_the_occurrences_in_it() {
        let schedule = CronSchedule::new("*/15 * * * *", "Asia/Kolkata").unwrap();
        // 09:00 to 10:00 IST is 03:30 to 04:30 UTC: 09:15, 09:30, 09:45, 10:00.
        let stretch = schedule
            .occurrences_between(ns(2026, 12, 11, 3, 30), ns(2026, 12, 11, 4, 30))
            .unwrap();
        assert_eq!(
            stretch,
            Stretch {
                first_ns: ns(2026, 12, 11, 3, 45),
                last_ns: ns(2026, 12, 11, 4, 30),
                count: 4,
            }
        );
        assert_eq!(
            schedule.occurrences_between(ns(2026, 12, 11, 3, 31), ns(2026, 12, 11, 3, 44)),
            None
        );
    }

    // A catch-up after a long outage counts each whole day with no change of
    // offset in one step, instead of walking its minutes, and finds what the
    // minute walk finds, across daylight-saving changes in both directions
    // and a zone that moves by half an hour.
    #[test]
    fn a_long_catch_up_counts_whole_days_without_walking_their_minutes() {
        let after = ns(2026, 9, 15, 7, 23) + 17;
        let until = ns(2026, 11, 20, 13, 41);
        for (expression, zone) in [
            ("* * * * *", "Europe/Berlin"),
            ("*/15 9-17 * * 1-5", "America/New_York"),
            ("30 2 * * *", "Europe/Berlin"),
            ("* * * * *", "Australia/Lord_Howe"),
            ("0 */6 * * *", "Asia/Kolkata"),
            ("*/7 * 1,15 * *", "America/Havana"),
        ] {
            let schedule = CronSchedule::new(expression, zone).unwrap();
            let (quick, steps) = schedule.walk_between(after, until, true);
            let (walked, _) = schedule.walk_between(after, until, false);
            assert_eq!(quick, walked, "{expression} in {zone}");
            assert!(quick.is_some(), "{expression} in {zone}");
            assert!(steps < 5_000, "{expression} in {zone} took {steps} steps");
        }
    }

    // The coordinator's parser tests, unchanged: component crons keep their
    // behavior now that both kinds of cron share this parser.
    #[test]
    fn parses_every_minute() {
        let cron = CronExpression::parse("* * * * *").unwrap();
        assert!(cron.matches_minute(ts(2026, 6, 26, 12, 34)));
    }

    #[test]
    fn matches_every_six_hours_at_minute_zero() {
        let cron = CronExpression::parse("0 */6 * * *").unwrap();
        assert!(cron.matches_minute(ts(2026, 6, 26, 12, 0)));
        assert!(!cron.matches_minute(ts(2026, 6, 26, 12, 1)));
        assert!(!cron.matches_minute(ts(2026, 6, 26, 13, 0)));
    }

    #[test]
    fn supports_ranges_steps_and_weekdays() {
        let cron = CronExpression::parse("*/15 9-17 * * 1-5").unwrap();
        assert!(cron.matches_minute(ts(2026, 6, 26, 9, 15))); // Friday
        assert!(!cron.matches_minute(ts(2026, 6, 26, 18, 0)));
        assert!(!cron.matches_minute(ts(2026, 6, 27, 9, 15))); // Saturday
    }

    #[test]
    fn a_single_start_with_a_step_repeats_to_the_field_maximum() {
        let every_five = CronExpression::parse("0/5 * * * *").unwrap();
        for minute in [0, 5, 30, 55] {
            assert!(every_five.matches_minute(ts(2026, 10, 29, 21, minute)));
        }
        assert!(!every_five.matches_minute(ts(2026, 10, 29, 21, 7)));

        let from_five = CronExpression::parse("5/15 * * * *").unwrap();
        for minute in [5, 20, 35, 50] {
            assert!(from_five.matches_minute(ts(2026, 10, 29, 21, minute)));
        }
        assert!(!from_five.matches_minute(ts(2026, 10, 29, 21, 0)));

        let every_six_hours = CronExpression::parse("0 0/6 * * *").unwrap();
        for hour in [0, 6, 12, 18] {
            assert!(every_six_hours.matches_minute(ts(2026, 10, 29, hour, 0)));
        }
        assert!(!every_six_hours.matches_minute(ts(2026, 10, 29, 3, 0)));

        // Without a step, a single value is still just that value.
        let at_five = CronExpression::parse("5 * * * *").unwrap();
        assert!(at_five.matches_minute(ts(2026, 10, 29, 21, 5)));
        assert!(!at_five.matches_minute(ts(2026, 10, 29, 21, 10)));
    }

    // EVT-44: an unknown zone, or anything but five valid fields of the
    // component crons' grammar, is refused with a reason.
    #[test]
    fn an_unknown_zone_or_a_bad_expression_is_invalid_cron() {
        assert!(CronSchedule::new("*/2 * * * *", "Asia/Kolkata").is_ok());
        for (expression, zone) in [
            ("*/2 * * * *", "Mars/Olympus"),
            // The zone is matched as written.
            ("*/2 * * * *", "asia/kolkata"),
            ("*/2 * * * *", ""),
            ("* * * *", "UTC"),
            ("* * * * * *", "UTC"),
            ("60 * * * *", "UTC"),
            ("0 24 * * *", "UTC"),
            ("0 0 0 * *", "UTC"),
            ("0 0 * 13 *", "UTC"),
            ("0 0 * * 8", "UTC"),
            ("*/0 * * * *", "UTC"),
            ("5-1 * * * *", "UTC"),
            // No names, macros or the extended characters.
            ("0 9 * * MON", "UTC"),
            ("@daily", "UTC"),
            ("0 0 L * *", "UTC"),
            ("0 0 1W * *", "UTC"),
            ("0 0 * * 1#2", "UTC"),
            ("0 0 ? * *", "UTC"),
        ] {
            let error = CronSchedule::new(expression, zone).expect_err(expression);
            assert!(!error.is_empty(), "{expression} {zone}");
        }
    }

    // EVT-45: occurrences fall on the expression's local minutes in its zone,
    // strictly after the given instant.
    #[test]
    fn the_next_occurrence_is_the_next_local_minute_that_matches() {
        // Asia/Kolkata is UTC+05:30: every even local minute is every even
        // UTC minute, and 09:00 local is 03:30 UTC.
        let every_two = CronSchedule::new("*/2 * * * *", "Asia/Kolkata").unwrap();
        assert_eq!(
            every_two.next_after(ns(2026, 12, 11, 10, 0)),
            Some(ns(2026, 12, 11, 10, 2))
        );
        assert_eq!(
            every_two.next_after(ns(2026, 12, 11, 10, 1) + 1),
            Some(ns(2026, 12, 11, 10, 2))
        );
        let nine = CronSchedule::new("0 9 * * *", "Asia/Kolkata").unwrap();
        assert_eq!(
            nine.next_after(ns(2026, 12, 11, 3, 30)),
            Some(ns(2026, 12, 12, 3, 30))
        );
        assert_eq!(
            nine.next_after(ns(2026, 12, 11, 3, 29)),
            Some(ns(2026, 12, 11, 3, 30))
        );
        // Mondays at 09:00 in Berlin, winter time (UTC+1).
        let weekly = CronSchedule::new("0 9 * * 1", "Europe/Berlin").unwrap();
        assert_eq!(
            weekly.next_after(ns(2026, 12, 11, 0, 0)),
            Some(ns(2026, 12, 14, 8, 0))
        );
    }

    // EVT-44, EVT-45: a valid yearly expression has its next occurrence
    // however far it is, up to the longest gap any expression has: a 29
    // February set in December is 444 days away, and one past 2096 is next
    // in 2104, since 2100 isn't a leap year.
    #[test]
    fn a_leap_day_expression_finds_its_next_occurrence() {
        let leap_day = CronSchedule::new("0 9 29 2 *", "UTC").unwrap();
        assert_eq!(
            leap_day.next_after(ns(2026, 12, 12, 0, 0)),
            Some(ns(2028, 2, 29, 9, 0))
        );
        assert_eq!(
            leap_day.next_after(ns(2028, 2, 29, 9, 0)),
            Some(ns(2032, 2, 29, 9, 0))
        );
        assert_eq!(
            leap_day.next_after(ns(2096, 3, 1, 0, 0)),
            Some(ns(2104, 2, 29, 9, 0))
        );
        let yearly = CronSchedule::new("30 8 1 1 *", "Europe/Berlin").unwrap();
        assert_eq!(
            yearly.next_after(ns(2026, 12, 12, 0, 0)),
            Some(ns(2027, 1, 1, 7, 30))
        );
    }

    // C2: five valid fields that never match are set with no occurrence.
    #[test]
    fn an_expression_that_never_matches_has_no_occurrence() {
        let never = CronSchedule::new("0 0 30 2 *", "UTC").unwrap();
        assert_eq!(never.next_after(ns(2026, 12, 11, 0, 0)), None);
    }

    // EVT-46: for an expression whose hour field names hours, a local time
    // the spring-forward gap skips fires at the first minute after the gap.
    #[test]
    fn a_spring_forward_occurrence_fires_at_the_end_of_the_gap() {
        // New York springs forward on 8 Mar 2026: 02:00 EST becomes 03:00
        // EDT, at 07:00 UTC, so 02:30 doesn't exist.
        let half_two = CronSchedule::new("30 2 * * *", "America/New_York").unwrap();
        assert_eq!(
            half_two.next_after(ns(2026, 3, 7, 12, 0)),
            Some(ns(2026, 3, 8, 7, 0))
        );
        // The next night is ordinary again: 02:30 EDT is 06:30 UTC.
        assert_eq!(
            half_two.next_after(ns(2026, 3, 8, 7, 0)),
            Some(ns(2026, 3, 9, 6, 30))
        );
    }

    // EVT-46: a local time the fall-back night repeats fires once, at its
    // first instant.
    #[test]
    fn a_fall_back_occurrence_fires_once_at_its_first_instant() {
        // New York falls back on 1 Nov 2026: 01:30 happens at 05:30 UTC
        // (EDT) and again at 06:30 UTC (EST).
        let half_one = CronSchedule::new("30 1 * * *", "America/New_York").unwrap();
        assert_eq!(
            half_one.next_after(ns(2026, 10, 31, 12, 0)),
            Some(ns(2026, 11, 1, 5, 30))
        );
        assert_eq!(
            half_one.next_after(ns(2026, 11, 1, 5, 30)),
            Some(ns(2026, 11, 2, 6, 30))
        );
    }

    // EVT-46: with `*` in the hour field, a cron fires at every instant whose
    // local time matches, so both copies of the repeated hour. New York falls
    // back at 02:00 EDT on 1 Nov 2026: local 01:30 is 05:30Z and 06:30Z.
    #[test]
    fn a_star_hour_cron_fires_both_copies_of_the_repeated_hour() {
        let schedule = CronSchedule::new("30 * * * *", "America/New_York").unwrap();
        assert_eq!(
            schedule.next_after(ns(2026, 11, 1, 5, 30)),
            Some(ns(2026, 11, 1, 6, 30))
        );
        assert_eq!(
            schedule.occurrences_between(ns(2026, 11, 1, 4, 0), ns(2026, 11, 1, 8, 0)),
            Some(Stretch {
                first_ns: ns(2026, 11, 1, 4, 30),
                last_ns: ns(2026, 11, 1, 7, 30),
                count: 4,
            })
        );
        // An hour named in the field still fires once, at its first instant.
        let named = CronSchedule::new("30 1 * * *", "America/New_York").unwrap();
        assert_eq!(
            named.occurrences_between(ns(2026, 11, 1, 4, 0), ns(2026, 11, 1, 8, 0)),
            Some(Stretch {
                first_ns: ns(2026, 11, 1, 5, 30),
                last_ns: ns(2026, 11, 1, 5, 30),
                count: 1,
            })
        );
    }

    // EVT-46: the spring-forward gap's minutes don't exist; occurrences it
    // moves onto the end of the gap fire there as one, with their count. New
    // York springs forward at 02:00 EST on 8 Mar 2026, to 03:00 EDT (07:00Z):
    // 02:00, 02:15, 02:30, 02:45 and 03:00 itself all land on 07:00Z.
    #[test]
    fn a_star_hour_cron_skips_the_missing_minutes() {
        // 8 Mar 2026, New York: 02:00 to 02:59 local don't exist. 01:45 is
        // followed by 03:00, which stands for itself alone.
        let schedule = CronSchedule::new("*/15 * * * *", "America/New_York").unwrap();
        assert_eq!(
            schedule.next_after(ns(2026, 3, 8, 6, 45)),
            Some(ns(2026, 3, 8, 7, 0))
        );
        assert_eq!(
            schedule.next_after(ns(2026, 3, 8, 7, 0)),
            Some(ns(2026, 3, 8, 7, 15))
        );
        assert_eq!(
            schedule
                .occurrences_between(ns(2026, 3, 8, 7, 0) - 1, ns(2026, 3, 8, 7, 0))
                .map(|stretch| stretch.count),
            Some(1)
        );
        // Lord Howe moves half an hour, 02:00 to 02:30 local (+10:30 to +11)
        // on 4 Oct 2026: 02:00 and 02:15 don't exist, and 02:30 is 15:30Z the
        // day before.
        let lord_howe = CronSchedule::new("*/15 * * * *", "Australia/Lord_Howe").unwrap();
        assert_eq!(
            lord_howe
                .occurrences_between(ns(2026, 10, 3, 15, 30) - 1, ns(2026, 10, 3, 15, 30))
                .map(|stretch| stretch.count),
            Some(1)
        );
        assert_eq!(
            lord_howe.next_after(ns(2026, 10, 3, 15, 15)),
            Some(ns(2026, 10, 3, 15, 30))
        );
    }

    // EVT-46's own example: `*/15 2 * * *` on the spring-forward night has
    // four occurrences in the missing hour, and they fire as one event at
    // 03:00 local, counting four.
    #[test]
    fn an_hour_naming_cron_joins_the_gap_into_one_event() {
        let schedule = CronSchedule::new("*/15 2 * * *", "America/New_York").unwrap();
        assert_eq!(
            schedule.next_after(ns(2026, 3, 7, 7, 45)),
            Some(ns(2026, 3, 8, 7, 0))
        );
        assert_eq!(
            schedule
                .occurrences_between(ns(2026, 3, 8, 7, 0) - 1, ns(2026, 3, 8, 7, 0))
                .map(|stretch| (stretch.first_ns, stretch.last_ns, stretch.count)),
            Some((ns(2026, 3, 8, 7, 0), ns(2026, 3, 8, 7, 0), 4))
        );
        // The next night is ordinary: 02:00 local is 06:00Z.
        assert_eq!(
            schedule.next_after(ns(2026, 3, 8, 7, 0)),
            Some(ns(2026, 3, 9, 6, 0))
        );
    }

    // EVT-62 across daylight-saving changes: an hourly `30 * * * *` cron fires
    // 24 times every local day of 2026, except 23 on the spring-forward night
    // and 25 on the fall-back night, on each zone's own dates, northern and
    // southern hemisphere and Chatham's 02:45 change among them. A zone with
    // no daylight saving fires 24 times every day.
    #[test]
    fn an_hourly_cron_follows_each_zones_daylight_saving() {
        use chrono::TimeZone;
        let table: [(&str, Transitions); 5] = [
            ("Asia/Kolkata", None),
            ("Europe/London", Some(((3, 29), (10, 25)))),
            ("America/New_York", Some(((3, 8), (11, 1)))),
            ("Australia/Sydney", Some(((10, 4), (4, 5)))),
            ("Pacific/Chatham", Some(((9, 27), (4, 5)))),
        ];
        for (zone, transitions) in table {
            let schedule = CronSchedule::new("30 * * * *", zone).unwrap();
            let tz: Tz = zone.parse().unwrap();
            let start = tz
                .with_ymd_and_hms(2026, 1, 1, 0, 0, 0)
                .unwrap()
                .timestamp()
                * NANOS_PER_SECOND;
            let mut per_day = std::collections::BTreeMap::new();
            let mut at = start - 1;
            while let Some(next) = schedule.next_after(at) {
                let local = chrono::DateTime::from_timestamp_nanos(next).with_timezone(&tz);
                if local.year() > 2026 {
                    break;
                }
                assert_eq!(local.minute(), 30, "{zone}: {local}");
                *per_day.entry((local.month(), local.day())).or_insert(0) += 1;
                at = next;
            }
            assert_eq!(per_day.len(), 365, "{zone}");
            for (day, count) in per_day {
                let expected = match transitions {
                    Some((spring, _)) if day == spring => 23,
                    Some((_, fall)) if day == fall => 25,
                    _ => 24,
                };
                assert_eq!(count, expected, "{zone} on {day:?}");
            }
        }
    }

    // EVT-62: a daily 09:00 cron fires at 09:00 local on every day of 2026 in
    // eight zones, half-hour and quarter-hour offsets and Lord Howe's
    // half-hour shift among them, and at the instants worked out by hand from
    // each zone's offset in January and July.
    #[test]
    fn local_time_is_honored_across_zones() {
        // Zone, then 15 Jan and 15 Jul 2026 at 09:00 local, in UTC, as
        // (day, hour, minute).
        type Utc = (u32, u32, u32);
        let table: [(&str, Utc, Utc); 8] = [
            ("UTC", (15, 9, 0), (15, 9, 0)),
            ("Asia/Kolkata", (15, 3, 30), (15, 3, 30)),
            ("Asia/Kathmandu", (15, 3, 15), (15, 3, 15)),
            ("America/New_York", (15, 14, 0), (15, 13, 0)),
            ("America/St_Johns", (15, 12, 30), (15, 11, 30)),
            ("Europe/London", (15, 9, 0), (15, 8, 0)),
            ("Australia/Lord_Howe", (14, 22, 0), (14, 22, 30)),
            ("Pacific/Chatham", (14, 19, 15), (14, 20, 15)),
        ];
        for (zone, (jan_day, jan_h, jan_m), (jul_day, jul_h, jul_m)) in table {
            let schedule = CronSchedule::new("0 9 * * *", zone).unwrap();
            let tz: Tz = zone.parse().unwrap();
            assert_eq!(
                schedule.next_after(ns(2026, 1, jan_day, jan_h, jan_m) - 1),
                Some(ns(2026, 1, jan_day, jan_h, jan_m)),
                "{zone} in January"
            );
            assert_eq!(
                schedule.next_after(ns(2026, 7, jul_day, jul_h, jul_m) - 1),
                Some(ns(2026, 7, jul_day, jul_h, jul_m)),
                "{zone} in July"
            );
            // Every day of the year, once, at 09:00 local.
            let mut at = ns(2025, 12, 30, 0, 0);
            let mut day = NaiveDate::from_ymd_opt(2025, 12, 31).unwrap();
            let mut fired = 0;
            while day < NaiveDate::from_ymd_opt(2026, 12, 31).unwrap() {
                at = schedule.next_after(at).unwrap();
                let local = Utc
                    .timestamp_opt(at / NANOS_PER_SECOND, 0)
                    .unwrap()
                    .with_timezone(&tz)
                    .naive_local();
                if local.date() < NaiveDate::from_ymd_opt(2026, 1, 1).unwrap() {
                    continue;
                }
                day = day.succ_opt().unwrap();
                assert_eq!(local.date(), day, "{zone}");
                assert_eq!((local.hour(), local.minute()), (9, 0), "{zone} on {day}");
                fired += 1;
            }
            assert_eq!(fired, 365, "{zone}");
        }
    }
}
