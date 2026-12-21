use std::str::FromStr;
use std::sync::LazyLock;

use tracing::{Level, event, info, warn};

use super::ByteSize;
#[cfg(not(target_family = "wasm"))]
use super::TemplatedPathBuf;

#[cfg(not(feature = "elevated_information_level"))]
pub const INFORMATION_LOG_LEVEL: Level = Level::DEBUG;
#[cfg(feature = "elevated_information_level")]
pub const INFORMATION_LOG_LEVEL: Level = Level::INFO;

/// A trait to control how a value is parsed from an environment string or other config source
/// if it's present. Also provides serialization back to a string representation that
/// roundtrips with `parse_user_value`.
pub trait ParsableConfigValue: std::fmt::Debug + Sized {
    fn parse_user_value(value: &str) -> Option<Self>;

    /// Why `parse_user_value` rejects `value`, for the warning about a bad environment value.
    /// `None` when the type has nothing more specific to say than "cannot be parsed".
    fn parse_failure_reason(_value: &str) -> Option<String> {
        None
    }

    /// Serialize this value to a string that can be parsed back via `parse_user_value`.
    fn to_config_string(&self) -> String;

    /// Try to update this value in place from a string. Returns true on success.
    /// The default implementation delegates to `parse_user_value`, but types like
    /// `ConfigEnum` override this to use context-aware validation.
    fn try_update_in_place(&mut self, value: &str) -> bool {
        if let Some(v) = Self::parse_user_value(value) {
            *self = v;
            true
        } else {
            false
        }
    }

    /// Parse the value, returning the default if it can't be parsed or the string is empty.
    /// Issue a warning if it can't be parsed.
    fn parse_config_value(variable_name: &str, value: Option<String>, default: Self) -> Self {
        match value {
            Some(v) => match Self::parse_user_value(&v) {
                Some(v) => {
                    info!("Config: {variable_name} = {v:?} (user set)");
                    v
                },
                None => {
                    let reason = Self::parse_failure_reason(&v).unwrap_or_else(|| "cannot be parsed".to_owned());
                    warn!("Ignoring {variable_name}={v:?} ({reason}); using the default {default:?}.");
                    info!("Config: {variable_name} = {default:?} (default due to parse error)");
                    default
                },
            },
            None => {
                event!(INFORMATION_LOG_LEVEL, "Config: {variable_name} = {default:?} (default)");
                default
            },
        }
    }
}

/// Most values work with the FromStr implementation, but we want to override the behavior for some types
/// (e.g. `Option<T>` and `bool`) to have custom parsing behavior.
pub trait FromStrParseable: FromStr + std::fmt::Debug + std::fmt::Display {}

impl<T: FromStrParseable> ParsableConfigValue for T {
    fn parse_user_value(value: &str) -> Option<Self> {
        value.parse::<T>().ok()
    }

    fn to_config_string(&self) -> String {
        self.to_string()
    }
}

// Implement FromStrParseable for all the base types where the FromStr parsing method just works.
impl FromStrParseable for usize {}
impl FromStrParseable for u8 {}
impl FromStrParseable for u16 {}
impl FromStrParseable for u32 {}
impl FromStrParseable for u64 {}
impl FromStrParseable for isize {}
impl FromStrParseable for i8 {}
impl FromStrParseable for i16 {}
impl FromStrParseable for i32 {}
impl FromStrParseable for i64 {}
impl FromStrParseable for f32 {}
impl FromStrParseable for f64 {}
impl FromStrParseable for String {}

/// `ByteSize` displays in rounded SI units (e.g. `1.235MB`), so `to_config_string` falls back to the exact
/// byte count whenever the displayed form would not parse back to the same value.
impl ParsableConfigValue for ByteSize {
    fn parse_user_value(value: &str) -> Option<Self> {
        value.parse::<ByteSize>().ok()
    }

    fn to_config_string(&self) -> String {
        let display = self.to_string();
        if display.parse::<ByteSize>().is_ok_and(|parsed| parsed == *self) {
            display
        } else {
            self.as_u64().to_string()
        }
    }
}

/// Special handling for bool:
/// - true: "1","true","t","yes","y","on"  -> true
/// - false: "0","false","f","no","n","off" -> false
pub(crate) fn parse_bool_value(value: &str) -> Option<bool> {
    let t = value.trim().to_ascii_lowercase();

    match t.as_str() {
        "0" | "false" | "f" | "no" | "n" | "off" => Some(false),
        "1" | "true" | "t" | "yes" | "y" | "on" => Some(true),
        _ => None,
    }
}

impl ParsableConfigValue for bool {
    fn parse_user_value(value: &str) -> Option<Self> {
        parse_bool_value(value)
    }

    fn to_config_string(&self) -> String {
        if *self { "true" } else { "false" }.to_owned()
    }
}

/// Enable `Option<T>` to allow the default value to be None if nothing is set and appear as
/// Some(Value) if the user specifies the value.
impl<T: ParsableConfigValue> ParsableConfigValue for Option<T> {
    fn parse_user_value(value: &str) -> Option<Self> {
        if value.trim().is_empty() {
            return Some(None);
        }
        T::parse_user_value(value).map(Some)
    }

    fn parse_failure_reason(value: &str) -> Option<String> {
        T::parse_failure_reason(value)
    }

    fn to_config_string(&self) -> String {
        match self {
            Some(v) => v.to_config_string(),
            None => String::new(),
        }
    }
}

/// Parse a duration such as `"500ms"`, `"30s"`, `"2m30s"`, `"1h 30m"`, `"14d"` or `"PT5S"`.
///
/// Uses jiff's own `Span` parser, which accepts its "friendly" format (e.g. `"1.5s"`, `"2 hours"`)
/// and ISO 8601 durations. Days and weeks count as 24 hours and 7 days. Months, years, negative
/// durations and unit-less numbers (except a bare `"0"`) are rejected.
pub fn parse_duration(value: &str) -> Result<std::time::Duration, String> {
    let value = value.trim();
    if value == "0" {
        return Ok(std::time::Duration::ZERO);
    }
    let span: jiff::Span = value.parse().map_err(|e| format!("invalid duration {value:?}: {e}"))?;
    if span.get_years() != 0 || span.get_months() != 0 {
        return Err(format!("invalid duration {value:?}: months and years are not supported; use days or weeks"));
    }
    let duration = span
        .to_duration(jiff::SpanRelativeTo::days_are_24_hours())
        .map_err(|e| format!("invalid duration {value:?}: {e}"))?;
    std::time::Duration::try_from(duration).map_err(|e| format!("invalid duration {value:?}: {e}"))
}

/// Implement proper parsing for Duration types as well.
///
/// Accepts suffixes such as ns, us, ms, s, m, h, d and w; see [`parse_duration`] for the full format.
impl ParsableConfigValue for std::time::Duration {
    fn parse_user_value(value: &str) -> Option<Self> {
        parse_duration(value).ok()
    }

    fn parse_failure_reason(value: &str) -> Option<String> {
        parse_duration(value).err()
    }

    fn to_config_string(&self) -> String {
        let total_ms = self.as_millis();
        if self.subsec_nanos() == 0 {
            format!("{}s", self.as_secs())
        } else if self.subsec_nanos().is_multiple_of(1_000_000) {
            format!("{total_ms}ms")
        } else if self.subsec_nanos().is_multiple_of(1_000) {
            format!("{}us", self.as_micros())
        } else {
            format!("{}ns", self.as_nanos())
        }
    }
}

#[cfg(not(target_family = "wasm"))]
impl ParsableConfigValue for TemplatedPathBuf {
    fn parse_user_value(value: &str) -> Option<Self> {
        Some(Self::new(value))
    }

    fn to_config_string(&self) -> String {
        self.template_string()
    }
}

#[macro_export]
macro_rules! test_configurable_constants {
    ($(
        $(#[$meta:meta])*
        ref $name:ident : $type:ty = $value:expr;
    )+) => {
        $(
            $(#[$meta])*
            pub static $name: ::std::sync::LazyLock<$type> = ::std::sync::LazyLock::new(|| {
                #[cfg(debug_assertions)]
                {
                    let default_value = $value;
                    let env_var_name = concat!("HF_XET_", stringify!($name));
                    let maybe_env_value = ::std::env::var(env_var_name).ok();
                    <$type as $crate::configuration_utils::ParsableConfigValue>::parse_config_value(
                        env_var_name,
                        maybe_env_value,
                        default_value,
                    )
                }
                #[cfg(not(debug_assertions))]
                {
                    $value
                }
            });
        )+
    };
}

// Used only by the expansions of `test_set_constants!` and `test_set_config!`.
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use ctor as ctor_reexport;

#[cfg(all(feature = "test-utils", not(doctest)))]
/// A macro for **tests** that sets `HF_XET_<CONSTANT_NAME>` to `$value` **before**
/// the constant is initialized, and then checks that the constant actually picks up
/// that value. If the constant was already accessed (thus initialized), or if it
/// doesn't match after being set, this macro panics.
///
/// Typically you would document *the macro itself* here, rather than placing
/// doc comments above each call to `test_set_constants!`, because it doesn't
/// define a new item.
///
/// # Example
/// ```rust
/// use xet_runtime::{test_configurable_constants, test_set_constants};
/// test_configurable_constants! {
///    /// Target chunk size
///    ref CHUNK_TARGET_SIZE: u64 = 1024;
///
///    /// Max Chunk size, only adjustable in testing mode.
///    ref MAX_CHUNK_SIZE: u64 = 4096;
/// }
///
/// test_set_constants! {
///    CHUNK_TARGET_SIZE = 2048;
/// }
/// assert_eq!(*CHUNK_TARGET_SIZE, 2048);
/// ```
#[macro_export]
macro_rules! test_set_constants {
    ($(
        $var_name:ident = $val:expr;
    )+) => {
        // `#[ctor]` expands to `::ctor::...` by default, which would require every caller to depend on `ctor`.
        // `crate_path` points it at xet_runtime's re-export, so enabling `xet-runtime/test-utils` is enough.
        #[$crate::configuration_utils::ctor_reexport::ctor(
            unsafe,
            crate_path = $crate::configuration_utils::ctor_reexport
        )]
        fn set_constants_on_load() {
            $(
                let val = $val;
                let val_str = format!("{val:?}");

                // Construct the environment variable name, e.g. "HF_XET_MAX_NUM_CHUNKS"
                let env_name = concat!("HF_XET_", stringify!($var_name));

                // Set the environment
                unsafe {
                    std::env::set_var(env_name, &val_str);
                }

                // Force the lazy initialization now:
                let actual_value = *$var_name;

                if format!("{actual_value:?}") != val_str {
                    panic!(
                        "test_set_constants! failed: wanted {} to be {:?}, but got {:?}",
                        stringify!($var_name),
                        val,
                        actual_value
                    );
                }
                eprintln!("> Set {} to {:?}",
                        stringify!($var_name),
                        val);
            )+
        }
    }
}

#[cfg(all(feature = "test-utils", not(doctest)))]
/// A macro for **tests** that sets config group environment variables **before**
/// XetContext is initialized. The environment variables follow the pattern
/// `HF_XET_{GROUP_NAME}_{FIELD_NAME}`.
///
/// This macro uses `ctor` to run on module load, ensuring environment variables
/// are set before any config values are read.
///
/// # Example
/// ```rust
/// use xet_runtime::config::XetConfig;
/// use xet_runtime::test_set_config;
///
/// test_set_config! {
///     data {
///         max_concurrent_uploads = 16;
///         max_concurrent_downloads = 20;
///     }
///     client {
///         upload_reporting_block_size = 1024000;
///     }
/// }
///
/// // Now XetConfig::new() will pick up these values
/// let config = XetConfig::new();
/// assert_eq!(config.data.max_concurrent_uploads, 16);
/// ```
#[macro_export]
macro_rules! test_set_config {
    ($(
        $group_name:ident {
            $(
                $field_name:ident = $val:expr;
            )+
        }
    )+) => {
        // `#[ctor]` expands to `::ctor::...` by default, which would require every caller to depend on `ctor`.
        // `crate_path` points it at xet_runtime's re-export, so enabling `xet-runtime/test-utils` is enough.
        #[$crate::configuration_utils::ctor_reexport::ctor(
            unsafe,
            crate_path = $crate::configuration_utils::ctor_reexport
        )]
        fn set_config_on_load() {
            $(
                let group_name_upper = stringify!($group_name).to_uppercase();
                $(
                    let val = $val;
                    let val_str = format!("{val:?}");
                    let field_name_upper = stringify!($field_name).to_uppercase();

                    // Construct the environment variable name: HF_XET_{GROUP_NAME}_{FIELD_NAME}
                    let env_name = format!("HF_XET_{}_{}", group_name_upper, field_name_upper);

                    // Set the environment
                    unsafe {
                        std::env::set_var(&env_name, &val_str);
                    }

                    eprintln!("> Set config {}.{} to {:?} (env: {})",
                            stringify!($group_name),
                            stringify!($field_name),
                            val,
                            env_name);
                )+
            )+
        }
    }
}

fn get_high_performance_flag() -> bool {
    if let Ok(val) = std::env::var("HF_XET_HIGH_PERFORMANCE") {
        parse_bool_value(&val).unwrap_or(false)
    } else if let Ok(val) = std::env::var("HF_XET_HP") {
        parse_bool_value(&val).unwrap_or(false)
    } else {
        false
    }
}

/// To set the high performance mode to true, set either of the following environment variables to 1 or true:
///  - HF_XET_HIGH_PERFORMANCE
///  - HF_XET_HP
pub static HIGH_PERFORMANCE: LazyLock<bool> = LazyLock::new(get_high_performance_flag);

#[inline]
pub fn is_high_performance() -> bool {
    *HIGH_PERFORMANCE
}

/// `huggingface_hub` environment variables that suppress client telemetry regardless of
/// `HF_XET_TELEMETRY_ENABLED`: the same variables `huggingface_hub` checks before sending its own
/// telemetry (`constants.HF_HUB_DISABLE_TELEMETRY` and `constants.HF_HUB_OFFLINE`).
///
/// Temporary: lets an hf-xet release honor these opt-outs without waiting on a `huggingface_hub`
/// release. Remove once `huggingface_hub` sets `telemetry.enabled` on the `XetConfig` it passes to
/// `XetSession`.
pub(crate) const TELEMETRY_OPT_OUT_VARS: &[&str] = &[
    "HF_HUB_DISABLE_TELEMETRY",
    "DISABLE_TELEMETRY",
    "DO_NOT_TRACK",
    "HF_HUB_OFFLINE",
    "TRANSFORMERS_OFFLINE",
];

/// Whether any of [`TELEMETRY_OPT_OUT_VARS`] is set to a truthy value.
///
/// The value must parse as truthy, so `HF_HUB_OFFLINE=0` leaves telemetry on. Not memoized: it is
/// read each time a `XetConfig` is built, so a process that changes the variables sees the change.
pub(crate) fn telemetry_opted_out() -> bool {
    TELEMETRY_OPT_OUT_VARS
        .iter()
        .any(|name| std::env::var(name).ok().and_then(|v| parse_bool_value(&v)).unwrap_or(false))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn assert_roundtrip<T: ParsableConfigValue + PartialEq + std::fmt::Debug>(value: T) {
        let s = value.to_config_string();
        let restored = T::parse_user_value(&s).unwrap_or_else(|| {
            panic!("Failed to parse config string '{s}' back into {:?}", std::any::type_name::<T>())
        });
        assert_eq!(value, restored);
    }

    macro_rules! assert_roundtrips {
        ($($value:expr),+ $(,)?) => {
            $(assert_roundtrip($value);)+
        };
    }

    #[test]
    fn test_roundtrip_numeric_primitives() {
        assert_roundtrips!(
            0usize,
            42usize,
            usize::MAX,
            0u8,
            255u8,
            0u16,
            65535u16,
            0u32,
            123456u32,
            0u64,
            u64::MAX,
            0isize,
            -42isize,
            isize::MAX,
            -128i8,
            127i8,
            -32768i16,
            32767i16,
            0i32,
            -123456i32,
            0i64,
            i64::MIN,
            0.0f32,
            3.14f32,
            -1.5f32,
            0.0f64,
            std::f64::consts::PI,
            -1e10f64
        );
    }

    #[test]
    fn test_roundtrip_bool_and_string() {
        assert_roundtrips!(true, false, String::new(), "hello world".to_owned(), "http://localhost:8080".to_owned());
    }

    #[test]
    fn test_roundtrip_byte_size() {
        assert_roundtrips!(
            ByteSize::new(0),
            ByteSize::new(1000),
            ByteSize::new(1_000_000),
            ByteSize::new(8_000_000),
            ByteSize::new(10_000_000_000),
            ByteSize::new(1_234_567),
            ByteSize::new(1_000_000_001),
            ByteSize::new(999_999),
            ByteSize::new(u32::MAX as u64)
        );
    }

    #[test]
    fn test_roundtrip_duration() {
        assert_roundtrips!(
            Duration::from_secs(0),
            Duration::from_secs(60),
            Duration::from_secs(120),
            Duration::from_millis(200),
            Duration::from_millis(3000),
            Duration::from_secs(360),
            Duration::from_micros(123),
            Duration::from_nanos(123)
        );
    }

    #[test]
    fn test_roundtrip_option_some() {
        assert_roundtrips!(Some(42usize), Some("hello".to_owned()));
    }

    #[test]
    fn test_roundtrip_option_none_string() {
        let none_val: Option<String> = None;
        let s = none_val.to_config_string();
        assert_eq!(s, "");
    }

    #[test]
    fn test_parse_option_empty_string_as_none() {
        assert_eq!(Option::<String>::parse_user_value(""), Some(None));
        assert_eq!(Option::<String>::parse_user_value("   "), Some(None));
        assert_eq!(Option::<usize>::parse_user_value(""), Some(None));
    }

    #[test]
    fn test_parse_bool_values() {
        for value in ["1", "true", "t", "T", "yes", "y", "on", " On "] {
            assert_eq!(bool::parse_user_value(value), Some(true), "{value}");
        }
        for value in ["0", "false", "f", "F", "no", "n", "off"] {
            assert_eq!(bool::parse_user_value(value), Some(false), "{value}");
        }
        for value in ["2", "", "   "] {
            assert_eq!(bool::parse_user_value(value), None, "{value:?}");
        }
    }

    #[cfg(not(target_family = "wasm"))]
    #[test]
    fn test_roundtrip_templated_path_buf() {
        let path = TemplatedPathBuf::new("/some/simple/path");
        let s = path.to_config_string();
        assert_eq!(s, "/some/simple/path");
        let restored = TemplatedPathBuf::parse_user_value(&s).unwrap();
        assert_eq!(path.template_string(), restored.template_string());
    }

    #[test]
    fn parse_duration_accepts_jiff_formats() {
        let cases = [
            ("0", Duration::ZERO),
            (" 0 ", Duration::ZERO),
            ("0s", Duration::ZERO),
            ("500ms", Duration::from_millis(500)),
            ("1 msec", Duration::from_millis(1)),
            ("10us", Duration::from_micros(10)),
            ("5ns", Duration::from_nanos(5)),
            ("3secs", Duration::from_secs(3)),
            (" 5s ", Duration::from_secs(5)),
            ("2m30s", Duration::from_secs(150)),
            ("15min", Duration::from_secs(900)),
            ("1h 30m", Duration::from_secs(5400)),
            ("1h30m", Duration::from_secs(5400)),
            ("2hrs", Duration::from_secs(7200)),
            ("1d", Duration::from_secs(86_400)),
            ("1day 2h", Duration::from_secs(93_600)),
            ("14d", Duration::from_secs(14 * 86_400)),
            ("2 weeks", Duration::from_secs(14 * 86_400)),
            ("1w", Duration::from_secs(7 * 86_400)),
            ("1.5s", Duration::from_millis(1500)),
            ("PT5S", Duration::from_secs(5)),
            ("P1DT2H", Duration::from_secs(93_600)),
        ];
        for (input, expected) in cases {
            assert_eq!(parse_duration(input), Ok(expected), "{input:?}");
        }
    }

    #[test]
    fn parse_duration_rejects_invalid_values() {
        for input in [
            "",
            "00",
            "0.0",
            "-0",
            "120",
            "-1s",
            "abc",
            "5 parsecs",
            "1month",
            "1M",
            "1y",
        ] {
            assert!(parse_duration(input).is_err(), "{input:?}");
        }
    }

    #[test]
    fn parse_duration_explains_rejected_months_and_years() {
        for input in ["1month", "1y", "P1M", "1y 2d"] {
            let err = parse_duration(input).unwrap_err();
            assert!(err.ends_with("months and years are not supported; use days or weeks"), "{err}");
        }
    }

    #[test]
    fn duration_parse_failure_reason_comes_from_parse_duration() {
        assert_eq!(Duration::parse_failure_reason("1month"), parse_duration("1month").err());
        assert_eq!(Option::<Duration>::parse_failure_reason("-1s"), parse_duration("-1s").err());
        assert_eq!(Duration::parse_failure_reason("5s"), None);
        assert_eq!(usize::parse_failure_reason("abc"), None);
    }
}
