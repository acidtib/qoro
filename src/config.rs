use std::env;
use std::fmt;
use std::time::Duration;

pub const DEFAULT_PORT: u16 = 8787;
pub const DEFAULT_MAX_BODY_BYTES: usize = 32 * 1024 * 1024;
pub const DEFAULT_BODY_TIMEOUT_SECS: u64 = 30;
pub const DEFAULT_CONNECT_TIMEOUT_SECS: u64 = 10;
pub const DEFAULT_READ_TIMEOUT_SECS: u64 = 300;

#[derive(Debug, Clone)]
pub struct Config {
    pub port: u16,
    pub max_body_bytes: usize,
    pub body_timeout: Duration,
    pub connect_timeout: Duration,
    pub read_timeout: Duration,
    pub diagnostics: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError {
    message: String,
}

impl ConfigError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ConfigError {}

impl Config {
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(env_value)
    }

    fn from_lookup<F>(lookup: F) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Result<Option<String>, ConfigError>,
    {
        let port = parse_u16("PROXY_PORT", DEFAULT_PORT, &lookup)?;
        let max_body_bytes = parse_usize("PROXY_MAX_BODY_BYTES", DEFAULT_MAX_BODY_BYTES, &lookup)?;
        let body_timeout_secs = parse_u64(
            "PROXY_BODY_TIMEOUT_SECS",
            DEFAULT_BODY_TIMEOUT_SECS,
            &lookup,
        )?;
        let connect_timeout_secs = parse_u64(
            "PROXY_CONNECT_TIMEOUT_SECS",
            DEFAULT_CONNECT_TIMEOUT_SECS,
            &lookup,
        )?;
        let read_timeout_secs = parse_u64(
            "PROXY_READ_TIMEOUT_SECS",
            DEFAULT_READ_TIMEOUT_SECS,
            &lookup,
        )?;
        let diagnostics = parse_bool("PROXY_DIAGNOSTICS", false, &lookup)?;

        let config = Self {
            port,
            max_body_bytes,
            body_timeout: Duration::from_secs(body_timeout_secs),
            connect_timeout: Duration::from_secs(connect_timeout_secs),
            read_timeout: Duration::from_secs(read_timeout_secs),
            diagnostics,
        };
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.port == 0 {
            return Err(ConfigError::new("PROXY_PORT must be between 1 and 65535"));
        }
        if self.max_body_bytes == 0 {
            return Err(ConfigError::new(
                "PROXY_MAX_BODY_BYTES must be greater than 0",
            ));
        }
        if self.body_timeout.is_zero() {
            return Err(ConfigError::new(
                "PROXY_BODY_TIMEOUT_SECS must be greater than 0",
            ));
        }
        if self.connect_timeout.is_zero() {
            return Err(ConfigError::new(
                "PROXY_CONNECT_TIMEOUT_SECS must be greater than 0",
            ));
        }
        if self.read_timeout.is_zero() {
            return Err(ConfigError::new(
                "PROXY_READ_TIMEOUT_SECS must be greater than 0",
            ));
        }
        Ok(())
    }
}

fn env_value(name: &str) -> Result<Option<String>, ConfigError> {
    match env::var(name) {
        Ok(value) => {
            let trimmed = value.trim();
            if trimmed.is_empty() {
                return Err(ConfigError::new(format!("{name} must not be empty")));
            }
            Ok(Some(trimmed.to_owned()))
        }
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => {
            Err(ConfigError::new(format!("{name} must be valid UTF-8")))
        }
    }
}

fn parse_u16<F>(name: &str, default: u16, lookup: &F) -> Result<u16, ConfigError>
where
    F: Fn(&str) -> Result<Option<String>, ConfigError>,
{
    let Some(value) = lookup(name)? else {
        return Ok(default);
    };
    let parsed = value
        .parse::<u16>()
        .map_err(|_| ConfigError::new(format!("{name} must be an integer between 1 and 65535")))?;
    if parsed == 0 {
        return Err(ConfigError::new(format!(
            "{name} must be between 1 and 65535"
        )));
    }
    Ok(parsed)
}

fn parse_usize<F>(name: &str, default: usize, lookup: &F) -> Result<usize, ConfigError>
where
    F: Fn(&str) -> Result<Option<String>, ConfigError>,
{
    let Some(value) = lookup(name)? else {
        return Ok(default);
    };
    value
        .parse::<usize>()
        .map_err(|_| ConfigError::new(format!("{name} must be a positive integer")))
}

fn parse_u64<F>(name: &str, default: u64, lookup: &F) -> Result<u64, ConfigError>
where
    F: Fn(&str) -> Result<Option<String>, ConfigError>,
{
    let Some(value) = lookup(name)? else {
        return Ok(default);
    };
    value
        .parse::<u64>()
        .map_err(|_| ConfigError::new(format!("{name} must be a positive integer")))
}

fn parse_bool<F>(name: &str, default: bool, lookup: &F) -> Result<bool, ConfigError>
where
    F: Fn(&str) -> Result<Option<String>, ConfigError>,
{
    let Some(value) = lookup(name)? else {
        return Ok(default);
    };
    match value.to_ascii_lowercase().as_str() {
        "true" | "1" => Ok(true),
        "false" | "0" => Ok(false),
        _ => Err(ConfigError::new(format!("{name} must be true or false"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn map_lookup<'a>(
        values: &'a HashMap<&'a str, &'a str>,
    ) -> impl Fn(&str) -> Result<Option<String>, ConfigError> + 'a {
        move |name| match values.get(name) {
            Some(value) => {
                let trimmed = value.trim();
                if trimmed.is_empty() {
                    Err(ConfigError::new(format!("{name} must not be empty")))
                } else {
                    Ok(Some(trimmed.to_owned()))
                }
            }
            None => Ok(None),
        }
    }

    #[test]
    fn validate_rejects_zero_values() {
        let mut config = Config {
            port: 8787,
            max_body_bytes: 1,
            body_timeout: Duration::from_secs(1),
            connect_timeout: Duration::from_secs(1),
            read_timeout: Duration::from_secs(1),
            diagnostics: false,
        };
        assert!(config.validate().is_ok());

        config.port = 0;
        assert!(config.validate().is_err());

        config.port = 8787;
        config.max_body_bytes = 0;
        assert!(config.validate().is_err());

        config.max_body_bytes = 1;
        config.body_timeout = Duration::ZERO;
        assert!(config.validate().is_err());

        config.body_timeout = Duration::from_secs(1);
        config.connect_timeout = Duration::ZERO;
        assert!(config.validate().is_err());

        config.connect_timeout = Duration::from_secs(1);
        config.read_timeout = Duration::ZERO;
        assert!(config.validate().is_err());
    }

    #[test]
    fn from_lookup_uses_defaults_and_parses_overrides() {
        let empty = HashMap::new();
        let defaults = Config::from_lookup(map_lookup(&empty)).expect("defaults");
        assert_eq!(defaults.port, DEFAULT_PORT);
        assert_eq!(defaults.max_body_bytes, DEFAULT_MAX_BODY_BYTES);
        assert_eq!(
            defaults.body_timeout,
            Duration::from_secs(DEFAULT_BODY_TIMEOUT_SECS)
        );
        assert_eq!(
            defaults.connect_timeout,
            Duration::from_secs(DEFAULT_CONNECT_TIMEOUT_SECS)
        );
        assert_eq!(
            defaults.read_timeout,
            Duration::from_secs(DEFAULT_READ_TIMEOUT_SECS)
        );
        assert!(!defaults.diagnostics);

        let overrides = HashMap::from([
            ("PROXY_PORT", " 9001 "),
            ("PROXY_MAX_BODY_BYTES", "1024"),
            ("PROXY_BODY_TIMEOUT_SECS", "15"),
            ("PROXY_CONNECT_TIMEOUT_SECS", "5"),
            ("PROXY_READ_TIMEOUT_SECS", "60"),
            ("PROXY_DIAGNOSTICS", "1"),
        ]);
        let parsed = Config::from_lookup(map_lookup(&overrides)).expect("overrides");
        assert_eq!(parsed.port, 9001);
        assert_eq!(parsed.max_body_bytes, 1024);
        assert_eq!(parsed.body_timeout, Duration::from_secs(15));
        assert_eq!(parsed.connect_timeout, Duration::from_secs(5));
        assert_eq!(parsed.read_timeout, Duration::from_secs(60));
        assert!(parsed.diagnostics);
    }

    #[test]
    fn from_lookup_rejects_invalid_values() {
        for (key, value) in [
            ("PROXY_PORT", "0"),
            ("PROXY_PORT", "65536"),
            ("PROXY_PORT", "abc"),
            ("PROXY_PORT", "   "),
            ("PROXY_MAX_BODY_BYTES", "0"),
            ("PROXY_MAX_BODY_BYTES", "-1"),
            ("PROXY_BODY_TIMEOUT_SECS", "0"),
            ("PROXY_CONNECT_TIMEOUT_SECS", "0"),
            ("PROXY_READ_TIMEOUT_SECS", "0"),
            ("PROXY_DIAGNOSTICS", "yes"),
        ] {
            let values = HashMap::from([(key, value)]);
            assert!(
                Config::from_lookup(map_lookup(&values)).is_err(),
                "expected error for {key}={value:?}"
            );
        }
    }
}
