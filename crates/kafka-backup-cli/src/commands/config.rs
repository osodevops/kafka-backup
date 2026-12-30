use anyhow::{Context, Result};

/// Expand `${VAR}` patterns in a string with environment variable values.
///
/// Unset variables are replaced with an empty string. Literal `${...}`
/// sequences that should not be expanded are not common in YAML configs,
/// so this simple approach is sufficient.
pub fn expand_env_vars(input: &str) -> String {
    let mut result = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();

    while let Some(ch) = chars.next() {
        if ch == '$' && chars.peek() == Some(&'{') {
            chars.next(); // consume '{'
            let mut var_name = String::new();
            for c in chars.by_ref() {
                if c == '}' {
                    break;
                }
                var_name.push(c);
            }
            match std::env::var(&var_name) {
                Ok(val) => result.push_str(&val),
                Err(_) => {
                    tracing::warn!(
                        "Environment variable '{}' is not set, using empty string",
                        var_name
                    );
                }
            }
        } else {
            result.push(ch);
        }
    }

    result
}

/// Parse a config YAML string, logging a warning for every key that the
/// config schema does not recognize (they would otherwise be silently
/// ignored — e.g. a typo like `fetch_max_bytez` doing nothing).
pub fn parse_config(
    config_content: &str,
) -> kafka_backup_core::Result<kafka_backup_core::config::Config> {
    let (config, ignored) =
        kafka_backup_core::config::Config::from_yaml_with_warnings(config_content)?;
    for path in &ignored {
        tracing::warn!("Ignoring unknown config key `{path}` — check for typos; see https://kafkabackup.com/reference/config-yaml");
    }
    Ok(config)
}

/// Used when neither `--backup-id` nor the configuration file has a backup
/// ID (issue #194).
pub const BACKUP_ID_ENV: &str = "BACKUP_ID";

/// The backup ID in `BACKUP_ID`, if any.
pub fn backup_id_from_env() -> Option<String> {
    std::env::var(BACKUP_ID_ENV)
        .ok()
        .filter(|id| !id.is_empty())
}

/// Read a backup or restore configuration file. The backup ID is the
/// `--backup-id` flag, else the `backup_id` of the file, else `BACKUP_ID`.
///
/// The variable never overrides the file: strimzi-backup-operator sets it in
/// every job pod, also for incremental backups, whose configuration names the
/// one backup set that every run continues.
pub async fn load(
    config_path: &str,
    backup_id: Option<&str>,
) -> Result<kafka_backup_core::config::Config> {
    let content = tokio::fs::read_to_string(config_path)
        .await
        .with_context(|| format!("Failed to read config file: {config_path}"))?;
    let content = fill_backup_id(expand_env_vars(&content), backup_id)?;
    let mut config = parse_config(&content).map_err(explain_missing_backup_id)?;
    override_backup_id(&mut config.backup_id, backup_id);
    Ok(config)
}

/// Add the backup ID to a configuration that has none, so that it parses. A
/// file that has one is returned as it is: parse errors then keep pointing
/// at its lines.
pub fn fill_backup_id(content: String, flag: Option<&str>) -> Result<String> {
    let Some(id) = flag.map(str::to_string).or_else(backup_id_from_env) else {
        return Ok(content);
    };
    match serde_yaml::from_str(&content) {
        Ok(serde_yaml::Value::Mapping(mut root)) if !root.contains_key("backup_id") => {
            tracing::info!("Using backup_id '{id}': the configuration file has none");
            root.insert("backup_id".into(), id.into());
            Ok(serde_yaml::to_string(&root)?)
        }
        // Not a mapping, or not YAML: the parser reports it.
        _ => Ok(content),
    }
}

/// Apply `--backup-id` to the ID a configuration file has.
pub fn override_backup_id(current: &mut String, flag: Option<&str>) {
    let Some(id) = flag.filter(|id| id != current) else {
        return;
    };
    tracing::info!(
        "Using backup_id '{id}' from --backup-id instead of '{current}' from the configuration file"
    );
    *current = id.to_string();
}

pub fn explain_missing_backup_id(error: impl Into<anyhow::Error>) -> anyhow::Error {
    let error = error.into();
    if format!("{error:#}").contains("missing field `backup_id`") {
        return error
            .context("No backup ID: set backup_id in the file, or use --backup-id or BACKUP_ID");
    }
    error
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_expand_known_var() {
        std::env::set_var("TEST_EXPAND_USER", "alice");
        let result = expand_env_vars("user: ${TEST_EXPAND_USER}");
        assert_eq!(result, "user: alice");
        std::env::remove_var("TEST_EXPAND_USER");
    }

    #[test]
    fn test_expand_unknown_var() {
        std::env::remove_var("CERTAINLY_NOT_SET_12345");
        let result = expand_env_vars("pass: ${CERTAINLY_NOT_SET_12345}");
        assert_eq!(result, "pass: ");
    }

    #[test]
    fn test_no_vars() {
        let input = "plain text without variables";
        assert_eq!(expand_env_vars(input), input);
    }

    #[test]
    fn test_multiple_vars() {
        std::env::set_var("TEST_EXPAND_A", "hello");
        std::env::set_var("TEST_EXPAND_B", "world");
        let result = expand_env_vars("${TEST_EXPAND_A} ${TEST_EXPAND_B}");
        assert_eq!(result, "hello world");
        std::env::remove_var("TEST_EXPAND_A");
        std::env::remove_var("TEST_EXPAND_B");
    }

    #[test]
    fn parse_config_accepts_the_oauth_binding_and_rejects_unknown_keys_in_it() {
        let yaml = r#"
mode: backup
backup_id: b
source:
  bootstrap_servers: ["localhost:9092"]
  security:
    security_protocol: SASL_SSL
    sasl_mechanism: OAUTHBEARER
    oauth:
      provider: idp
storage:
  backend: filesystem
  path: /tmp/b
oauth:
  providers:
    idp: { type: file, path: /var/run/token }
"#;
        let config = parse_config(yaml).unwrap();
        assert_eq!(
            config.source.unwrap().security.oauth.unwrap().provider,
            "idp"
        );

        // A provider setting in the binding is an error, not an ignored line.
        let misplaced = yaml.replace(
            "      provider: idp\n",
            "      provider: idp\n      token_endpoint_url: https://idp/token\n",
        );
        let err = parse_config(&misplaced).unwrap_err().to_string();
        assert!(err.contains("token_endpoint_url"), "{err}");
    }

    #[test]
    fn test_dollar_without_brace_unchanged() {
        let result = expand_env_vars("price is $5");
        assert_eq!(result, "price is $5");
    }
}
