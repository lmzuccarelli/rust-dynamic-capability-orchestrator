//! Small operator/developer CLI for DCO configuration and diagnostics.

use dco_deploy::{DeploymentConfig, RuntimeRole, CURRENT_CONFIG_VERSION};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum CliError {
    #[error("usage error: {0}")]
    Usage(String),
    #[error(transparent)]
    Config(#[from] dco_deploy::ConfigError),
}

pub fn run(args: &[String]) -> Result<String, CliError> {
    match args {
        [] => Ok(help()),
        [command] if command == "help" || command == "--help" || command == "-h" => Ok(help()),
        [command] if command == "version" || command == "--version" => Ok(format!(
            "dcoctl {}\nconfig_version={CURRENT_CONFIG_VERSION}",
            env!("CARGO_PKG_VERSION")
        )),
        [group, action, path] if group == "config" && action == "validate" => {
            let config = DeploymentConfig::from_path(path)?;
            Ok(format!(
                "valid {} config: {}",
                role_label(config.role),
                config.service_name
            ))
        }
        [group, action, path] if group == "config" && action == "show" => {
            let config = DeploymentConfig::from_path(path)?;
            Ok(config.to_json_pretty()?)
        }
        _ => Err(CliError::Usage(help())),
    }
}

fn role_label(role: RuntimeRole) -> &'static str {
    match role {
        RuntimeRole::Coordinator => "coordinator",
        RuntimeRole::Worker => "worker",
    }
}

fn help() -> String {
    [
        "dcoctl — DCO operator/developer CLI",
        "",
        "Usage:",
        "  dcoctl help",
        "  dcoctl version",
        "  dcoctl config validate <path>",
        "  dcoctl config show <path>",
    ]
    .join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn deploy_file(name: &str) -> String {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../deploy")
            .join(name)
            .display()
            .to_string()
    }

    #[test]
    fn validates_reference_configs() {
        let output = run(&[
            "config".to_owned(),
            "validate".to_owned(),
            deploy_file("coordinator.json"),
        ])
        .unwrap();
        assert!(output.contains("valid coordinator config"));

        let output = run(&[
            "config".to_owned(),
            "validate".to_owned(),
            deploy_file("worker.json"),
        ])
        .unwrap();
        assert!(output.contains("valid worker config"));
    }

    #[test]
    fn show_and_version_work() {
        let output = run(&[
            "config".to_owned(),
            "show".to_owned(),
            deploy_file("worker.json"),
        ])
        .unwrap();
        assert!(output.contains("\"role\": \"worker\""));
        assert!(run(&["version".to_owned()])
            .unwrap()
            .contains("config_version=1"));
    }

    #[test]
    fn unknown_command_is_usage_error() {
        assert!(matches!(run(&["nope".to_owned()]), Err(CliError::Usage(_))));
    }
}
