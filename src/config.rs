use std::{
    env, fs,
    path::{Component, Path, PathBuf},
};

use anyhow::{Context, Result, bail, ensure};
use reqwest::{Url, header::HeaderValue};
use serde::Deserialize;
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub jmap_session_url: String,
    token_file: PathBuf,
    pub account: String,
    pub folder: String,
    pub side_chat: String,
    pub skill_name: Option<String>,
}

pub fn https_url(value: &str) -> Result<Url> {
    let url = Url::parse(value).context("invalid URL")?;
    ensure!(
        url.scheme() == "https"
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none(),
        "expected an HTTPS URL without embedded credentials or fragment"
    );
    Ok(url)
}

impl Config {
    pub fn load(path: &Path) -> Result<(Self, HeaderValue)> {
        let contents =
            fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
        // TOML's default diagnostic quotes input lines, which may contain a misplaced secret.
        let mut config: Self = toml::from_str(&contents).map_err(|e: toml::de::Error| {
            for key in [
                "jmap_session_url",
                "token_file",
                "account",
                "folder",
                "side_chat",
            ] {
                if e.message() == format!("missing field `{key}`") {
                    return anyhow::anyhow!("missing {key} in {}", path.display());
                }
            }
            let location = e
                .span()
                .map(|s| {
                    let line = 1 + contents
                        .bytes()
                        .take(s.start)
                        .filter(|b| *b == b'\n')
                        .count();
                    format!(" at line {line}")
                })
                .unwrap_or_default();
            anyhow::anyhow!(
                "invalid TOML keys or values in {}{location}",
                path.display()
            )
        })?;
        config.jmap_session_url = https_url(&config.jmap_session_url)
            .context("jmap_session_url")?
            .to_string();
        for (key, value) in [
            ("account", config.account.as_str()),
            ("folder", &config.folder),
        ]
        .into_iter()
        .chain(config.skill_name.as_deref().map(|s| ("skill_name", s)))
        {
            ensure!(
                !value.trim().is_empty() && !value.chars().any(char::is_control),
                "invalid {key}: expected nonempty single-line text"
            );
        }
        ensure!(
            config.folder.split('/').all(|p| !p.is_empty()),
            "empty folder path component"
        );
        // Muse routes by the literal session ID, including the case of its hex digits.
        Uuid::parse_str(&config.side_chat).context("invalid side_chat UUID")?;
        ensure!(
            config
                .side_chat
                .bytes()
                .all(|b| b.is_ascii_hexdigit() || b == b'-'),
            "side_chat must be a hyphenated or compact UUID"
        );
        ensure!(
            config.message("").len() + 255 <= 64 * 1024,
            "account, folder and skill_name exceed the AMuseD chat size limit"
        );

        let token_path = if config.token_file.is_absolute() {
            config.token_file.clone()
        } else {
            let mut parts = config.token_file.components();
            if !matches!(parts.next(), Some(Component::Normal(_))) || parts.next().is_some() {
                bail!("token_file must be an absolute path or a credential filename");
            }
            PathBuf::from(
                env::var_os("CREDENTIALS_DIRECTORY")
                    .filter(|dir| !dir.is_empty())
                    .context("token_file is relative but CREDENTIALS_DIRECTORY is unset")?,
            )
            .join(&config.token_file)
        };
        let secret = fs::read_to_string(&token_path)
            .with_context(|| format!("read token_file {}", token_path.display()))?;
        let token = secret.trim_end_matches(['\r', '\n']);
        ensure!(
            !token.is_empty() && token.bytes().all(|b| b.is_ascii_graphic()),
            "invalid bearer token in token_file"
        );
        let mut auth = HeaderValue::from_str(&format!("Bearer {token}"))?;
        auth.set_sensitive(true);
        Ok((config, auth))
    }

    pub fn message(&self, id: &str) -> String {
        let mut text = format!("new email {id} in {}/{}.", self.account, self.folder);
        if let Some(skill) = &self.skill_name {
            text.push_str(" Triage using ");
            text.push_str(skill);
        }
        text
    }
}
