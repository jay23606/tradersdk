//! Credentials that cannot leak through a log line.

use std::fmt;

/// A secret string. `Debug` hides it and there is no `Display`.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Secret(String);

impl Secret {
    /// Wrap a secret.
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// The value, to sign or to send. Never log it.
    pub fn expose(&self) -> &str {
        &self.0
    }

    /// Whether the secret is empty.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.0.is_empty() {
            "<empty>"
        } else {
            "<redacted>"
        })
    }
}

impl From<String> for Secret {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for Secret {
    fn from(value: &str) -> Self {
        Self(value.to_string())
    }
}

/// An API key of an exchange account.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Credentials {
    /// API key, or the wallet address on Hyperliquid.
    pub api_key: Secret,
    /// API secret, or the private key of the API wallet on Hyperliquid.
    pub api_secret: Secret,
    /// Passphrase or memo, on exchanges that issue one.
    pub passphrase: Option<Secret>,
}

impl Credentials {
    /// Credentials without a passphrase.
    pub fn new(api_key: impl Into<Secret>, api_secret: impl Into<Secret>) -> Self {
        Self {
            api_key: api_key.into(),
            api_secret: api_secret.into(),
            passphrase: None,
        }
    }

    /// Add the passphrase or the memo.
    pub fn with_passphrase(mut self, passphrase: impl Into<Secret>) -> Self {
        self.passphrase = Some(passphrase.into());
        self
    }

    /// Replace every credential found in `text`, for example when an exchange
    /// repeats the key in its error message.
    pub fn scrub(&self, mut text: String) -> String {
        let passphrase = self.passphrase.iter();
        for secret in [&self.api_key, &self.api_secret]
            .into_iter()
            .chain(passphrase)
        {
            // A very short value would match ordinary words.
            if secret.0.len() >= 6 && text.contains(&secret.0) {
                text = text.replace(&secret.0, "<redacted>");
            }
        }
        text
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_shows_no_secret() {
        let credentials = Credentials::new("key-value", "secret-value").with_passphrase("phrase-1");
        let text = format!("{credentials:?}");
        for secret in ["key-value", "secret-value", "phrase-1"] {
            assert!(!text.contains(secret), "{text}");
        }
    }

    #[test]
    fn scrub_removes_credentials_from_a_message() {
        let credentials = Credentials::new("key-value", "secret-value");
        assert_eq!(
            credentials.scrub("invalid key key-value".into()),
            "invalid key <redacted>"
        );
        assert_eq!(credentials.scrub("invalid key".into()), "invalid key");
    }
}
