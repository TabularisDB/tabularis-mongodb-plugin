//! AWS credentials for IAM authentication.

use aws_config::profile::{ProfileFileCredentialsProvider, ProfileFileRegionProvider};
use aws_config::provider_config::ProviderConfig;
use aws_config::Region;
use aws_credential_types::provider::error::CredentialsError;
use aws_credential_types::provider::{future, ProvideCredentials, SharedCredentialsProvider};
use aws_credential_types::Credentials;
use std::error::Error;
use std::time::{Duration, SystemTime};
use tokio::sync::Mutex;

/// Credentials this close to expiring are requested again.
const EXPIRY_MARGIN: Duration = Duration::from_secs(300);

/// A profile can call AWS or run a program. The plugin serves one request at a
/// time, so none of that may hold up the others forever.
const PROFILE_TIMEOUT: Duration = Duration::from_secs(60);

/// Who signs the login. No `Debug`: it can hold secrets.
#[derive(Clone, PartialEq, Eq, Hash)]
pub enum AwsIdentity {
    /// A named profile, which also covers IAM Identity Center, AssumeRole and
    /// `credential_process`.
    Profile(String),
    Temporary {
        access_key_id: String,
        secret_access_key: String,
        session_token: String,
    },
}

/// The provider the driver asks for credentials each time it opens a
/// connection. A first request runs here, where a failure can be explained.
pub async fn credentials(identity: &AwsIdentity) -> Result<SharedCredentialsProvider, String> {
    let profile = match identity {
        AwsIdentity::Temporary {
            access_key_id,
            secret_access_key,
            session_token,
        } => {
            return Ok(SharedCredentialsProvider::new(Credentials::new(
                access_key_id,
                secret_access_key,
                Some(session_token.clone()),
                None,
                "tabularis",
            )))
        }
        AwsIdentity::Profile(name) => ProfileCredentials {
            name: name.clone(),
            last: Mutex::new(None),
        },
    };
    profile
        .load()
        .await
        .map_err(|error| profile_error(&profile.name, &error))?;
    Ok(SharedCredentialsProvider::new(profile))
}

/// Reads the profile from scratch on every request, so a new
/// `aws sso login` or an edited profile works without a restart.
async fn read_profile(name: &str) -> Result<Credentials, CredentialsError> {
    // STS needs a region to assume a role; any region works for that.
    let region = aws_config::meta::region::RegionProviderChain::first_try(
        ProfileFileRegionProvider::builder()
            .profile_name(name)
            .build(),
    )
    .or_else(Region::new("us-east-1"))
    .region()
    .await;
    // The profile's own provider, not the default chain: there AWS_* variables
    // of the environment would win over the profile the user chose.
    ProfileFileCredentialsProvider::builder()
        .configure(&ProviderConfig::default().with_region(region))
        .profile_name(name)
        .build()
        .provide_credentials()
        .await
}

/// Keeps the credentials of a profile until they are about to expire, so that
/// opening several connections does not call AWS for each of them.
#[derive(Debug)]
struct ProfileCredentials {
    name: String,
    last: Mutex<Option<Credentials>>,
}

impl ProfileCredentials {
    async fn load(&self) -> Result<Credentials, CredentialsError> {
        let mut last = self.last.lock().await;
        if let Some(credentials) = last.as_ref().filter(|credentials| is_fresh(credentials)) {
            return Ok(credentials.clone());
        }
        let credentials = tokio::time::timeout(PROFILE_TIMEOUT, read_profile(&self.name))
            .await
            .map_err(|_| CredentialsError::provider_timed_out(PROFILE_TIMEOUT))??;
        *last = Some(credentials.clone());
        Ok(credentials)
    }
}

impl ProvideCredentials for ProfileCredentials {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        future::ProvideCredentials::new(self.load())
    }
}

/// Credentials without an expiry may have been rotated in the profile file, so
/// they are read again each time.
fn is_fresh(credentials: &Credentials) -> bool {
    credentials
        .expiry()
        .is_some_and(|expiry| expiry > SystemTime::now() + EXPIRY_MARGIN)
}

fn profile_error(name: &str, error: &CredentialsError) -> String {
    // The SDK keeps the reason in the innermost cause.
    let mut cause: &dyn Error = error;
    while let Some(source) = cause.source() {
        cause = source;
    }
    format!("{}\n\n{cause}", profile_hint(name))
}

pub fn profile_hint(name: &str) -> String {
    format!(
        "Cannot get AWS credentials from profile '{name}'. If it uses IAM Identity Center, run \
         `aws sso login --profile {name}` (or its source profile) and try again."
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn expiring_in(seconds: u64) -> Credentials {
        let expiry = SystemTime::now() + Duration::from_secs(seconds);
        Credentials::new("id", "secret", None, Some(expiry), "test")
    }

    #[test]
    fn credentials_are_reused_until_they_are_about_to_expire() {
        assert!(is_fresh(&expiring_in(3600)));
        assert!(!is_fresh(&expiring_in(60)));
        assert!(!is_fresh(&Credentials::new(
            "id", "secret", None, None, "test"
        )));
    }

    #[test]
    fn an_unknown_profile_is_named_in_the_error() {
        let identity = AwsIdentity::Profile("tabularis-missing-profile".to_string());
        let error = tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(credentials(&identity))
            .err()
            .unwrap();
        assert!(error.contains("tabularis-missing-profile"), "{error}");
        assert!(error.contains("aws sso login"), "{error}");
    }
}
