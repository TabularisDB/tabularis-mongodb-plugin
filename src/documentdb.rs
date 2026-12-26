//! The Amazon DocumentDB connection profile.
//!
//! DocumentDB speaks the MongoDB protocol but needs settings a MongoDB URI does
//! not carry by default: TLS with Amazon's certificate authorities, and no
//! retryable writes. The profile fills in what the connection string leaves
//! out; anything written there wins.

use crate::aws::{self, AwsIdentity};
use crate::legacy;
use crate::tunnel::{Mode, Proxy, Route};
use bson::doc;
use mongodb::options::{AuthMechanism, ClientOptions, Credential, Tls, TlsOptions};
use mongodb::Client;
use serde_json::Value as JsonValue;
use std::io::Write;
use std::sync::Arc;
use tokio_rustls::rustls::pki_types::{pem::PemObject, CertificateDer};
use tokio_rustls::rustls::{crypto::ring, ClientConfig, RootCertStore};
use tokio_rustls::TlsConnector;

/// Certificate authorities for Amazon RDS and DocumentDB in every commercial
/// region, from <https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem>.
const AMAZON_CA_BUNDLE: &[u8] = include_bytes!("assets/aws-global-bundle.pem");

const CLUSTER_DOMAIN: &str = ".docdb.amazonaws.com";

#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Profile {
    auth: Auth,
    /// Local port of an AWS SSM or Kubernetes tunnel that leads to the cluster.
    tunnel: Option<u16>,
}

/// How a DocumentDB connection logs in.
#[derive(Clone, PartialEq, Eq, Hash)]
enum Auth {
    /// The fields that are not set come from the connection string.
    Password {
        username: Option<String>,
        password: Option<String>,
    },
    Iam(AwsIdentity),
}

/// The profile of this connection, `None` when it is plain MongoDB.
///
/// It applies when the user picked it, or when every host of the connection
/// string is a DocumentDB endpoint.
pub fn profile(params: &JsonValue, uri: &str) -> Result<Option<Profile>, String> {
    let selected = match extra(params, "connection_profile")? {
        None | Some("mongodb") => false,
        Some("documentdb") => true,
        Some(_) => return Err("Unknown connection profile".to_string()),
    };
    let auth = if selected {
        match extra(params, "auth")? {
            None | Some("password") => Auth::Password {
                username: extra(params, "username")?.map(str::to_string),
                password: password(params)?,
            },
            Some("iam") => Auth::Iam(aws_identity(params)?),
            Some(_) => return Err("Unknown Amazon DocumentDB authentication".to_string()),
        }
    } else if hosts(uri).all(|host| host.to_ascii_lowercase().ends_with(CLUSTER_DOMAIN)) {
        Auth::Password {
            username: None,
            password: None,
        }
    } else {
        return Ok(None);
    };
    Ok(Some(Profile {
        auth,
        tunnel: tunnel_port(params, uri),
    }))
}

/// For these tunnels the host replaces `host` and `port` with the local end
/// and leaves the connection string, which still names the cluster, alone.
fn tunnel_port(params: &JsonValue, uri: &str) -> Option<u16> {
    let is_loopback = |host: &str| matches!(host, "127.0.0.1" | "localhost");
    let forwarded = params.get("host")?.as_str()? == "127.0.0.1" && !hosts(uri).any(is_loopback);
    let port = params.get("port")?.as_u64()?;
    forwarded.then(|| u16::try_from(port).ok()).flatten()
}

fn aws_identity(params: &JsonValue) -> Result<AwsIdentity, String> {
    let required = |key: &str, label: &str| {
        extra(params, key)?
            .map(str::to_string)
            .ok_or_else(|| format!("{label} is required for IAM authentication"))
    };
    match extra(params, "aws_identity")? {
        None | Some("profile") => Ok(AwsIdentity::Profile(required(
            "profile",
            "AWS profile name",
        )?)),
        Some("temporary") => Ok(AwsIdentity::Temporary {
            access_key_id: required("access_key_id", "AWS access key ID")?,
            secret_access_key: required("secret_access_key", "AWS secret access key")?,
            session_token: required("session_token", "AWS session token")?,
        }),
        Some(_) => Err("Unknown AWS identity".to_string()),
    }
}

/// Reads a field of the plugin's own form. Blank means not set.
pub fn extra<'a>(params: &'a JsonValue, key: &str) -> Result<Option<&'a str>, String> {
    match params.get("extra").and_then(|extra| extra.get(key)) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(JsonValue::String(value)) => Ok(Some(value.trim()).filter(|value| !value.is_empty())),
        Some(_) => Err(format!("Connection field '{key}' must be a string")),
    }
}

/// The password as typed: spaces around it can be part of it.
fn password(params: &JsonValue) -> Result<Option<String>, String> {
    Ok(extra(params, "password")?
        .and(params["extra"]["password"].as_str())
        .map(str::to_string))
}

/// Host names of a connection string, without ports.
fn hosts(uri: &str) -> impl Iterator<Item = &str> {
    let rest = uri.split_once("://").map_or("", |(_, rest)| rest);
    let authority = rest.split(['/', '?']).next().unwrap_or("");
    let hosts = authority.rsplit('@').next().unwrap_or("");
    hosts
        .split(',')
        .map(|host| host.split(':').next().unwrap_or(""))
}

/// Opens a client with the DocumentDB defaults.
pub async fn connect(mut options: ClientOptions, profile: &Profile) -> Result<Client, String> {
    apply_login(&mut options, &profile.auth).await?;
    let (client, proxy) = open(options.clone(), profile.tunnel).await?;

    // The version of the server is only known once it answers.
    let admin = client.database("admin");
    let mut ping = admin.run_command(doc! { "ping": 1 });
    if let Some(criteria) = options.selection_criteria.clone() {
        ping = ping.selection_criteria(criteria);
    }
    let Err(error) = ping.await.map_err(crate::safe_mongo_error) else {
        return Ok(client);
    };
    if let Some(proxy) = proxy {
        proxy.stop();
    }
    if error.contains(&format!("reports wire version {},", legacy::REPORTED)) {
        return connect_legacy(options, profile).await;
    }
    Err(error)
}

async fn open(
    mut options: ClientOptions,
    tunnel: Option<u16>,
) -> Result<(Client, Option<Proxy>), String> {
    // The driver reads certificate authorities from a file only, and does so
    // while the client is created: the file can go away right after.
    let bundle = if apply_defaults(&mut options) {
        Some(write_ca_bundle(&mut options)?)
    } else {
        None
    };
    let proxy = match tunnel {
        Some(port) => Some(use_proxy(&mut options, Route::Port(port), Mode::Untouched).await?),
        None => None,
    };
    let client = Client::with_options(options).map_err(crate::safe_mongo_error);
    drop(bundle);
    Ok((client?, proxy))
}

/// Connects to engine 4.0 through the relay in [`legacy`].
async fn connect_legacy(mut options: ClientOptions, profile: &Profile) -> Result<Client, String> {
    apply_defaults(&mut options);
    let security = match options.tls.replace(Tls::Disabled) {
        Some(Tls::Enabled(tls)) => Some(tls_connector(&tls)?),
        _ => None,
    };
    let route = match (profile.tunnel, options.socks5_proxy.take()) {
        (Some(port), _) => Route::Port(port),
        (None, Some(proxy)) => Route::Proxy(proxy),
        (None, None) => Route::Direct,
    };
    use_proxy(&mut options, route, Mode::Legacy(security)).await?;
    Client::with_options(options).map_err(crate::safe_mongo_error)
}

/// The same checks as the driver: the certificate must be valid for the host.
fn tls_connector(options: &TlsOptions) -> Result<TlsConnector, String> {
    if options.allow_invalid_certificates == Some(true) || options.cert_key_file_path.is_some() {
        return Err(
            "With engine 4.0 the plugin does not support tlsInsecure, tlsAllowInvalidCertificates or \
                    tlsCertificateKeyFile"
                .to_string(),
        );
    }
    let pem = match &options.ca_file_path {
        Some(path) => {
            std::fs::read(path).map_err(|error| format!("Cannot read tlsCAFile: {error}"))?
        }
        None => AMAZON_CA_BUNDLE.to_vec(),
    };
    let mut roots = RootCertStore::empty();
    roots.add_parsable_certificates(CertificateDer::pem_slice_iter(&pem).flatten());
    let config = ClientConfig::builder_with_provider(ring::default_provider().into())
        .with_safe_default_protocol_versions()
        .map_err(|error| format!("Cannot prepare TLS: {error}"))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Arc::new(config).into())
}

async fn apply_login(options: &mut ClientOptions, auth: &Auth) -> Result<(), String> {
    match auth {
        Auth::Iam(identity) => {
            options.credential = Some(
                Credential::builder()
                    .mechanism(AuthMechanism::MongoDbAws)
                    .source("$external".to_string())
                    .aws_credential_provider(aws::credentials(identity).await?)
                    .build(),
            );
            Ok(())
        }
        Auth::Password { username, password } => {
            set_login(options, username.as_deref(), password.as_deref())
        }
    }
}

fn set_login(
    options: &mut ClientOptions,
    username: Option<&str>,
    password: Option<&str>,
) -> Result<(), String> {
    // The connection string may choose a login of its own, such as MONGODB-AWS.
    if username.is_none() && password.is_none() && options.credential.is_some() {
        return Ok(());
    }
    // Without a login the server still answers a ping, so a connection test
    // would pass and every query after it fail.
    let login = options.credential.get_or_insert_with(Credential::default);
    if let Some(username) = username {
        login.username = Some(username.to_string());
    }
    if let Some(password) = password {
        login.password = Some(password.to_string());
    }
    match (&login.username, &login.password) {
        (None, _) => Err("Database username is required".to_string()),
        (_, None) => Err("Database password is required".to_string()),
        _ => Ok(()),
    }
}

/// Fills in the options the connection string does not set. Returns whether
/// the connection needs Amazon's certificate authorities.
fn apply_defaults(options: &mut ClientOptions) -> bool {
    // Before 8.0.2 the server rejects updates, replacements and deletions of
    // one document when they are retryable. Inserts pass, which hides it.
    options.retry_writes.get_or_insert(false);

    match options
        .tls
        .get_or_insert_with(|| Tls::Enabled(TlsOptions::default()))
    {
        Tls::Enabled(tls) => tls.ca_file_path.is_none(),
        Tls::Disabled => false,
    }
}

async fn use_proxy(options: &mut ClientOptions, route: Route, mode: Mode) -> Result<Proxy, String> {
    // A forwarded port leads to one server: the driver must not look for others.
    if let Route::Port(_) = route {
        options.hosts.truncate(1);
        options.repl_set_name = None;
        options.direct_connection = Some(true);
    }
    let proxy = Proxy::start(route, mode)
        .await
        .map_err(|error| format!("Cannot use the tunnel: {error}"))?;
    options.socks5_proxy = Some(proxy.settings());
    Ok(proxy)
}

fn write_ca_bundle(options: &mut ClientOptions) -> Result<tempfile::NamedTempFile, String> {
    let write = || {
        let mut file = tempfile::Builder::new()
            .prefix("tabularis-documentdb-ca-")
            .suffix(".pem")
            .tempfile()?;
        file.write_all(AMAZON_CA_BUNDLE)?;
        file.flush()?;
        Ok::<_, std::io::Error>(file)
    };
    let file =
        write().map_err(|error| format!("Cannot prepare the Amazon certificates: {error}"))?;
    if let Some(Tls::Enabled(tls)) = &mut options.tls {
        tls.ca_file_path = Some(file.path().to_path_buf());
    }
    Ok(file)
}

/// Explains the failures whose text does not say what to do.
pub fn explain(profile: &Profile, error: String) -> String {
    // The driver drops the reason when a profile fails on a later connection.
    if let Auth::Iam(AwsIdentity::Profile(name)) = &profile.auth {
        let from_driver = error.contains("MONGODB-AWS failure");
        if from_driver && (error.contains("credentials") || error.contains("credential provider")) {
            return format!("{}\n\n{error}", aws::profile_hint(name));
        }
    }
    let hint = if error.contains("Retryable writes are not supported") {
        "This engine version has no retryable writes. Remove retryWrites=true from the \
         connection string."
    } else if error.contains("STS Authentication Failed") {
        "AWS rejected the credentials. Check them, and replace temporary ones that have expired."
    } else if matches!(profile.auth, Auth::Iam(_))
        && error.to_lowercase().contains("authentication fail")
    {
        "IAM authentication needs an instance-based cluster with engine 5.0 and a database user \
         created in $external with the ARN of your IAM user or role. For an IAM Identity Center \
         role, leave the path out of the ARN: \
         arn:aws:iam::<account>:role/AWSReservedSSO_<name>_<id>."
    } else if error.contains("reports wire version") {
        "This plugin needs Amazon DocumentDB 4.0 or later."
    } else if error.contains("Type: ReplicaSetNoPrimary") {
        // The driver only knows the set once the endpoint has answered.
        "The endpoint answered, but the instance it points to cannot be reached. If your VPN or \
         tunnel only gives access to this endpoint, add directConnection=true to the connection \
         string."
    } else if error.contains("tls handshake eof") {
        "The TLS handshake was closed by the server, or by a VPN or tunnel on the way. If TLS is \
         turned off on the cluster, add tls=false to the connection string."
    } else if error.contains("UnknownIssuer") {
        "The server certificate is not signed by the certificate authority in use. Check \
         tlsCAFile in the connection string."
    } else {
        return error;
    };
    format!("{hint}\n\n{error}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn with(auth: Auth) -> Profile {
        Profile { auth, tunnel: None }
    }

    const HOST: &str = "shop.cluster-abc.eu-central-1.docdb.amazonaws.com";

    async fn options(query: &str) -> (ClientOptions, bool) {
        let mut options = ClientOptions::parse(format!("mongodb://{HOST}:27017/{query}"))
            .await
            .unwrap();
        let needs_ca = apply_defaults(&mut options);
        (options, needs_ca)
    }

    fn from_uri() -> Auth {
        Auth::Password {
            username: None,
            password: None,
        }
    }

    fn run<T>(future: impl std::future::Future<Output = T>) -> T {
        tokio::runtime::Runtime::new().unwrap().block_on(future)
    }

    #[test]
    fn recognises_documentdb_endpoints() {
        for uri in [
            format!("mongodb://{HOST}"),
            format!("mongodb://user:p%40ss@{HOST}:27017/shop?replicaSet=rs0"),
            format!("mongodb://{}:27017,{HOST}", HOST.to_uppercase()),
        ] {
            assert!(profile(&json!({}), &uri).unwrap().is_some(), "{uri}");
        }
        for uri in [
            "mongodb://localhost:27017/".to_string(),
            "mongodb+srv://cluster.example.mongodb.net".to_string(),
            format!("mongodb://{HOST},db.example.com"),
            format!("mongodb://{HOST}.example.com"),
            format!("mongodb://db.example.com/?appName={HOST}"),
            format!("mongodb://{HOST}:pw@db.example.com"),
        ] {
            assert!(profile(&json!({}), &uri).unwrap().is_none(), "{uri}");
        }
    }

    #[test]
    fn plain_mongodb_connections_have_no_profile() {
        for params in [
            json!({}),
            json!({"extra": {}}),
            json!({"extra": {"connection_profile": "mongodb", "auth": "iam"}}),
        ] {
            assert!(profile(&params, "mongodb://localhost").unwrap().is_none());
        }
    }

    #[test]
    fn the_profile_applies_to_any_host_when_selected() {
        let params = json!({"extra": {"connection_profile": "documentdb"}});
        let found = profile(&params, "mongodb://db.internal.example").unwrap();
        assert!(found == Some(with(from_uri())));
    }

    #[test]
    fn the_form_login_wins_over_the_connection_string() {
        let login = |uri: &str, username, password| {
            let mut options = run(async { ClientOptions::parse(uri).await.unwrap() });
            set_login(&mut options, username, password).map(|()| {
                let login = options.credential.unwrap_or_default();
                (login.username, login.password)
            })
        };
        let pair = |a: &str, b: &str| Ok((Some(a.to_string()), Some(b.to_string())));
        let uri = "mongodb://old:secret@db.example.com/shop";
        assert_eq!(login(uri, None, None), pair("old", "secret"));
        assert_eq!(
            login(uri, Some("new"), Some("p@ss:/ ")),
            pair("new", "p@ss:/ ")
        );
        assert_eq!(login(uri, None, Some("changed")), pair("old", "changed"));

        let uri = "mongodb://db.example.com/?authMechanism=MONGODB-AWS&authSource=$external";
        assert_eq!(login(uri, None, None), Ok((None, None)));

        let uri = "mongodb://db.example.com/shop";
        assert!(login(uri, None, None).unwrap_err().contains("username"));
        assert!(login(uri, Some("new"), None)
            .unwrap_err()
            .contains("password"));
        assert!(login(uri, None, Some("x"))
            .unwrap_err()
            .contains("username"));
    }

    #[test]
    fn the_password_is_read_as_typed() {
        let read = |value: &str| password(&json!({"extra": {"password": value}})).unwrap();
        assert_eq!(read(" a b "), Some(" a b ".to_string()));
        assert_eq!(read(""), None);
    }

    #[test]
    fn iam_reads_the_chosen_identity_only() {
        let extra = json!({
            "connection_profile": "documentdb", "auth": "iam", "aws_identity": "profile",
            "profile": " dev ", "access_key_id": "unused"
        });
        let found = profile(&json!({ "extra": extra }), "mongodb://x").unwrap();
        let identity = AwsIdentity::Profile("dev".to_string());
        assert!(found == Some(with(Auth::Iam(identity))));
    }

    #[test]
    fn iam_names_the_missing_field() {
        for (identity, label) in [
            ("profile", "AWS profile name"),
            ("temporary", "AWS access key ID"),
        ] {
            let params = json!({"extra": {
                "connection_profile": "documentdb", "auth": "iam", "aws_identity": identity
            }});
            let error = profile(&params, "mongodb://x").err().unwrap();
            assert!(error.contains(label), "{error}");
        }
    }

    #[test]
    fn missing_options_get_the_documentdb_defaults() {
        let (options, needs_ca) = run(options(""));
        assert_eq!(options.retry_writes, Some(false));
        assert!(matches!(options.tls, Some(Tls::Enabled(_))));
        assert!(needs_ca);
    }

    #[test]
    fn options_in_the_connection_string_win() {
        let (enabled, needs_ca) = run(options("?retryWrites=true&tls=true&tlsCAFile=/my/ca.pem"));
        assert_eq!(enabled.retry_writes, Some(true));
        assert!(!needs_ca);

        let (disabled, needs_ca) = run(options("?tls=false"));
        assert!(matches!(disabled.tls, Some(Tls::Disabled)));
        assert!(!needs_ca);
    }

    #[test]
    fn a_client_opens_with_the_embedded_certificates() {
        run(async {
            let uri = format!("mongodb://user:password@{HOST}");
            open(ClientOptions::parse(uri).await.unwrap(), None)
                .await
                .unwrap();
        });
    }

    #[test]
    fn a_forwarded_port_is_used_only_when_the_host_replaced_the_address() {
        let uri = format!("mongodb://{HOST}:27017");
        let tunnel = |params| profile(&params, &uri).unwrap().unwrap().tunnel;
        assert_eq!(
            tunnel(json!({"host": "127.0.0.1", "port": 50123})),
            Some(50123)
        );
        assert_eq!(tunnel(json!({"host": HOST, "port": 27017})), None);
        assert_eq!(tunnel(json!({})), None);

        let selected = json!({
            "host": "127.0.0.1", "port": 27017, "extra": {"connection_profile": "documentdb"}
        });
        let local = profile(&selected, "mongodb://127.0.0.1:27017").unwrap();
        assert_eq!(local.unwrap().tunnel, None);
    }

    #[test]
    fn hints_keep_the_original_error() {
        let iam = with(Auth::Iam(AwsIdentity::Profile("dev".to_string())));
        let error = explain(&iam, "SCRAM failure: Authentication failed.".to_string());
        assert!(error.contains("AWSReservedSSO") && error.ends_with("Authentication failed."));
        let keys = "MONGODB-AWS failure: STS Authentication Failed. Received ExpiredToken error.";
        assert!(explain(&iam, keys.to_string()).starts_with("AWS rejected the credentials"));
        let expired = "MONGODB-AWS failure: an error occurred while loading credentials";
        assert!(explain(&iam, expired.to_string()).contains("aws sso login --profile dev"));
        let instance = "Topology: { Type: ReplicaSetNoPrimary, Set Name: rs0 } tls handshake eof";
        assert!(explain(&with(from_uri()), instance.to_string()).contains("directConnection=true"));
        let old = "Server at x reports wire version 6, but this version requires at least 9";
        assert!(explain(&with(from_uri()), old.to_string()).contains("4.0 or later"));
        assert_eq!(explain(&with(from_uri()), "other".to_string()), "other");
    }
}
