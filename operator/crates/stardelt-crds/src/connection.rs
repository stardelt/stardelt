//! The `Connection` kind (#1628 slice S4): a typed connection to a system outside the platform —
//! its scope, its secret fields, its per-type validation and the sync status. The definitions
//! moved here byte for byte; the operator re-exports every name from `crd.rs`, so `chart/crds/`
//! and `schemas/` do not change.

use std::collections::BTreeMap;

use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::condition::Condition;
use crate::pipeline::{connection_name_ok, group_name_ok};

/// Whose credential a connection holds and who may use it (decision D27,
/// internal note `design/secrets-and-connections.md` §8). Personal connections have no
/// resource: they live only in the secret store and never reach a pipeline.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum ConnectionScope {
    /// Managed and used by the members of `ownerGroup`; they may reveal the value in their own code.
    #[default]
    Group,
    /// Written by administrators and readable by nobody. Only code the platform runs (a
    /// connection test, a federated catalog, an ingestion template) uses it, for the groups
    /// in `usableBy`.
    Managed,
}

/// What a connection reaches. The type decides which settings and secret keys are required.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum ConnectionType {
    Postgresql,
    Mysql,
    Sqlserver,
    Oracle,
    RestApi,
    S3,
    IcebergRest,
    Delta,
    Kafka,
    Sftp,
    Mlflow,
    Generic,
}

/// Where the secret part of a connection lives.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct ConnectionSecret {
    /// Path in the secret store. Absent: derived from the scope, `connections/group/<ownerGroup>/<name>`
    /// or `connections/managed/<name>`. Set it only when the platform reads the customer's own store
    /// (`spec.secrets` mode `external`); in platform mode the controller refuses a value, because
    /// a path chosen by the author could point at another group's secret.
    #[serde(default, rename = "remoteRef", skip_serializing_if = "Option::is_none")]
    #[schemars(
        length(min = 1, max = 512),
        regex(pattern = r"^[A-Za-z0-9][A-Za-z0-9_./-]*$")
    )]
    pub remote_ref: Option<String>,
    /// Names of the secret fields, for example `user` and `password`. They become the keys of the
    /// synced Kubernetes Secret and the environment variables `CONN_<NAME>_<KEY>`.
    #[schemars(length(min = 1, max = 16), inner(length(min = 1, max = 63)))]
    pub keys: Vec<String>,
}

/// A typed connection to a system outside the platform: non-secret settings here, the secret
/// fields in the secret store (decision D23). No value of a secret is ever part of this resource.
#[derive(CustomResource, Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[kube(
    group = "stardelt.io",
    version = "v1alpha1",
    kind = "Connection",
    namespaced,
    status = "ConnectionStatus",
    shortname = "conn",
    doc = "A typed connection to an outside system: settings here, the credentials in the secret store."
)]
#[schemars(extend("x-kubernetes-validations" = [
    {
        "rule": "self.scope != 'group' || (has(self.ownerGroup) && !has(self.usableBy))",
        "message": "a group connection needs ownerGroup and no usableBy"
    },
    {
        "rule": "self.scope != 'managed' || (has(self.usableBy) && !has(self.ownerGroup))",
        "message": "a managed connection needs usableBy and no ownerGroup"
    },
    {
        "rule": "!has(self.usableBy) || self.usableBy.all(g, g.matches('^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'))",
        "message": "usableBy must list group names (letters, digits, dot, underscore, dash)"
    },
    {
        "rule": "!has(self.secret) || !has(self.secret.remoteRef) || (!self.secret.remoteRef.contains('..') && !self.secret.remoteRef.contains('//'))",
        "message": "secret.remoteRef must not contain .. or //"
    },
    {
        "rule": "!has(self.secret) || self.secret.keys.all(k, k.matches('^[A-Za-z][A-Za-z0-9_]{0,62}$') && self.secret.keys.exists_one(j, j == k))",
        "message": "secret.keys must be unique names of letters, digits and underscore"
    },
    {
        "rule": "!has(self.config) || self.config.all(k, k.matches('^[A-Za-z][A-Za-z0-9_.-]{0,62}$') && !k.lowerAscii().matches('(password|passwd|passphrase|secret|token|credential)'))",
        "message": "config holds settings, not secrets: a name like password, secret or token belongs in secret.keys"
    },
    {
        "rule": "!(self.type in ['postgresql', 'mysql', 'sqlserver', 'oracle']) || (has(self.config) && 'host' in self.config && has(self.secret) && 'user' in self.secret.keys && 'password' in self.secret.keys)",
        "message": "a database connection needs config.host and the secret keys user and password"
    },
    {
        "rule": "self.type != 'rest-api' || (has(self.config) && 'baseUrl' in self.config && has(self.secret) && ('token' in self.secret.keys || ('clientId' in self.secret.keys && 'clientSecret' in self.secret.keys)))",
        "message": "a rest-api connection needs config.baseUrl and the secret key token, or clientId and clientSecret"
    },
    {
        "rule": "self.type != 's3' || (has(self.config) && 'bucket' in self.config && has(self.secret) && 'accessKeyId' in self.secret.keys && 'secretAccessKey' in self.secret.keys)",
        "message": "an s3 connection needs config.bucket and the secret keys accessKeyId and secretAccessKey"
    },
    {
        "rule": "self.type != 'iceberg-rest' || (has(self.config) && 'uri' in self.config && 'warehouse' in self.config && has(self.secret) && ('token' in self.secret.keys || ('clientId' in self.secret.keys && 'clientSecret' in self.secret.keys && 'oauth2ServerUri' in self.config)))",
        "message": "an iceberg-rest connection needs config.uri, config.warehouse and the secret keys token, or clientId and clientSecret with config.oauth2ServerUri"
    },
    {
        "rule": "self.type != 'delta' || (has(self.config) && 'hiveMetastoreUri' in self.config)",
        "message": "a delta connection needs config.hiveMetastoreUri"
    },
    {
        "rule": "self.type != 'sftp' || (has(self.config) && 'host' in self.config && has(self.secret) && 'user' in self.secret.keys && ('password' in self.secret.keys || 'privateKey' in self.secret.keys))",
        "message": "an sftp connection needs config.host and the secret keys user and password or privateKey"
    },
    {
        "rule": "self.type != 'kafka' || (has(self.config) && 'bootstrapServers' in self.config)",
        "message": "a kafka connection needs config.bootstrapServers"
    },
    {
        "rule": "self.type != 'mlflow' || (has(self.config) && 'trackingUrl' in self.config)",
        "message": "an mlflow connection needs the setting trackingUrl"
    },
    {
        "rule": "!self.readableAsCatalog || (self.scope == 'group' && ((self.type == 'postgresql' && has(self.config) && 'database' in self.config) || (self.type == 'iceberg-rest' && has(self.config) && 'uri' in self.config && 'warehouse' in self.config) || (self.type == 'delta' && has(self.config) && 'hiveMetastoreUri' in self.config && 's3Endpoint' in self.config && has(self.secret) && 'accessKey' in self.secret.keys && 'secretKey' in self.secret.keys)))",
        "message": "readableAsCatalog needs a group postgresql connection with config.database, a group iceberg-rest connection with config.uri and config.warehouse, or a group delta connection with config.hiveMetastoreUri, config.s3Endpoint and the secret keys accessKey and secretKey"
    }
]))]
pub struct ConnectionSpec {
    #[serde(default)]
    pub scope: ConnectionScope,
    /// Scope `group`: the Keycloak group whose members manage and use the connection.
    #[serde(
        default,
        rename = "ownerGroup",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(
        length(min = 1, max = 64),
        regex(pattern = r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
    )]
    pub owner_group: Option<String>,
    /// Scope `managed`: the groups whose platform-run work may use the connection.
    #[serde(default, rename = "usableBy", skip_serializing_if = "Vec::is_empty")]
    #[schemars(length(max = 20), inner(length(min = 1, max = 64)))]
    pub usable_by: Vec<String>,
    /// Groups that may SEE this connection in Nova — its name, type, settings and the secret's
    /// key names — and nothing else. Creating, rotating and deleting stay with the scope's owner.
    /// Absent means nobody but the owner's group (or an administrator).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(
        length(max = 16),
        inner(
            length(min = 1, max = 64),
            regex(pattern = r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
        )
    )]
    pub viewers: Vec<String>,
    #[serde(rename = "type")]
    pub type_: ConnectionType,
    /// Non-secret settings, for example `host`, `port`, `database`, `bucket`, `baseUrl`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[schemars(extend("maxProperties" = 32))]
    pub config: BTreeMap<String, String>,
    /// Whether the operator renders this connection as a read-only catalog named
    /// `src_<name>` in every query engine of the platform, readable by the connection's
    /// `ownerGroup`. Only a group `postgresql` connection with `config.database` may set it.
    /// Create-only: Nova has no route that changes it, so changing it means delete and recreate.
    #[serde(default, rename = "readableAsCatalog")]
    pub readable_as_catalog: bool,
    /// The secret fields, when this connection has any. Absent for a connection that needs no
    /// credentials (the platform's own Kafka bus, an anonymous `generic` endpoint). The per-type
    /// validation below still requires it for every type that authenticates.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret: Option<ConnectionSecret>,
    /// How often the synced Secret is refreshed from the store, for example `15m`. Between one minute and 24 hours.
    #[serde(default = "default_refresh_interval", rename = "refreshInterval")]
    #[schemars(regex(pattern = r"^[0-9]{1,4}(m|h)$"))]
    pub refresh_interval: String,
}

fn default_refresh_interval() -> String {
    "15m".to_string()
}

impl ConnectionSpec {
    /// The rules the schema's CEL validations also enforce, plus those a schema cannot express
    /// (the resource name, the refresh range), in one place for the controller and the tests.
    pub fn validate(&self, name: &str) -> Result<(), String> {
        if !connection_name_ok(name) {
            return Err(format!(
                "connection name `{name}` must be 1 to 40 lower-case letters, digits and dashes, starting with a letter"
            ));
        }
        let group_ok = |g: &str| {
            !g.is_empty()
                && g.len() <= 64
                && g.as_bytes()[0].is_ascii_alphanumeric()
                && g.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        };
        match self.scope {
            ConnectionScope::Group => match self.owner_group.as_deref() {
                Some(g) if group_ok(g) && self.usable_by.is_empty() => {}
                _ => {
                    return Err(
                        "a group connection needs a valid ownerGroup and no usableBy".to_string(),
                    );
                }
            },
            ConnectionScope::Managed => {
                if self.owner_group.is_some()
                    || self.usable_by.is_empty()
                    || !self.usable_by.iter().all(|g| group_ok(g))
                {
                    return Err(
                        "a managed connection needs usableBy (valid group names) and no ownerGroup"
                            .to_string(),
                    );
                }
            }
        }
        if self.viewers.len() > 16 {
            return Err("viewers holds at most 16 groups".to_string());
        }
        if let Some(bad) = self.viewers.iter().find(|group| !group_name_ok(group)) {
            return Err(format!("viewers holds `{bad}`, which is not a group name"));
        }
        if let Some(secret) = &self.secret
            && let Some(path) = &secret.remote_ref
            && (path.contains("..") || path.contains("//"))
        {
            return Err("secret.remoteRef must not contain .. or //".to_string());
        }
        let keys = self.secret.as_ref().map(|s| &s.keys);
        if let Some(keys) = keys {
            let key_ok = |k: &str| {
                !k.is_empty()
                    && k.len() <= 63
                    && k.as_bytes()[0].is_ascii_alphabetic()
                    && k.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            };
            let unique: std::collections::BTreeSet<&str> =
                keys.iter().map(String::as_str).collect();
            if keys.is_empty()
                || keys.len() > 16
                || unique.len() != keys.len()
                || !keys.iter().all(|k| key_ok(k))
            {
                return Err(
                    "secret.keys must be 1 to 16 unique names of letters, digits and underscore"
                        .to_string(),
                );
            }
        }
        for key in self.config.keys() {
            let lower = key.to_ascii_lowercase();
            if [
                "password",
                "passwd",
                "passphrase",
                "secret",
                "token",
                "credential",
            ]
            .iter()
            .any(|part| lower.contains(part))
            {
                return Err(format!(
                    "config.{key} looks like a secret: settings go in config, secrets in secret.keys"
                ));
            }
        }
        let has_config = |k: &str| self.config.contains_key(k);
        let has_key = |k: &str| keys.is_some_and(|ks| ks.iter().any(|x| x == k));
        let needs = |ok: bool, what: &str| if ok { Ok(()) } else { Err(what.to_string()) };
        match self.type_ {
            ConnectionType::Postgresql
            | ConnectionType::Mysql
            | ConnectionType::Sqlserver
            | ConnectionType::Oracle => needs(
                has_config("host") && has_key("user") && has_key("password"),
                "a database connection needs config.host and the secret keys user and password",
            )?,
            ConnectionType::RestApi => needs(
                has_config("baseUrl")
                    && (has_key("token") || (has_key("clientId") && has_key("clientSecret"))),
                "a rest-api connection needs config.baseUrl and the secret key token, or clientId and clientSecret",
            )?,
            ConnectionType::S3 => needs(
                has_config("bucket") && has_key("accessKeyId") && has_key("secretAccessKey"),
                "an s3 connection needs config.bucket and the secret keys accessKeyId and secretAccessKey",
            )?,
            ConnectionType::IcebergRest => needs(
                has_config("uri")
                    && has_config("warehouse")
                    && (has_key("token")
                        || (has_key("clientId")
                            && has_key("clientSecret")
                            && has_config("oauth2ServerUri"))),
                "an iceberg-rest connection needs config.uri, config.warehouse and the secret keys token, or clientId and clientSecret with config.oauth2ServerUri",
            )?,
            ConnectionType::Delta => needs(
                has_config("hiveMetastoreUri"),
                "a delta connection needs config.hiveMetastoreUri",
            )?,
            ConnectionType::Sftp => needs(
                has_config("host")
                    && has_key("user")
                    && (has_key("password") || has_key("privateKey")),
                "an sftp connection needs config.host and the secret keys user and password or privateKey",
            )?,
            ConnectionType::Kafka => needs(
                has_config("bootstrapServers"),
                "a kafka connection needs config.bootstrapServers",
            )?,
            ConnectionType::Mlflow => needs(
                has_config("trackingUrl"),
                "an mlflow connection needs the setting trackingUrl",
            )?,
            ConnectionType::Generic => {}
        }
        if self.readable_as_catalog {
            match (self.scope, self.type_) {
                (ConnectionScope::Group, ConnectionType::Postgresql) => {
                    source_catalog_settings_ok(&self.config)?;
                }
                (ConnectionScope::Group, ConnectionType::IcebergRest) => {
                    iceberg_rest_catalog_settings_ok(&self.config, has_key("token"))?;
                }
                (ConnectionScope::Group, ConnectionType::Delta) => {
                    delta_catalog_settings_ok(
                        &self.config,
                        has_key("accessKey"),
                        has_key("secretKey"),
                    )?;
                }
                _ => {
                    return Err(
                        "readableAsCatalog needs a group postgresql connection with config.database, a group iceberg-rest connection with config.uri and config.warehouse, or a group delta connection with config.hiveMetastoreUri, config.s3Endpoint and the secret keys accessKey and secretKey"
                            .to_string(),
                    );
                }
            }
        }
        let digits: String = self
            .refresh_interval
            .chars()
            .take_while(char::is_ascii_digit)
            .collect();
        let minutes = match (digits.parse::<u32>(), self.refresh_interval.chars().last()) {
            (Ok(n), Some('m')) => n,
            (Ok(n), Some('h')) => n.saturating_mul(60),
            _ => 0,
        };
        if !(1..=1440).contains(&minutes) {
            return Err("refreshInterval must be between 1m and 24h, for example 15m".to_string());
        }
        Ok(())
    }

    /// The path in the secret store this connection reads, when the platform runs the store:
    /// `connections/group/<ownerGroup>/<name>` or `connections/managed/<name>`.
    pub fn derived_remote_ref(&self, name: &str) -> String {
        match (self.scope, self.owner_group.as_deref()) {
            (ConnectionScope::Group, Some(group)) => format!("connections/group/{group}/{name}"),
            _ => format!("connections/managed/{name}"),
        }
    }

    /// Whether a group may use this connection: a group connection belongs only to its
    /// `ownerGroup`; a managed connection may be used by the groups in `usableBy`.
    pub fn usable_by_group(&self, group: &str) -> bool {
        match self.scope {
            ConnectionScope::Group => self.owner_group.as_deref() == Some(group),
            ConnectionScope::Managed => self.usable_by.iter().any(|g| g == group),
        }
    }
}

/// The sentence for an `s3` connection whose settings are not plain names.
pub const S3_SETTINGS_SENTENCE: &str = "an s3 connection needs config.bucket of 1 to 63 lower-case letters, digits, dot and dash, starting and ending with a letter or digit and without .., config.endpoint, when set, as an http:// or https:// URL of at most 512 characters without spaces, quotes, $, backslash or control characters, config.region, when set, of 1 to 63 lower-case letters, digits and dash, config.prefix, when set, of at most 512 characters without .., //, a leading /, backslash or control characters, and config.pathStyle, when set, true or false";

/// Check the settings of an `s3` connection before Nova or a volume uses them. `bucket` is
/// required; `endpoint`, `region`, `prefix` and `pathStyle` are optional.
pub fn s3_settings_ok(config: &BTreeMap<String, String>) -> Result<(), String> {
    let bucket_ok = config.get("bucket").is_some_and(|bucket| {
        !bucket.is_empty()
            && bucket.len() <= 63
            && !bucket.contains("..")
            && bucket.as_bytes()[0].is_ascii_alphanumeric()
            && bucket.as_bytes()[bucket.len() - 1].is_ascii_alphanumeric()
            && bucket
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'-'))
    });
    let endpoint_ok = config.get("endpoint").is_none_or(|endpoint| {
        !endpoint.is_empty()
            && endpoint.len() <= 512
            && (endpoint.starts_with("http://") || endpoint.starts_with("https://"))
            && {
                let rest = &endpoint[endpoint.find("://").map_or(0, |i| i + 3)..];
                let authority = rest.split('/').next().unwrap_or("");
                !authority.is_empty()
            }
            && !endpoint.chars().any(|c| {
                c.is_control() || c.is_whitespace() || matches!(c, '"' | '\'' | '$' | '\\')
            })
    });
    let region_ok = config.get("region").is_none_or(|region| {
        !region.is_empty()
            && region.len() <= 63
            && region
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    });
    let prefix_ok = config.get("prefix").is_none_or(|prefix| {
        prefix.len() <= 512
            && !prefix.contains("..")
            && !prefix.contains("//")
            && !prefix.starts_with('/')
            && !prefix.contains('\\')
            && !prefix.chars().any(char::is_control)
    });
    let path_style_ok = config
        .get("pathStyle")
        .is_none_or(|value| value == "true" || value == "false");
    if bucket_ok && endpoint_ok && region_ok && prefix_ok && path_style_ok {
        Ok(())
    } else {
        Err(S3_SETTINGS_SENTENCE.to_string())
    }
}

/// Join two object-store prefixes with one `/` between them: leading and trailing slashes and
/// empty parts are dropped, so `base/` + `/sub` is `base/sub` and an absent part is empty.
pub fn join_s3_prefix(base: Option<&str>, sub: Option<&str>) -> String {
    base.into_iter()
        .chain(sub)
        .flat_map(|part| part.split('/'))
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join("/")
}

/// The sentence for a source catalog whose settings are not plain names (#1895).
pub const SOURCE_SETTINGS_SENTENCE: &str = "readableAsCatalog needs config.host as a host name or IPv4 address, config.database of letters, digits, _ and - (at most 63), and config.port, when set, a number from 1 to 65535";

/// The settings a read-only source catalog (`readableAsCatalog`) writes into the query
/// engine's catalog file, checked before they get there (#1895): the host is a DNS name or an
/// IPv4 address, the port (optional) a number from 1 to 65535, the database letters, digits,
/// `_` and `-`. Nova and the operator both call it.
pub fn source_catalog_settings_ok(config: &BTreeMap<String, String>) -> Result<(), String> {
    let host_ok = config.get("host").is_some_and(|host| {
        !host.is_empty()
            && host.len() <= 253
            && host
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-')
            && !host.starts_with(['.', '-'])
            && !host.ends_with(['.', '-'])
    });
    let database_ok = config.get("database").is_some_and(|database| {
        !database.is_empty()
            && database.len() <= 63
            && database
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    });
    let port_ok = config.get("port").is_none_or(|port| {
        !port.is_empty()
            && port.len() <= 5
            && port.bytes().all(|b| b.is_ascii_digit())
            && port.parse::<u32>().is_ok_and(|n| (1..=65_535).contains(&n))
    });
    if host_ok && database_ok && port_ok {
        Ok(())
    } else {
        Err(SOURCE_SETTINGS_SENTENCE.to_string())
    }
}

/// The sentence for an iceberg-rest catalog whose settings are not plain names (#71).
pub const ICEBERG_REST_SETTINGS_SENTENCE: &str = "readableAsCatalog needs config.uri as an http:// or https:// URL without spaces, quotes, $, backslash or control characters, config.warehouse of 1 to 63 letters, digits, _ and - (starting with a letter or digit), config.oauth2ServerUri as such a URL when token is not the secret key, and config.oauth2Scope, when set, of 1 to 128 letters, digits, :, _, ., - and /";

/// Check the settings of a readable `iceberg-rest` connection (#71). `token` is true when
/// the secret keys hold `token` (the bearer form needs no token endpoint).
pub fn iceberg_rest_catalog_settings_ok(
    config: &BTreeMap<String, String>,
    token: bool,
) -> Result<(), String> {
    let plain_url = |value: &str| {
        !value.is_empty()
            && value.len() <= 512
            && (value.starts_with("http://") || value.starts_with("https://"))
            && {
                let rest = &value[value.find("://").map_or(0, |i| i + 3)..];
                let authority = rest.split('/').next().unwrap_or("");
                !authority.is_empty()
            }
            && value.bytes().all(|b| {
                b.is_ascii_alphanumeric()
                    || matches!(
                        b,
                        b'.' | b'_'
                            | b'~'
                            | b':'
                            | b'/'
                            | b'?'
                            | b'#'
                            | b'@'
                            | b'!'
                            | b'&'
                            | b'('
                            | b')'
                            | b'*'
                            | b'+'
                            | b','
                            | b';'
                            | b'='
                            | b'%'
                            | b'-'
                    )
            })
    };
    let uri_ok = config.get("uri").is_some_and(|uri| plain_url(uri));
    let warehouse_ok = config.get("warehouse").is_some_and(|warehouse| {
        !warehouse.is_empty()
            && warehouse.len() <= 63
            && warehouse.as_bytes()[0].is_ascii_alphanumeric()
            && warehouse
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
    });
    let server_uri_ok = if token {
        config
            .get("oauth2ServerUri")
            .is_none_or(|uri| plain_url(uri))
    } else {
        config
            .get("oauth2ServerUri")
            .is_some_and(|uri| plain_url(uri))
    };
    let scope_ok = config.get("oauth2Scope").is_none_or(|scope| {
        !scope.is_empty()
            && scope.len() <= 128
            && scope
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b':' | b'_' | b'.' | b'-' | b'/'))
    });
    if uri_ok && warehouse_ok && server_uri_ok && scope_ok {
        Ok(())
    } else {
        Err(ICEBERG_REST_SETTINGS_SENTENCE.to_string())
    }
}

/// The sentence for a delta catalog whose settings are not plain names (#81, #3901).
pub const DELTA_SETTINGS_SENTENCE: &str = "readableAsCatalog needs config.hiveMetastoreUri as a thrift://host:port URL, config.s3Endpoint as an http:// or https:// URL, config.s3Region, when set, of 1 to 63 lower-case letters, digits and -, and the secret keys accessKey and secretKey; URLs have no spaces, quotes, $, backslash or control characters";

/// Check the settings of a readable `delta` connection (#81, #3901): Trino's Delta Lake connector
/// reads `hive.metastore.uri`, `s3.endpoint` and `s3.region` from its catalog properties file, so
/// the metastore URI and the endpoint must be plain URLs and the region a plain name. The S3
/// credentials must be the connection's own secret keys, never the warehouse's.
pub fn delta_catalog_settings_ok(
    config: &BTreeMap<String, String>,
    access_key: bool,
    secret_key: bool,
) -> Result<(), String> {
    let plain_url = |value: &str| {
        !value.is_empty()
            && value.len() <= 512
            && (value.starts_with("http://") || value.starts_with("https://"))
            && {
                let rest = &value[value.find("://").map_or(0, |i| i + 3)..];
                let authority = rest.split('/').next().unwrap_or("");
                !authority.is_empty()
            }
            && value.bytes().all(|b| {
                b.is_ascii_alphanumeric()
                    || matches!(
                        b,
                        b'.' | b'_'
                            | b'~'
                            | b':'
                            | b'/'
                            | b'?'
                            | b'#'
                            | b'@'
                            | b'!'
                            | b'&'
                            | b'('
                            | b')'
                            | b'*'
                            | b'+'
                            | b','
                            | b';'
                            | b'='
                            | b'%'
                            | b'-'
                    )
            })
    };
    let uri_ok = config.get("hiveMetastoreUri").is_some_and(|uri| {
        !uri.is_empty()
            && uri.len() <= 512
            && uri.starts_with("thrift://")
            && {
                let rest = &uri["thrift://".len()..];
                let authority = rest.split('/').next().unwrap_or("");
                !authority.is_empty() && authority.contains(':')
            }
            && uri.bytes().all(|b| {
                b.is_ascii_alphanumeric()
                    || matches!(
                        b,
                        b'.' | b'_'
                            | b'~'
                            | b':'
                            | b'/'
                            | b'?'
                            | b'#'
                            | b'@'
                            | b'!'
                            | b'&'
                            | b'('
                            | b')'
                            | b'*'
                            | b'+'
                            | b','
                            | b';'
                            | b'='
                            | b'%'
                            | b'-'
                    )
            })
    });
    let endpoint_ok = config
        .get("s3Endpoint")
        .is_some_and(|endpoint| plain_url(endpoint));
    let region_ok = config.get("s3Region").is_none_or(|region| {
        !region.is_empty()
            && region.len() <= 63
            && region
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    });
    if uri_ok && endpoint_ok && region_ok && access_key && secret_key {
        Ok(())
    } else {
        Err(DELTA_SETTINGS_SENTENCE.to_string())
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default)]
pub struct ConnectionStatus {
    /// True when the Secret exists and holds every key in `spec.secret.keys`.
    #[serde(default)]
    pub ready: bool,
    #[serde(
        default,
        rename = "secretName",
        skip_serializing_if = "Option::is_none"
    )]
    pub secret_name: Option<String>,
    /// RFC 3339 time since which the credential has been in its current sync state: the `Ready`
    /// condition's `lastTransitionTime` on the `ExternalSecret`. Stable while the value does not
    /// change, unlike External Secrets' refresh heartbeat (`status.refreshTime`).
    #[serde(default, rename = "lastSync", skip_serializing_if = "Option::is_none")]
    pub last_sync: Option<String>,
    #[serde(default)]
    pub conditions: Vec<Condition>,
    #[serde(
        default,
        rename = "observedGeneration",
        skip_serializing_if = "Option::is_none"
    )]
    pub observed_generation: Option<i64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(value: serde_json::Value) -> ConnectionSpec {
        serde_json::from_value(value).expect("connection spec")
    }

    #[test]
    fn usability_follows_scope() {
        let group = spec(serde_json::json!({
            "scope": "group",
            "ownerGroup": "analytics",
            "type": "s3",
            "config": { "bucket": "raw" },
            "secret": { "keys": ["accessKeyId", "secretAccessKey"] }
        }));
        assert!(group.usable_by_group("analytics"));
        assert!(!group.usable_by_group("finance"));
        assert!(!group.usable_by_group(""));

        let managed = spec(serde_json::json!({
            "scope": "managed",
            "usableBy": ["analytics", "finance"],
            "type": "s3",
            "config": { "bucket": "raw" },
            "secret": { "keys": ["accessKeyId", "secretAccessKey"] }
        }));
        assert!(managed.usable_by_group("analytics"));
        assert!(managed.usable_by_group("finance"));
        assert!(!managed.usable_by_group("student"));
    }

    fn config(value: serde_json::Value) -> BTreeMap<String, String> {
        serde_json::from_value(value).expect("config map")
    }

    #[test]
    fn s3_settings_check_the_bucket_and_optional_fields() {
        assert!(s3_settings_ok(&config(serde_json::json!({ "bucket": "raw-data.1" }))).is_ok());
        assert!(
            s3_settings_ok(&config(serde_json::json!({
                "bucket": "raw-data",
                "endpoint": "https://s3.example.com:9000",
                "region": "eu-west-1",
                "prefix": "landing/2026",
                "pathStyle": "true"
            })))
            .is_ok()
        );
        for bucket in [
            "",
            "-raw",
            "raw-",
            "Raw",
            "raw_bucket",
            "raw..data",
            &"a".repeat(64),
        ] {
            assert!(
                s3_settings_ok(&config(serde_json::json!({ "bucket": bucket }))).is_err(),
                "{bucket}"
            );
        }
        for bad in [
            serde_json::json!({ "bucket": "raw", "endpoint": "ftp://s3.example.com" }),
            serde_json::json!({ "bucket": "raw", "endpoint": "https://" }),
            serde_json::json!({ "bucket": "raw", "endpoint": "https://s3.example.com/a b" }),
            serde_json::json!({ "bucket": "raw", "endpoint": "https://s3.example.com/$x" }),
            serde_json::json!({ "bucket": "raw", "endpoint": "https://s3.example.com/\\" }),
            serde_json::json!({ "bucket": "raw", "endpoint": format!("https://s3.example.com/{}", "a".repeat(500)) }),
            serde_json::json!({ "bucket": "raw", "region": "EU-west-1" }),
            serde_json::json!({ "bucket": "raw", "region": "eu_west" }),
            serde_json::json!({ "bucket": "raw", "prefix": "/landing" }),
            serde_json::json!({ "bucket": "raw", "prefix": "a/../b" }),
            serde_json::json!({ "bucket": "raw", "prefix": "a//b" }),
            serde_json::json!({ "bucket": "raw", "prefix": "a\\b" }),
            serde_json::json!({ "bucket": "raw", "prefix": "a\nb" }),
            serde_json::json!({ "bucket": "raw", "pathStyle": "yes" }),
        ] {
            assert!(s3_settings_ok(&config(bad.clone())).is_err(), "{bad}");
        }
    }

    #[test]
    fn prefixes_join_without_doubled_slashes() {
        assert_eq!(join_s3_prefix(None, None), "");
        assert_eq!(join_s3_prefix(Some("base/"), Some("/sub/")), "base/sub");
        assert_eq!(join_s3_prefix(Some("/base//team/"), None), "base/team");
        assert_eq!(join_s3_prefix(None, Some("/sub")), "sub");
        assert_eq!(join_s3_prefix(Some(""), Some("")), "");
    }
}
