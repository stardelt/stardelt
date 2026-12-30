//! stardelt CRDs — the plug specification.
//!
//! These types are the contract between a user's declarative intent and the
//! upstream charts/operators the reconciler applies. See the master spec §5.

use std::collections::BTreeMap;

use k8s_openapi::apiextensions_apiserver::pkg::apis::apiextensions::v1::CustomResourceDefinition;
use kube::CustomResource;
use kube::CustomResourceExt;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Deployment size / capability profile.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum Profile {
    /// Every starter on: the lab as it is (the pre-#62 `demo`).
    #[default]
    Starter,
    /// Every plug; the install needs an OIDC issuer, an S3 endpoint and a secret store.
    Enterprise,
    /// Deprecated alias for `Starter` (#62); accepted for one release.
    Demo,
    /// Deprecated alias for `Enterprise` (#62); accepted for one release.
    Full,
    /// Deprecated: the air-gap kit is separate (#56); accepted for one release.
    Airgap,
}

impl Profile {
    /// The sentence a `PlatformInstance` shows when `spec.profile` is an old name (#62).
    pub fn deprecated_message(self) -> Option<&'static str> {
        match self {
            Profile::Starter | Profile::Enterprise => None,
            Profile::Demo => {
                Some("spec.profile demo is now starter; the old name keeps working for one release")
            }
            Profile::Full => Some(
                "spec.profile full is now enterprise; the old name keeps working for one release",
            ),
            Profile::Airgap => Some(
                "spec.profile airgap is now enterprise; the air-gap kit is a separate mode (#56) and the old name keeps working for one release",
            ),
        }
    }
}

fn default_profile() -> Profile {
    Profile::Starter
}

/// The instance's default theme, used when a person has not chosen one (design/themes.md T2).
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Theme {
    Dark,
    Light,
    #[default]
    Graphite,
    Silver,
}

impl Theme {
    pub fn as_str(self) -> &'static str {
        match self {
            Theme::Dark => "dark",
            Theme::Light => "light",
            Theme::Graphite => "graphite",
            Theme::Silver => "silver",
        }
    }
}

/// Which pillars a platform instance enables.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema)]
pub struct Pillars {
    #[serde(default = "yes")]
    pub lakehouse: bool,
    /// Multi-user notebooks (JupyterHub). Off by default: a notebook stack is
    /// heavy, and a cluster that only serves queries should not carry it.
    #[serde(default)]
    pub notebooks: bool,
    /// Scheduled pipelines and jobs (Airflow, run as `KubernetesExecutor`). Off by default: it
    /// brings a metadata database and four long-running pods, and a cluster that only serves
    /// queries does not need them. Nova's Pipelines page and `stardelt bundle run` need it.
    #[serde(default)]
    pub pipelines: bool,
    /// BI dashboards (Superset). Off by default: it brings a metadata database, Redis and
    /// three long-running pods. People sign in through the platform IdP, with the local
    /// administrator kept as break-glass; each group sees the dashboards its catalog role allows.
    #[serde(default)]
    pub dashboards: bool,
    #[serde(default)]
    pub streaming: bool,
}

fn yes() -> bool {
    true
}

impl Default for Pillars {
    fn default() -> Self {
        Self {
            lakehouse: true,
            notebooks: false,
            pipelines: false,
            dashboards: false,
            streaming: false,
        }
    }
}

/// A reference to one key of a ConfigMap or Secret.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct ValuesKeyRef {
    /// Name of the ConfigMap or Secret.
    pub name: String,
    /// Key holding the YAML values document.
    pub key: String,
    /// Namespace of the referenced object. Defaults to the resource's own
    /// namespace; required for cluster-scoped resources (`PlatformInstance`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
}

/// External source of one component's Helm values: set exactly one of
/// `configMapRef` or `secretRef`.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq, Default)]
pub struct ValuesSource {
    /// Read the values document from this ConfigMap key.
    #[serde(
        default,
        rename = "configMapRef",
        skip_serializing_if = "Option::is_none"
    )]
    pub config_map_ref: Option<ValuesKeyRef>,
    /// Read the values document from this Secret key (decoded, then parsed as YAML).
    #[serde(default, rename = "secretRef", skip_serializing_if = "Option::is_none")]
    pub secret_ref: Option<ValuesKeyRef>,
}

/// Per-component Helm value overrides, shared by the root CRDs.
///
/// Administrators configure each plug (chart values, sizing, storage class,
/// ingress, image registry) here. The operator ships golden defaults per
/// component — the curated settings that make the stack work — and these
/// fields layer on top. Merge order per component, later wins:
///
/// 1. the operator's golden defaults,
/// 2. `valuesFrom` (external YAML document),
/// 3. `values` (free-form YAML inline in the CR),
/// 4. `set` (passed to Helm as `--set`, which Helm always applies last).
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default)]
pub struct ComponentValues {
    /// Free-form Helm values per component, e.g. `values.trino.worker.resources`.
    /// Deep-merged over the golden defaults, so one key can be pinned without
    /// restating the rest.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[schemars(schema_with = "component_values_schema")]
    pub values: BTreeMap<String, serde_json::Value>,
    /// `--set` overrides per component: `set.<component>.<helm.key>: "value"`.
    /// Highest precedence — Helm applies `--set` after any values document.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub set: BTreeMap<String, BTreeMap<String, String>>,
    /// External values documents per component, read from a ConfigMap or Secret key.
    #[serde(
        default,
        rename = "valuesFrom",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub values_from: BTreeMap<String, ValuesSource>,
}

/// CRD schema for `values.<component>`: free-form YAML kept verbatim by the API
/// server (`x-kubernetes-preserve-unknown-fields`).
///
/// schemars 1.x represents a schema as raw JSON instead of the old typed tree
/// (`SchemaObject`/`InstanceType`/`ObjectValidation` are gone), so this is written
/// as the object it is: an object whose values are free-form objects.
fn component_values_schema(_: &mut schemars::generate::SchemaGenerator) -> schemars::Schema {
    serde_json::json!({
        "type": "object",
        "additionalProperties": {
            "type": "object",
            "x-kubernetes-preserve-unknown-fields": true
        }
    })
    .try_into()
    .expect("the schema literal above is valid JSON Schema")
}

/// Where users sign in (decision D20). Two modes besides none: an identity provider the
/// organization already runs (`external`, for example Entra or Okta), or one the platform runs
/// itself (`platform`, Keycloak). An organization often runs the platform several times against
/// one external provider; each instance then has its own app registrations and group mapping.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum IdentityMode {
    /// No sign-in: every component keeps its development default. Only for an unreachable stack.
    #[default]
    None,
    /// The platform installs and configures Keycloak (realm `stardelt`) at `id.<baseDomain>`
    /// with `ingress.enabled`, else at the in-cluster Service (or at `identity.issuerUrl` when
    /// set).
    Platform,
    /// An existing OIDC provider; `issuerUrl` is required.
    External,
}

fn default_admin_group() -> String {
    "stardelt-admins".into()
}

/// Which kind of provider an `external` instance talks to; it changes claims, audiences and provider names.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum IdentityProvider {
    /// Any OIDC provider.
    #[default]
    Oidc,
    /// Microsoft Entra ID: roles as groups, `oid` as the user id, one API audience, v2 tokens.
    Entra,
}

/// A Secret in the platform namespace and the key that holds a client's secret.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct ClientSecretRef {
    #[schemars(
        length(min = 1, max = 253),
        regex(pattern = r"^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$")
    )]
    pub name: String,
    #[serde(default = "default_client_secret_key")]
    #[schemars(length(min = 1, max = 253))]
    pub key: String,
}

fn default_client_secret_key() -> String {
    "client-secret".into()
}

/// One app registration made by the customer in their provider.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct IdentityClient {
    #[serde(rename = "clientId")]
    #[schemars(length(min = 1, max = 256), regex(pattern = r"^\S+$"))]
    pub client_id: String,
    /// Required for every client except the public `lakekeeper` one. Never the value itself.
    #[serde(
        default,
        rename = "clientSecretRef",
        skip_serializing_if = "Option::is_none"
    )]
    pub client_secret_ref: Option<ClientSecretRef>,
}

/// How the directory connection is protected. `none` is plaintext (389); `starttls`
/// opens plaintext and upgrades with StartTLS; `ldaps` is TLS from the first byte (636).
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum IdentityLdapTls {
    #[default]
    None,
    Starttls,
    Ldaps,
}

/// A customer directory reached through Keycloak's LDAP federation (design #39, measured in #1516).
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct IdentityLdap {
    /// Directory host name, without a scheme or port.
    #[schemars(
        length(min = 1, max = 253),
        regex(pattern = r"^[A-Za-z0-9][A-Za-z0-9.-]*$")
    )]
    pub host: String,
    /// Port of the directory. `389` with `tls: none` or `tls: starttls`; `636` with `tls: ldaps`.
    #[serde(default = "default_ldap_port")]
    #[schemars(range(min = 1, max = 65535))]
    pub port: i32,
    /// How the connection is protected; see [`IdentityLdapTls`]. Defaults to `none`.
    #[serde(default)]
    pub tls: IdentityLdapTls,
    /// Subtree that holds people, for example `ou=users,dc=example,dc=org`.
    #[serde(rename = "usersDn")]
    #[schemars(length(min = 3, max = 512), regex(pattern = r"^\S.*=\S.*$"))]
    pub users_dn: String,
    /// Subtree that holds groups, for example `ou=groups,dc=example,dc=org`.
    #[serde(rename = "groupDn")]
    #[schemars(length(min = 3, max = 512), regex(pattern = r"^\S.*=\S.*$"))]
    pub group_dn: String,
    /// The Secret with the bind DN and its password; never the values themselves.
    #[serde(rename = "bindSecretRef")]
    pub bind_secret_ref: IdentityLdapBindSecret,
    /// Full sync interval in seconds. A revoked group keeps its access until the next sync,
    /// so `0` is refused: 60 to 86400, default 3600 (measured in #1516).
    #[serde(default = "default_ldap_sync_seconds", rename = "syncSeconds")]
    #[schemars(range(min = 60, max = 86400))]
    pub sync_seconds: i32,
}

/// The Secret a directory bind uses: the DN in one key, the password in another.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct IdentityLdapBindSecret {
    #[schemars(
        length(min = 1, max = 253),
        regex(pattern = r"^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$")
    )]
    pub name: String,
    #[serde(default = "default_ldap_dn_key", rename = "dnKey")]
    #[schemars(length(min = 1, max = 253))]
    pub dn_key: String,
    #[serde(default = "default_ldap_password_key", rename = "passwordKey")]
    #[schemars(length(min = 1, max = 253))]
    pub password_key: String,
}

fn default_ldap_port() -> i32 {
    389
}
fn default_ldap_sync_seconds() -> i32 {
    3600
}
fn default_ldap_dn_key() -> String {
    "bind-dn".into()
}
fn default_ldap_password_key() -> String {
    "bind-password".into()
}

/// Identity settings of a platform instance; the operator publishes them to the components as
/// the ConfigMap `stardelt-identity` (see [`crate::identity::contract`]).
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
#[schemars(extend("x-kubernetes-validations" = [
    {
        "rule": "self.mode == 'external' || (self.provider == 'oidc' && !has(self.apiAudience) && !has(self.jwksUri) && (!has(self.clients) || size(self.clients) == 0))",
        "message": "platform mode creates its own clients: leave provider, apiAudience and clients out"
    },
    {
        "rule": "self.mode != 'external' || has(self.issuerUrl)",
        "message": "external mode needs issuerUrl"
    },
    {
        "rule": "!has(self.issuerUrl) || self.issuerUrl.startsWith('https://')",
        "message": "identity.issuerUrl must be an https:// URL"
    },
    {
        "rule": "self.mode != 'external' || has(self.tokenEndpoint)",
        "message": "external mode needs tokenEndpoint"
    },
    {
        "rule": "self.mode != 'external' || has(self.jwksUri)",
        "message": "external mode needs jwksUri"
    },
    {
        "rule": "self.mode != 'external' || has(self.apiAudience)",
        "message": "external mode needs apiAudience"
    },
    {
        "rule": "self.mode != 'external' || (has(self.clients) && 'nova' in self.clients)",
        "message": "external mode needs a nova client"
    },
    {
        "rule": "!has(self.clients) || self.clients.all(k, k in ['nova','trino','lakekeeper','superset','airflow','jupyterhub','trino-group-sync'])",
        "message": "client names are nova, trino, lakekeeper, superset, airflow, jupyterhub and trino-group-sync"
    },
    {
        "rule": "!has(self.clients) || self.clients.all(k, k == 'lakekeeper' || has(self.clients[k].clientSecretRef))",
        "message": "every client except lakekeeper needs a clientSecretRef"
    },
    {
        "rule": "!has(self.ldap) || self.mode == 'platform'",
        "message": "ldap only works with mode platform, which runs the Keycloak that imports it"
    },
    {
        "rule": "!has(self.ldap) || self.ldap.tls != 'ldaps' || self.ldap.port == 636",
        "message": "identity.ldap.port must be 636 when tls is ldaps"
    },
    {
        "rule": "!has(self.ldap) || self.ldap.tls == 'ldaps' || self.ldap.port != 636",
        "message": "identity.ldap.port 636 needs tls: ldaps"
    }
]))]
pub struct IdentitySpec {
    #[serde(default)]
    pub mode: IdentityMode,
    /// OIDC issuer URL, `https://` only. Required for `external`, where it is the provider's
    /// issuer. Optional for `platform`: set it when an ingress the operator does not manage
    /// fronts Keycloak. It must end in `/realms/stardelt`, which is split off for
    /// `KC_HOSTNAME`. Left out, `platform` derives the issuer: `https://id.<baseDomain>` with
    /// `ingress.enabled`, else the in-cluster Service
    /// `http://keycloak.<namespace>.svc.cluster.local:8080`.
    #[serde(default, rename = "issuerUrl", skip_serializing_if = "Option::is_none")]
    pub issuer_url: Option<String>,
    /// `external` only: the provider's OAuth2 token endpoint — `token_endpoint` in
    /// `<issuerUrl>/.well-known/openid-configuration`. Required for `external`: neither the
    /// operator (API-server proxy only) nor Helm can fetch an external discovery document.
    /// A `platform` instance derives it from the Keycloak it deploys and must leave it out.
    #[serde(
        default,
        rename = "tokenEndpoint",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(length(min = 1, max = 512), regex(pattern = r"^https://\S+$"))]
    pub token_endpoint: Option<String>,
    /// `external` only: the provider's JWKS URL — `jwks_uri` in
    /// `<issuerUrl>/.well-known/openid-configuration`. Required for `external`: Envoy cannot
    /// discover it, and the operator does not fetch a customer's discovery document.
    /// A `platform` instance derives it from the Keycloak it deploys and must leave it out.
    #[serde(default, rename = "jwksUri", skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = 512), regex(pattern = r"^https://\S+$"))]
    pub jwks_uri: Option<String>,
    /// `external` only: which kind of provider this instance talks to.
    #[serde(default)]
    pub provider: IdentityProvider,
    /// `external` only: the audience the engine and the catalog accept.
    #[serde(
        default,
        rename = "apiAudience",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(length(min = 1, max = 256), regex(pattern = r"^\S+$"))]
    pub api_audience: Option<String>,
    /// `external` only: the app registrations the customer made, one entry per client.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub clients: BTreeMap<String, IdentityClient>,
    /// `platform` only: a directory the platform-IdP imports people and groups from, through
    /// Keycloak's read-only LDAP federation (#39).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ldap: Option<IdentityLdap>,
    /// Name of the token claim that carries group (or role) names. Defaults to `roles` for
    /// `entra` and `groups` otherwise.
    #[serde(
        default,
        rename = "groupClaim",
        skip_serializing_if = "Option::is_none"
    )]
    pub group_claim: Option<String>,
    /// Members of this group are platform administrators.
    #[serde(default = "default_admin_group", rename = "adminGroup")]
    pub admin_group: String,
    /// `external` only: the private IPv4 ranges the provider's token endpoint resolves to from
    /// inside the cluster (a company IdP on a private address). Pipeline task pods may reach
    /// these ranges on TCP 443 and no other private address. Leave it out for a provider on the
    /// internet: the public internet is already allowed.
    #[serde(
        default,
        rename = "tokenEndpointCidrs",
        skip_serializing_if = "Vec::is_empty"
    )]
    #[schemars(
        length(max = 8),
        inner(regex(pattern = r"^([0-9]{1,3}\.){3}[0-9]{1,3}/([89]|[12][0-9]|3[0-2])$"))
    )]
    pub token_endpoint_cidrs: Vec<String>,
}

impl IdentitySpec {
    /// The group claim to read: the configured one, else `roles` for Entra and `groups` otherwise.
    pub fn effective_group_claim(&self) -> &str {
        self.group_claim.as_deref().unwrap_or(match self.provider {
            IdentityProvider::Entra => "roles",
            IdentityProvider::Oidc => "groups",
        })
    }
}

impl Default for IdentitySpec {
    fn default() -> Self {
        Self {
            mode: IdentityMode::None,
            issuer_url: None,
            token_endpoint: None,
            jwks_uri: None,
            provider: IdentityProvider::Oidc,
            api_audience: None,
            clients: BTreeMap::new(),
            ldap: None,
            group_claim: None,
            admin_group: default_admin_group(),
            token_endpoint_cidrs: Vec::new(),
        }
    }
}

/// How the applications are reached: Ingress objects (default) or Gateway API HTTPRoutes.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum IngressMode {
    /// One `Ingress` per application, written for the cluster's Ingress controller. The default.
    #[default]
    Ingress,
    /// One `HTTPRoute` per application, attached to the `Gateway` in `ingress.gateway`. No
    /// `Ingress` is rendered; `className`, `allowedCidrs` and `tls` are ignored.
    Gateway,
}

/// The Gateway a `mode: gateway` instance attaches its HTTPRoutes to.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct GatewayRef {
    /// Name of the Gateway in the cluster.
    #[schemars(length(min = 1, max = 253))]
    pub name: String,
    /// Namespace of the Gateway; absent means the instance's namespace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = 253))]
    pub namespace: Option<String>,
}

/// How the applications are reached from outside the cluster. Off by default: a cluster without an
/// ingress controller installs as it is, and an administrator brings their own ingress or uses a
/// port-forward. The Services stay `ClusterIP` either way.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq, Default)]
#[schemars(extend("x-kubernetes-validations" = [
    {
        "rule": "!has(self.tls) || !has(self.tls.enabled) || !self.tls.enabled || (has(self.tls.issuer) && size(self.tls.issuer) > 0)",
        "message": "ingress.tls.enabled needs ingress.tls.issuer, the name of a cert-manager ClusterIssuer"
    },
    {
        "rule": "size(self.allowedCidrs) <= 64",
        "message": "ingress.allowedCidrs: at most 64 entries"
    },
    {
        "rule": "self.allowedCidrs.all(c, c.matches('^[0-9a-fA-F:.]+/[0-9]{1,3}$'))",
        "message": "ingress.allowedCidrs: each entry is a CIDR such as 203.0.113.0/24"
    }
]))]
pub struct IngressSettings {
    /// Create an Ingress for Nova (on `baseDomain` itself); the identity provider
    /// on `id.` with `identity.mode: platform`; Airflow on `airflow.` with the `pipelines` pillar;
    /// JupyterHub on `jupyter.` with `notebooks`.
    #[serde(default)]
    pub enabled: bool,
    /// How the applications are reached; see [`IngressMode`]. Defaults to `ingress`.
    /// With `gateway`, one `HTTPRoute` per application is rendered instead of Ingresses, and
    /// `className`, `allowedCidrs` and `tls` are ignored.
    #[serde(default)]
    pub mode: IngressMode,
    /// The Gateway the HTTPRoutes attach to; required by `mode: gateway`, ignored by
    /// `mode: ingress`. Its listeners own TLS, the host name and source filtering.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gateway: Option<GatewayRef>,
    /// IngressClass name, for example `nginx` or `traefik`. Absent: the cluster default.
    /// Ignored when `mode: gateway`.
    #[serde(default, rename = "className", skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = 253))]
    pub class_name: Option<String>,
    /// The namespace of the ingress controller that proxies the public names. Its pods may
    /// reach the internal ports a NetworkPolicy guards (the Spark Connect fronts on 15002
    /// and 25002). Absent: `traefik` when `className` is `traefik`, else `ingress-nginx`
    /// (the assumption before this field existed).
    #[serde(
        default,
        rename = "controllerNamespace",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(length(min = 1, max = 253))]
    pub controller_namespace: Option<String>,
    /// Source ranges that may open a connection to the public endpoints
    /// (`stardelt-platform#427`). Empty = open to everyone. A non-empty list renders
    /// `nginx.ingress.kubernetes.io/whitelist-source-range` on every Ingress this operator
    /// applies (ingress-nginx; other controllers ignore it). Entries are CIDRs, at most 64.
    /// Always include the cluster's own egress address: pods that call the public names
    /// arrive through it.
    ///
    /// Ignored when `mode: gateway`: source filtering belongs to the Gateway's listener.
    ///
    /// The bounds are not cosmetic: the API server's CEL cost estimator treats an
    /// unbounded array under a `matches()` rule as unbounded, and refuses the whole
    /// CRD ("estimated rule cost exceeds budget by factor of more than 100x",
    /// operator#536). `maxItems`/`maxLength` are what make the rule affordable.
    #[serde(default, rename = "allowedCidrs")]
    #[schemars(length(max = 64), inner(length(min = 1, max = 64)))]
    pub allowed_cidrs: Vec<String>,
    /// TLS through cert-manager on the Ingresses. Ignored when `mode: gateway`: TLS belongs to
    /// the Gateway's listeners and their certificate references.
    #[serde(default)]
    pub tls: IngressTls,
}

impl IngressSettings {
    /// The namespace whose ingress-controller pods may reach a NetworkPolicy-guarded
    /// internal port. See `controllerNamespace`.
    pub fn effective_controller_namespace(&self) -> &str {
        if let Some(namespace) = &self.controller_namespace {
            return namespace;
        }
        match self.class_name.as_deref() {
            Some("traefik") => "traefik",
            _ => "ingress-nginx",
        }
    }
}

/// TLS of the Ingress objects.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct IngressTls {
    /// Requires cert-manager. Leave off when TLS ends elsewhere (a cloud load balancer, an edge proxy).
    #[serde(default)]
    pub enabled: bool,
    /// Name of a cert-manager ClusterIssuer; written as the `cert-manager.io/cluster-issuer`
    /// annotation of every Ingress.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = 253))]
    pub issuer: Option<String>,
    /// Name of the Secret that holds the certificate; `{host}` becomes the host name with the
    /// dots turned into dashes.
    #[serde(
        default = "default_secret_name_template",
        rename = "secretNameTemplate"
    )]
    #[schemars(length(min = 1, max = 253))]
    pub secret_name_template: String,
}

fn default_secret_name_template() -> String {
    "{host}-tls".to_string()
}

impl Default for IngressTls {
    fn default() -> Self {
        Self {
            enabled: false,
            issuer: None,
            secret_name_template: default_secret_name_template(),
        }
    }
}

/// Which secret store the platform uses for user credentials (decision D23).
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum SecretsMode {
    /// Kubernetes Secrets by hand; a `Connection` references one. Nothing is installed.
    #[default]
    None,
    /// The platform runs a store; External Secrets syncs from it.
    Platform,
    /// The enterprise's own store; External Secrets syncs from it. The store is the administrator's.
    External,
}

/// An object whose keys are the schema: the only shape a CRD may use for an arbitrary JSON block.
/// `serde_json::Value` alone renders without a `type`, and the API server refuses such a field
/// ("must not be empty for specified object fields", operator#267).
fn preserved_object(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
    serde_json::json!({
        "type": "object",
        "x-kubernetes-preserve-unknown-fields": true,
    })
    .as_object()
    .cloned()
    .expect("an object literal")
    .into()
}

/// The enterprise's own store, used only in `secrets.mode: external` (decision D23).
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default, PartialEq, Eq)]
pub struct ExternalSecretsSpec {
    /// The `provider` block of the `ClusterSecretStore` (`vault`, `aws`, `azurekv`, …), passed to
    /// External Secrets verbatim. Exactly one provider key; credentials are referenced by Secret
    /// name inside the block, never inline.
    #[schemars(schema_with = "preserved_object")]
    pub provider: serde_json::Value,
}

/// `PlatformInstance.spec.secrets`: where the credentials of `Connection` objects come from.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq, Default)]
pub struct SecretsSpec {
    #[serde(default)]
    pub mode: SecretsMode,
    /// The enterprise's store; required for `external`, refused for the other modes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external: Option<ExternalSecretsSpec>,
    /// Owner groups that get their own store entry in `secrets.mode: platform` or
    /// `secrets.mode: external`: each one may read only its own path (decision D27).
    /// Mirrors the platform's `STORE_GROUPS`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(schema_with = "group_list_schema")]
    pub groups: Vec<String>,
}

/// Schema of `spec.secrets.groups`: the array bounds are load-bearing.
///
/// The CEL rule below runs `matches()` over every entry. The API server prices that rule per
/// element and per character, so an unbounded array of unbounded strings is rejected on apply
/// ("estimated rule cost exceeds budget by factor of more than 100x", platform#548/#555). The
/// same rule passes once `maxItems` and the item `maxLength` are present, which is why they are
/// part of the schema rather than only of the message.
fn group_list_schema(_: &mut schemars::generate::SchemaGenerator) -> schemars::Schema {
    serde_json::json!({
        "type": "array",
        "maxItems": 20,
        "items": { "type": "string", "maxLength": 40 }
    })
    .try_into()
    .expect("the schema literal above is valid JSON Schema")
}

/// Cluster-scoped root resource: declares which pillars and profile are installed.
#[derive(CustomResource, Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[kube(
    group = "stardelt.io",
    version = "v1alpha1",
    kind = "PlatformInstance",
    status = "PlatformInstanceStatus",
    shortname = "platform",
    printcolumn = r#"{"name":"Waiting","type":"string","jsonPath":".status.conditions[?(@.type==\"Ready\")].message"}"#,
    doc = "A stardelt platform instance."
)]
#[schemars(extend("x-kubernetes-validations" = [
    {
        "rule": "!has(self.identity) || !has(self.identity.mode) || self.identity.mode != 'external' || (has(self.identity.issuerUrl) && self.identity.issuerUrl.startsWith('https://'))",
        "message": "identity.mode external needs identity.issuerUrl, an https:// URL"
    },
    {
        "rule": "!has(self.identity) || !has(self.identity.mode) || self.identity.mode != 'platform' || !has(self.identity.tokenEndpoint)",
        "message": "identity.mode platform derives the token endpoint from the issuer; leave identity.tokenEndpoint out"
    },
    {
        "rule": "!has(self.identity) || !has(self.identity.tokenEndpointCidrs) || (has(self.identity.mode) && self.identity.mode == 'external')",
        "message": "identity.tokenEndpointCidrs is for an external provider only; leave it out"
    },
    {
        "rule": "!has(self.identity) || !has(self.identity.mode) || self.identity.mode == 'none' || has(self.baseDomain)",
        "message": "identity needs baseDomain (the application hosts and redirect addresses are built from it)"
    },
    {
        "rule": "!has(self.ingress) || !has(self.ingress.enabled) || !self.ingress.enabled || has(self.baseDomain)",
        "message": "ingress needs baseDomain (the hosts are built from it)"
    },
    {
        "rule": "!has(self.secrets) || !has(self.secrets.mode) || self.secrets.mode != 'external' || (has(self.secrets.external) && has(self.secrets.external.provider))",
        "message": "secrets.mode external needs secrets.external.provider (the ClusterSecretStore provider block)"
    },
    {
        "rule": "!has(self.secrets) || !has(self.secrets.external) || (has(self.secrets.mode) && self.secrets.mode == 'external')",
        "message": "secrets.external is only allowed with secrets.mode external"
    },
    {
        "rule": "!has(self.secrets) || !has(self.secrets.groups) || self.secrets.groups.all(g, g.matches('^[a-z0-9]([-a-z0-9]{0,38}[a-z0-9])?$'))",
        "message": "secrets.groups entries are lower-case letters, digits and dashes (at most 40 characters)"
    },
    {
        "rule": "!has(self.secrets) || !has(self.secrets.groups) || size(self.secrets.groups) == 0 || (has(self.secrets.mode) && (self.secrets.mode == 'platform' || self.secrets.mode == 'external'))",
        "message": "secrets.groups is only allowed with secrets.mode platform or external"
    },
    {
        "rule": "!has(self.mcp) || !has(self.mcp.enabled) || !self.mcp.enabled || has(self.baseDomain) || (has(self.mcp.audience) && self.mcp.audience.size() > 0)",
        "message": "mcp.enabled needs baseDomain (the default audience is https://<baseDomain>/mcp) or an explicit mcp.audience"
    },
    {
        "rule": "!has(self.mcp) || !has(self.mcp.maxRows) || (self.mcp.maxRows >= 1 && self.mcp.maxRows <= 1000)",
        "message": "mcp.maxRows is from 1 to 1000"
    },
    {
        "rule": "!has(self.mcp) || !has(self.mcp.queryTimeoutSeconds) || (self.mcp.queryTimeoutSeconds >= 1 && self.mcp.queryTimeoutSeconds <= 300)",
        "message": "mcp.queryTimeoutSeconds is from 1 to 300"
    },
    {
        "rule": "!has(self.mcp) || !has(self.mcp.callsPerMinute) || (self.mcp.callsPerMinute >= 1 && self.mcp.callsPerMinute <= 600)",
        "message": "mcp.callsPerMinute is from 1 to 600"
    },
    {
        "rule": "!has(self.mcp) || !has(self.mcp.writesPerHour) || (self.mcp.writesPerHour >= 1 && self.mcp.writesPerHour <= 600)",
        "message": "mcp.writesPerHour is from 1 to 600"
    },
    {
        "rule": "!has(self.mcp) || !has(self.mcp.auditRetentionDays) || (self.mcp.auditRetentionDays >= 0 && self.mcp.auditRetentionDays <= 3650)",
        "message": "mcp.auditRetentionDays is from 0 to 3650 (0 keeps the rows)"
    }
]))]
pub struct PlatformInstanceSpec {
    #[serde(default = "default_profile")]
    pub profile: Profile,
    #[serde(default)]
    pub pillars: Pillars,
    /// Plan only (no cluster changes) until explicitly disabled. Safe default.
    #[serde(default = "default_true", rename = "dryRun")]
    pub dry_run: bool,
    /// Freeze this resource: no cluster changes, status phase `Paused` (operator#64).
    #[serde(default, rename = "clusterOperation")]
    pub cluster_operation: ClusterOperation,
    /// Per-component Helm value overrides for the platform's own components
    /// (today: `cnpg`).
    #[serde(flatten)]
    pub component_values: ComponentValues,
    /// Namespace the platform's own components are installed into.
    #[serde(default = "default_namespace")]
    pub namespace: String,
    /// Public DNS name the platform is served under, for example `data.example.com`: Nova answers
    /// on the name itself and every other application on a subdomain (`id`, `trino`, `superset`...).
    #[serde(
        default,
        rename = "baseDomain",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(
        length(min = 3, max = 253),
        regex(pattern = r"^[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)+$")
    )]
    pub base_domain: Option<String>,
    /// How users sign in; see [`IdentitySpec`].
    #[serde(default)]
    pub identity: IdentitySpec,
    /// Where the credentials of `Connection` objects come from; see [`SecretsSpec`].
    #[serde(default)]
    pub secrets: SecretsSpec,
    /// How the applications are reached from outside the cluster; see [`IngressSettings`].
    #[serde(default)]
    pub ingress: IngressSettings,
    /// The customer's Prometheus: the scrape objects, or a condition that says why not.
    #[serde(default)]
    pub monitoring: MonitoringSpec,
    /// The hosted MCP endpoint on Nova: whether it answers, the audience its tokens carry, the
    /// row cap and timeout of `sql_read`, and the client ids allowed to call it. Off by default.
    #[serde(default)]
    pub mcp: McpSpec,
    /// Default theme for Nova's interface (the four ids of the theme library); a person's own
    /// choice in Preferences wins. One of `dark`, `light`, `graphite` or `silver`.
    #[serde(default, rename = "defaultTheme")]
    pub default_theme: Theme,
}

/// The customer's Prometheus (operator#607, decision of 2026-11-12T20:27Z).
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default)]
pub struct MonitoringSpec {
    /// Render a ServiceMonitor for every component that exposes Prometheus metrics.
    /// Needs the monitoring.coreos.com/v1 CRDs; without them the operator renders
    /// nothing and reports MonitoringCRDsMissing.
    #[serde(default)]
    pub enabled: bool,
    /// Labels added to every rendered object, so the customer's Prometheus selects them
    /// (for example `release: kube-prometheus-stack`).
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

/// The hosted MCP endpoint: `POST /mcp` on Nova, validated against `NOVA_MCP_AUDIENCE`.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default)]
pub struct McpSpec {
    /// Render `NOVA_MCP_ENABLED`/`NOVA_MCP_AUDIENCE` into Nova. Off by default.
    #[serde(default)]
    pub enabled: bool,
    /// The resource identifier tokens must carry. Empty = `https://<baseDomain>/mcp`, the
    /// value the realm client `stardelt-mcp`'s `aud-mcp` mapper mints.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<String>,
    /// Rows one `sql_read` call may return; 1–1000. Empty = Nova's own default (200).
    #[serde(default, rename = "maxRows", skip_serializing_if = "Option::is_none")]
    pub max_rows: Option<u32>,
    /// Seconds one `sql_read` call may run before it is cancelled; 1–300. Empty = Nova's own default (60).
    #[serde(
        default,
        rename = "queryTimeoutSeconds",
        skip_serializing_if = "Option::is_none"
    )]
    pub query_timeout_seconds: Option<u32>,
    /// Client ids (`azp`) allowed to call `/mcp`, comma separated in the Deployment.
    /// Empty = every client the audience accepts. Nova refuses a token without an `azp`
    /// while this list is set.
    #[serde(
        default,
        rename = "allowedClients",
        skip_serializing_if = "Option::is_none"
    )]
    pub allowed_clients: Option<Vec<String>>,
    /// Groups (`groups` claim) whose members may call `/mcp`, comma separated in the
    /// Deployment. Empty = every group the audience accepts. Nova refuses a caller whose
    /// token names none of them while this list is set.
    #[serde(
        default,
        rename = "allowedGroups",
        skip_serializing_if = "Option::is_none"
    )]
    pub allowed_groups: Option<Vec<String>>,
    /// `tools/call`s one person may make per minute on `/mcp`; 1–600. Empty = Nova's own default (60).
    #[serde(
        default,
        rename = "callsPerMinute",
        skip_serializing_if = "Option::is_none"
    )]
    pub calls_per_minute: Option<u32>,
    /// `tools/call`s of a write tool one person may make per hour on `/mcp`
    /// (`NOVA_MCP_WRITES_PER_HOUR`); 1–600. Empty = Nova's own default (20).
    #[serde(
        default,
        rename = "writesPerHour",
        skip_serializing_if = "Option::is_none"
    )]
    pub writes_per_hour: Option<u32>,
    /// Days the `mcp_call` audit rows are kept (`NOVA_MCP_AUDIT_RETENTION_DAYS`); 0–3650.
    /// Empty = Nova's own default (30); `0` keeps the rows and switches the purge off.
    #[serde(
        default,
        rename = "auditRetentionDays",
        skip_serializing_if = "Option::is_none"
    )]
    pub audit_retention_days: Option<u32>,
}

#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default)]
pub struct PlatformInstanceStatus {
    #[serde(default)]
    pub phase: String,
    #[serde(default)]
    pub conditions: Vec<Condition>,
    #[serde(
        default,
        rename = "observedGeneration",
        skip_serializing_if = "Option::is_none"
    )]
    pub observed_generation: Option<i64>,
    #[serde(default)]
    pub components: Vec<ComponentStatus>,
}

/// Catalog implementation (the plug behind the Iceberg REST contract).
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum CatalogImpl {
    #[default]
    Lakekeeper,
    Polaris,
}

/// Object-store implementation.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq, Default)]
pub enum StorageImpl {
    #[default]
    #[serde(rename = "seaweedfs")]
    Seaweedfs,
    #[serde(rename = "byoS3")]
    ByoS3,
}

#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema)]
pub struct CatalogSpec {
    #[serde(default)]
    pub implementation: CatalogImpl,
}

impl Default for CatalogSpec {
    fn default() -> Self {
        Self {
            implementation: CatalogImpl::Lakekeeper,
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema)]
pub struct StorageSpec {
    #[serde(default)]
    pub implementation: StorageImpl,
    #[serde(default)]
    pub bucket: Option<String>,
}

impl Default for StorageSpec {
    fn default() -> Self {
        Self {
            implementation: StorageImpl::Seaweedfs,
            bucket: None,
        }
    }
}

/// `Lakehouse.spec.compute`: compute endpoints the Lakehouse installs next to the catalog.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default, PartialEq, Eq)]
pub struct ComputeSpec {
    #[serde(default)]
    pub spark: SparkCompute,
}

/// The Spark Connect endpoint (operator#239's builders): opt-in, because it is a second
/// driver on the namespace and reads the Lakehouse's own S3 Secret.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default, PartialEq, Eq)]
pub struct SparkCompute {
    #[serde(default)]
    pub enabled: bool,
}

/// `Lakehouse.spec.notebooks`: what a member's notebook pod may reach outside the platform.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct NotebooksSpec {
    /// Members' notebook pods reach the public internet (the NetworkPolicy
    /// `notebook-public-egress`). `false` removes that policy, so a notebook reaches only the
    /// platform's own services. Public-demo visitors never reach the internet.
    #[serde(default = "default_true", rename = "publicEgress")]
    pub public_egress: bool,
}

impl Default for NotebooksSpec {
    fn default() -> Self {
        Self {
            public_egress: true,
        }
    }
}

/// The operator's switches for one resource (design: operator#64).
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default)]
pub struct ClusterOperation {
    /// Stop reconciling: the operator writes `Paused` and applies nothing.
    #[serde(default, rename = "reconciliationPaused")]
    pub reconciliation_paused: bool,
    /// Stop the workloads: scale every rendered Deployment and StatefulSet to zero, hibernate the
    /// namespace's CNPG databases, and report `Stopped`. Data, PVCs and Secrets stay.
    #[serde(default)]
    pub stopped: bool,
}

/// A managed lakehouse: catalog + storage (+ query) on object storage.
#[derive(CustomResource, Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[kube(
    group = "stardelt.io",
    version = "v1alpha1",
    kind = "Lakehouse",
    namespaced,
    status = "LakehouseStatus",
    shortname = "lh",
    printcolumn = r#"{"name":"Waiting","type":"string","jsonPath":".status.conditions[?(@.type==\"Ready\")].message"}"#,
    doc = "A managed Trino + catalog + Iceberg unit on object storage."
)]
pub struct LakehouseSpec {
    #[serde(default)]
    pub catalog: CatalogSpec,
    #[serde(default)]
    pub storage: StorageSpec,
    #[serde(default = "default_profile")]
    pub profile: Profile,
    /// Plan only (no cluster changes) until explicitly disabled.  Safe default.
    #[serde(default = "default_true", rename = "dryRun")]
    pub dry_run: bool,
    /// Take over Helm releases this operator did not create. Off by default so a
    /// Lakehouse can never silently clobber an existing install.
    #[serde(default)]
    pub adopt: bool,
    /// Freeze this resource: no cluster changes, status phase `Paused`.
    #[serde(default, rename = "clusterOperation")]
    pub cluster_operation: ClusterOperation,
    /// What happens to the data when this resource is deleted (decision D18). Defaults to Retain.
    #[serde(default, rename = "deletionPolicy")]
    pub deletion_policy: DeletionPolicy,
    /// Compute endpoints installed with the Lakehouse (default: none).
    #[serde(default)]
    pub compute: ComputeSpec,
    /// What a member's notebook pod may reach (default: the public internet).
    #[serde(default)]
    pub notebooks: NotebooksSpec,
    /// Per-component Helm value overrides for the planned components
    /// (`seaweedfs`, `lakekeeper` / `polaris`, `trino`).
    #[serde(flatten)]
    pub component_values: ComponentValues,
}

fn default_true() -> bool {
    true
}

fn default_namespace() -> String {
    "stardelt".into()
}

#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default)]
pub struct LakehouseStatus {
    #[serde(default)]
    pub phase: String,
    #[serde(default)]
    pub conditions: Vec<Condition>,
    #[serde(
        default,
        rename = "observedGeneration",
        skip_serializing_if = "Option::is_none"
    )]
    pub observed_generation: Option<i64>,
    #[serde(default)]
    pub components: Vec<ComponentStatus>,
}

/// Ingestion domain — the deliberate three-way split of the ingestion contract
/// (master spec §5, plugs 8–10). One contract, three defaults.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum IngestionDomain {
    /// SaaS connectors — default implementation Apache SeaTunnel.
    #[default]
    Saas,
    /// Enterprise / edge integration — default implementation Apache NiFi.
    Enterprise,
    /// Change data capture — default implementation Debezium (+ Kafka).
    Cdc,
}

/// An ingestion source. Accepted by the release, but no controller reads it in this release — applying one does nothing (stardelt/stardelt#1896); it is redefined as "connection to bronze table" by D52.
///
/// The source itself is deliberately opaque to the operator. `source` carries the
/// connector's own key/value parameters (host, port, database, topics, tables, …)
/// and is read by the plug (SeaTunnel / NiFi / Debezium), not by the reconciler —
/// that keeps the CRD stable while connectors evolve.
#[derive(CustomResource, Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[kube(
    group = "stardelt.io",
    version = "v1alpha1",
    kind = "IngestionSource",
    namespaced,
    status = "IngestionSourceStatus",
    shortname = "ingest",
    doc = "An ingestion source. Accepted by the release, but no controller reads it in this release — applying one does nothing (stardelt/stardelt#1896); it is redefined as \"connection to bronze table\" by D52."
)]
#[schemars(extend("x-kubernetes-validations" = [
    {
        "rule": "false",
        "message": "no controller reads this kind in this release — an IngestionSource does nothing (stardelt/stardelt#1896)"
    }
]))]
pub struct IngestionSourceSpec {
    #[serde(default)]
    pub domain: IngestionDomain,
    /// Destination table, e.g. `warehouse.raw.events`. Ingestion lands in Iceberg
    /// through the REST catalog — never in a side channel.
    pub target: String,
    /// Optional cron schedule; when unset the source follows its domain default
    /// (continuous for cdc, otherwise the connector's own cadence).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<String>,
    /// Connector-specific parameters, passed through to the plug verbatim.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub source: BTreeMap<String, String>,
}

#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default)]
pub struct IngestionSourceStatus {
    #[serde(default)]
    pub phase: String,
    #[serde(default)]
    pub conditions: Vec<Condition>,
    #[serde(
        default,
        rename = "observedGeneration",
        skip_serializing_if = "Option::is_none"
    )]
    pub observed_generation: Option<i64>,
}

/// The Kubernetes Secret a connection is synced into.
pub fn connection_secret_name(name: &str) -> String {
    format!("conn-{name}")
}

/// Prefix of the environment variables a task gets from the Secret: `crm-db` becomes `CONN_CRM_DB_`.
pub fn connection_env_prefix(name: &str) -> String {
    format!("CONN_{}_", name.to_ascii_uppercase().replace('-', "_"))
}

pub use stardelt_crds::agent_pod::{AgentPod, AgentPodSpec, AgentPodStatus};
pub use stardelt_crds::catalog::{
    Catalog, CatalogDomainSpec, CatalogDomainStatus, CatalogGrant, CatalogSource, CatalogStorage,
    CatalogSupervision, ColumnMaskPolicy, DataVerb, ExpireSnapshotsSpec, ExternalCatalogSpec,
    MaintenanceSpec, MaintenanceStatus, OptimizeSpec, RemoveOrphanFilesSpec, RowFilterPolicy,
    SecretKeySelector, default_policy_exempt_groups, validate_policy_expression,
};
pub use stardelt_crds::condition::Condition;
pub use stardelt_crds::connection::{
    Connection, ConnectionScope, ConnectionSecret, ConnectionSpec, ConnectionStatus,
    ConnectionType, join_s3_prefix, s3_settings_ok,
};
pub use stardelt_crds::connection_key_ref::ConnectionKeyRef;
pub use stardelt_crds::deploy_stage::{DeployStage, DeployStageSpec};
pub use stardelt_crds::model_endpoint::{
    ModelEndpoint, ModelEndpointSpec, ModelEndpointStatus, ModelLocation, ModelPurpose, ModelQuota,
    default_max_tool_calls, default_model_purposes, default_send_logs,
};
pub use stardelt_crds::pipeline::{
    AgentTool, IngestFormat, IngestMode, Pipeline, PipelineAgent, PipelineAgentBudget,
    PipelineConcurrency, PipelineEngine, PipelineIngestFiles, PipelineNotify, PipelinePublish,
    PipelineRefresh, PipelineRetries, PipelineRun, PipelineSchedule, PipelineSpec, PipelineStatus,
    PipelineTask, PipelineTrigger, PipelineTriggerMode, QualityCheck, QualitySeverity,
    SchemaEvolution, TaskKind,
};
pub use stardelt_crds::recipient::{Recipient, RecipientSpec, RecipientStatus};
pub use stardelt_crds::service_principal::{
    ExistingSecretRef, PrincipalAudience, PrincipalPurpose, ServicePrincipal, ServicePrincipalSpec,
    ServicePrincipalStatus, principal_client_id,
};
pub use stardelt_crds::share::{Share, ShareSpec, ShareStatus};
pub use stardelt_crds::spark_cluster::{
    SparkCluster, SparkClusterOwner, SparkClusterSize, SparkClusterSpec, SparkClusterState,
    SparkClusterStatus, SparkEnvVar, SparkResources,
};
pub use stardelt_crds::sql_warehouse::{
    LakehouseRef, SqlWarehouse, SqlWarehouseSpec, SqlWarehouseStatus, WarehouseConcurrency,
    WarehouseGrant, WarehouseScale, WarehouseScheduling, WarehouseSize, idle_minutes,
};
pub use stardelt_crds::stream_app::{
    DeletionPolicy, SinkMode, StreamApp, StreamAppSpec, StreamAppStatus, StreamEngine,
    StreamFormat, StreamRestartPolicy, StreamSink, StreamSource,
};
pub use stardelt_crds::volume::{
    ExternalStorage, ManagedStorage, Volume, VolumeGrant, VolumePurpose, VolumeSpec, VolumeStatus,
    VolumeStorage, VolumeVerb,
};

#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema)]
pub struct ComponentStatus {
    pub name: String,
    pub ready: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Fingerprint (args + values) of the release that was applied last time a
    /// hash was recorded; lets the next reconcile skip an unchanged component.
    #[serde(
        default,
        rename = "appliedHash",
        skip_serializing_if = "Option::is_none"
    )]
    pub applied_hash: Option<String>,
}

/// Every CRD this operator serves, in one place: the startup apply
/// ([`crate::controller::apply_crds`]) and `bin/crdgen.rs` both read this list, so the
/// binary, `chart/crds/` and the live cluster cannot disagree about which kinds exist.
pub fn crd_documents() -> Vec<CustomResourceDefinition> {
    vec![
        PlatformInstance::crd(),
        Lakehouse::crd(),
        IngestionSource::crd(),
        Pipeline::crd(),
        Connection::crd(),
        Volume::crd(),
        ServicePrincipal::crd(),
        StreamApp::crd(),
        Catalog::crd(),
        SqlWarehouse::crd(),
        SparkCluster::crd(),
        ModelEndpoint::crd(),
        DeployStage::crd(),
        AgentPod::crd(),
        Recipient::crd(),
        Share::crd(),
    ]
}

#[cfg(test)]
#[path = "crd_tests.rs"]
mod tests;
