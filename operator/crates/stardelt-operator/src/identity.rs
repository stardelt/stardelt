//! The identity contract (decision D20): the ConfigMap `stardelt-identity` every building block
//! reads, built from `PlatformInstance.spec.identity` and `spec.baseDomain`. Pure functions, no I/O.
//!
//! The keys are the ones `stardelt-platform` writes today (`chart/templates/identity.yaml`), so a
//! component cannot tell whether the chart or the operator produced them.

use std::collections::BTreeMap;

use k8s_openapi::api::core::v1::ConfigMap;
use kube::api::ObjectMeta;

use crate::crd::{IdentityLdapTls, IdentityMode, IdentityProvider, PlatformInstanceSpec};

/// The client names an `external` instance may use (the app registrations of D31), in the
/// order the checklist prints them.
pub(crate) const CLIENT_NAMES: [&str; 7] = [
    "nova",
    "trino",
    "lakekeeper",
    "superset",
    "airflow",
    "jupyterhub",
    "trino-group-sync",
];

/// Name of the ConfigMap in the platform namespace.
pub const CONFIGMAP_NAME: &str = "stardelt-identity";
/// Label on that ConfigMap carrying the mode, as the chart sets it.
pub const MODE_LABEL: &str = "stardelt.io/identity-mode";
/// Realm of the platform's own Keycloak.
pub const PLATFORM_REALM: &str = "stardelt";

/// Why the settings cannot be turned into a contract.
#[derive(Debug, PartialEq, Eq)]
pub struct IdentityError(pub String);

impl std::fmt::Display for IdentityError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for IdentityError {}

/// The rules the schema's CEL validations also enforce, in the same words: what the controller
/// reports when the schema was bypassed.
pub fn validate(spec: &PlatformInstanceSpec) -> Result<(), IdentityError> {
    let identity = &spec.identity;
    if identity.ldap.is_some() && identity.mode != IdentityMode::Platform {
        return Err(IdentityError(
            "ldap only works with mode platform, which runs the Keycloak that imports it".into(),
        ));
    }
    if let Some(ldap) = identity.ldap.as_ref() {
        if ldap.tls == IdentityLdapTls::Ldaps && ldap.port != 636 {
            return Err(IdentityError(
                "identity.ldap.port must be 636 when tls is ldaps".into(),
            ));
        }
        if ldap.tls != IdentityLdapTls::Ldaps && ldap.port == 636 {
            return Err(IdentityError(
                "identity.ldap.port 636 needs tls: ldaps".into(),
            ));
        }
    }
    if identity.mode == IdentityMode::None && identity.issuer_url.is_some() {
        return Err(IdentityError(
            "mode none has no identity provider; leave identity.issuerUrl out".into(),
        ));
    }
    if identity.mode != IdentityMode::External {
        if !identity.token_endpoint_cidrs.is_empty() {
            return Err(IdentityError(
                "identity.tokenEndpointCidrs is for an external provider only; leave it out".into(),
            ));
        }
        if identity.provider != IdentityProvider::Oidc
            || identity.api_audience.is_some()
            || !identity.clients.is_empty()
        {
            return Err(IdentityError(
                "platform mode creates its own clients: leave provider, apiAudience and clients out"
                    .into(),
            ));
        }
        if identity.mode == IdentityMode::Platform {
            // The explicit override is the "administrator brings their own ingress" shape: it
            // must name the realm so `KC_HOSTNAME` and the issuer can be split from one value.
            if let Some(url) = identity.issuer_url.as_deref() {
                platform_issuer_host(url)?;
            }
            if identity.token_endpoint.is_some() {
                return Err(IdentityError(
                    "identity.mode platform derives the token endpoint from the issuer; leave identity.tokenEndpoint out"
                        .into(),
                ));
            }
        }
        if identity.jwks_uri.is_some() {
            return Err(IdentityError(
                "platform mode derives the JWKS URL; leave identity.jwksUri out".into(),
            ));
        }
        return Ok(());
    }
    let url = identity
        .issuer_url
        .as_deref()
        .ok_or_else(|| IdentityError("external mode needs issuerUrl".into()))?;
    if !url.starts_with("https://") {
        return Err(IdentityError(
            "identity.issuerUrl must be an https:// URL".into(),
        ));
    }
    let endpoint = identity
        .token_endpoint
        .as_deref()
        .ok_or_else(|| IdentityError("external mode needs tokenEndpoint".into()))?;
    if !endpoint.starts_with("https://") {
        return Err(IdentityError(
            "identity.tokenEndpoint must be an https:// URL".into(),
        ));
    }
    let jwks = identity
        .jwks_uri
        .as_deref()
        .ok_or_else(|| IdentityError("external mode needs jwksUri".into()))?;
    if !jwks.starts_with("https://") {
        return Err(IdentityError(
            "identity.jwksUri must be an https:// URL".into(),
        ));
    }
    if identity.api_audience.is_none() {
        return Err(IdentityError("external mode needs apiAudience".into()));
    }
    if identity.token_endpoint_cidrs.len() > 8 {
        return Err(IdentityError(
            "identity.tokenEndpointCidrs takes at most 8 entries".into(),
        ));
    }
    for cidr in &identity.token_endpoint_cidrs {
        if !is_private_cidr(cidr) {
            return Err(IdentityError(format!(
                "identity.tokenEndpointCidrs: {cidr} is not a private IPv4 range (10/8, 172.16/12 or 192.168/16, prefix 8 to 32)"
            )));
        }
    }
    if !identity.clients.contains_key("nova") {
        return Err(IdentityError("external mode needs a nova client".into()));
    }
    if identity
        .clients
        .keys()
        .any(|name| !CLIENT_NAMES.contains(&name.as_str()))
    {
        return Err(IdentityError(
            "client names are nova, trino, lakekeeper, superset, airflow, jupyterhub and trino-group-sync"
                .into(),
        ));
    }
    if identity
        .clients
        .iter()
        .any(|(name, client)| name != "lakekeeper" && client.client_secret_ref.is_none())
    {
        return Err(IdentityError(
            "every client except lakekeeper needs a clientSecretRef".into(),
        ));
    }
    Ok(())
}

/// The user-id claim the components must read: `oid` for Entra, `sub` otherwise. Derived rather
/// than configured because Entra's `sub` differs per application and cannot identify a user
/// across the platform's clients.
pub fn user_claim(spec: &PlatformInstanceSpec) -> &'static str {
    match spec.identity.provider {
        IdentityProvider::Entra => "oid",
        IdentityProvider::Oidc => "sub",
    }
}

/// Whether `cidr` is `a.b.c.d/n` with `n` in 8..=32 and the **network** inside 10/8, 172.16/12
/// or 192.168/16, so `identity.tokenEndpointCidrs` can never open a public or metadata address.
/// Host bits must be clear: `192.168.1.1/8` would otherwise widen to 192/8.
pub(crate) fn is_private_cidr(cidr: &str) -> bool {
    let Some((address, prefix)) = cidr.split_once('/') else {
        return false;
    };
    let Ok(address) = address.parse::<std::net::Ipv4Addr>() else {
        return false;
    };
    let Ok(prefix_number) = prefix.parse::<u8>() else {
        return false;
    };
    // The CRD pattern accepts only `8`..`32` without leading zeros; match it so a contract
    // written around the CRD cannot smuggle `/08` into a NetworkPolicy.
    if !(8..=32).contains(&prefix_number)
        || prefix_number.to_string() != prefix
        || !address.is_private()
    {
        return false;
    }
    let [first, second, _, _] = address.octets();
    let block_prefix = match (first, second) {
        (10, _) => 8,
        (172, 16..=31) => 12,
        (192, 168) => 16,
        _ => return false,
    };
    // The network must be canonical and must stay inside its block: `192.168.0.0/15` is
    // canonical but reaches public 192.169/16, and `192.168.1.1/8` would widen to 192/8.
    prefix_number >= block_prefix
        && u32::from(address) & (u32::MAX << (32 - prefix_number)) == u32::from(address)
}

/// The scheme and host of the platform's Keycloak: the one derivation of the identity-provider
/// address. [`issuer_url`] appends the realm and `keycloak::env_config_map` uses it as
/// `KC_HOSTNAME`.
///
/// 1. `identity.issuerUrl` set: that URL, `https://` only and ending in `/realms/stardelt`;
/// 2. else `ingress.enabled`: `https://id.<baseDomain>`;
/// 3. else: the in-cluster Service, `http://keycloak.<namespace>.svc.cluster.local:8080`.
pub fn keycloak_host(spec: &PlatformInstanceSpec) -> Result<String, IdentityError> {
    if spec.identity.mode != IdentityMode::Platform {
        return Err(IdentityError(
            "the platform's Keycloak runs only with identity.mode platform".into(),
        ));
    }
    if let Some(url) = spec.identity.issuer_url.as_deref() {
        return platform_issuer_host(url);
    }
    if spec.ingress.enabled {
        return Ok(format!("https://id.{}", base_domain(spec)?));
    }
    Ok(format!(
        "http://keycloak.{}.svc.cluster.local:8080",
        spec.namespace
    ))
}

/// The host of an explicit platform-mode `identity.issuerUrl`: `https://` (after trimming
/// whitespace and a trailing slash) and ending in `/realms/stardelt`. The administrator bringing
/// their own ingress names the issuer; `KC_HOSTNAME` is this value.
fn platform_issuer_host(url: &str) -> Result<String, IdentityError> {
    let url = url.trim().trim_end_matches('/');
    let rest = url
        .strip_prefix("https://")
        .ok_or_else(|| IdentityError("identity.issuerUrl must be an https:// URL".into()))?;
    let realm = format!("/realms/{PLATFORM_REALM}");
    let host = rest.strip_suffix(&realm).ok_or_else(|| {
        IdentityError(format!(
            "identity.issuerUrl in platform mode must end in /realms/{PLATFORM_REALM}"
        ))
    })?;
    if host.is_empty() || host.contains('/') || host.chars().any(char::is_whitespace) {
        return Err(IdentityError(
            "identity.issuerUrl must be an https:// URL".into(),
        ));
    }
    Ok(format!("https://{host}"))
}

/// The issuer URL components must trust: one derivation for `platform` (see
/// [`keycloak_host`]), the given URL for `external`.
pub fn issuer_url(spec: &PlatformInstanceSpec) -> Result<Option<String>, IdentityError> {
    match spec.identity.mode {
        IdentityMode::None => Ok(None),
        IdentityMode::Platform => Ok(Some(format!(
            "{}/realms/{PLATFORM_REALM}",
            keycloak_host(spec)?
        ))),
        IdentityMode::External => {
            let url = spec.identity.issuer_url.as_deref().ok_or_else(|| {
                IdentityError("identity.mode external needs identity.issuerUrl".into())
            })?;
            if !url.starts_with("https://") {
                return Err(IdentityError(
                    "identity.issuerUrl must be an https:// URL".into(),
                ));
            }
            Ok(Some(url.trim_end_matches('/').to_string()))
        }
    }
}

/// The OAuth2 token endpoint components exchange client credentials at: derived for
/// `platform` (the Keycloak this platform deploys), given for `external`.
pub fn token_endpoint(spec: &PlatformInstanceSpec) -> Result<Option<String>, IdentityError> {
    let Some(issuer) = issuer_url(spec)? else {
        return Ok(None);
    };
    let endpoint = match spec.identity.mode {
        IdentityMode::External => spec
            .identity
            .token_endpoint
            .clone()
            .ok_or_else(|| IdentityError("external mode needs tokenEndpoint".into()))?,
        _ => format!(
            "{}/protocol/openid-connect/token",
            issuer.trim_end_matches('/')
        ),
    };
    Ok(Some(endpoint))
}

/// The token endpoint a workload inside the cluster exchanges client credentials at: the
/// platform Keycloak's own Service for `platform`, so the request never leaves the cluster
/// (`KC_HOSTNAME` keeps the token's `iss` the issuer the contract publishes); the provider's
/// `tokenEndpoint` for `external`.
pub fn token_endpoint_in_cluster(
    spec: &PlatformInstanceSpec,
) -> Result<Option<String>, IdentityError> {
    match spec.identity.mode {
        IdentityMode::Platform => Ok(Some(format!(
            "http://keycloak.{}.svc.cluster.local:8080/realms/{}/protocol/openid-connect/token",
            spec.namespace, PLATFORM_REALM
        ))),
        _ => token_endpoint(spec),
    }
}

/// The JWKS URL a component without discovery reads: derived in-cluster for `platform`,
/// given for `external`.
pub fn jwks_uri(spec: &PlatformInstanceSpec) -> Result<Option<String>, IdentityError> {
    match spec.identity.mode {
        IdentityMode::None => Ok(None),
        IdentityMode::Platform => Ok(Some(format!(
            "http://keycloak.{}.svc.cluster.local:8080/realms/{}/protocol/openid-connect/certs",
            spec.namespace, PLATFORM_REALM
        ))),
        IdentityMode::External => {
            let url = spec.identity.jwks_uri.as_deref().ok_or_else(|| {
                IdentityError("identity.mode external needs identity.jwksUri".into())
            })?;
            if !url.starts_with("https://") {
                return Err(IdentityError(
                    "identity.jwksUri must be an https:// URL".into(),
                ));
            }
            Ok(Some(url.trim_end_matches('/').to_string()))
        }
    }
}

/// The base domain of the instance, or the reason it cannot be used. `keycloak.rs` renders the
/// realm hosts and `KC_HOSTNAME` from the same value.
pub(crate) fn base_domain(spec: &PlatformInstanceSpec) -> Result<&str, IdentityError> {
    spec.base_domain
        .as_deref()
        .ok_or_else(|| IdentityError("identity needs baseDomain".into()))
}

/// The application hosts of one instance: Nova answers on the base domain, every other
/// application on a subdomain. The platform-mode realm and the external-mode checklist both
/// build their redirect URIs from these, so the two cannot disagree.
pub(crate) struct Hosts {
    pub(crate) nova: String,
    pub(crate) trino: String,
    pub(crate) lakekeeper: String,
    pub(crate) superset: String,
    pub(crate) airflow: String,
    pub(crate) jupyter: String,
}

/// The hosts one instance is served under. The single place the subdomain pattern lives.
pub(crate) fn hosts(domain: &str) -> Hosts {
    Hosts {
        nova: domain.to_string(),
        trino: format!("trino.{domain}"),
        lakekeeper: format!("lakekeeper.{domain}"),
        superset: format!("superset.{domain}"),
        airflow: format!("airflow.{domain}"),
        jupyter: format!("jupyter.{domain}"),
    }
}

/// The in-cluster Trino URL components read. With an authenticator on (`operator#215`) the
/// only endpoint that answers is the HTTPS listener; without one, Trino keeps the plain
/// development endpoint. The name is in the coordinator certificate's SANs
/// (`provision.rs::trino_coordinator_certificate`) and Nova mounts Secret `trino-ca`.
pub fn trino_url(namespace: &str, authenticated: bool) -> String {
    if authenticated {
        format!("https://trino.{namespace}.svc.cluster.local:8443")
    } else {
        format!("http://trino.{namespace}.svc.cluster.local:8080")
    }
}

/// The data of ConfigMap `stardelt-identity`, or `None` when sign-in is off (no ConfigMap exists
/// then; components read its absence as "no identity provider").
pub fn contract(
    spec: &PlatformInstanceSpec,
) -> Result<Option<BTreeMap<String, String>>, IdentityError> {
    validate(spec)?;
    let Some(issuer) = issuer_url(spec)? else {
        return Ok(None);
    };
    let Some(endpoint) = token_endpoint(spec)? else {
        return Ok(None);
    };
    let Some(jwks) = jwks_uri(spec)? else {
        return Ok(None);
    };
    let Some(in_cluster) = token_endpoint_in_cluster(spec)? else {
        return Ok(None);
    };
    let domain = base_domain(spec)?;
    let mut data = BTreeMap::from([
        ("issuerUrl".to_string(), issuer),
        ("tokenEndpoint".to_string(), endpoint),
        ("tokenEndpointInCluster".to_string(), in_cluster),
        ("jwksUri".to_string(), jwks),
        (
            "groupClaim".to_string(),
            spec.identity.effective_group_claim().to_string(),
        ),
        ("adminGroup".to_string(), spec.identity.admin_group.clone()),
        ("authMode".to_string(), "oidc".to_string()),
        // Nova answers on the base domain itself; every other application on a subdomain.
        ("publicUrl".to_string(), format!("https://{domain}")),
    ]);
    // A contract exists only when sign-in is on, which is exactly when Trino's identity
    // overlay (`values/trino-identity.yaml`) is applied — so this is the HTTPS listener.
    data.insert("trinoUrl".to_string(), trino_url(&spec.namespace, true));
    if spec.identity.mode == IdentityMode::External
        && !spec.identity.token_endpoint_cidrs.is_empty()
    {
        data.insert(
            "tokenEndpointCidrs".to_string(),
            spec.identity.token_endpoint_cidrs.join(","),
        );
    }
    if spec.identity.mode == IdentityMode::External {
        let provider = match spec.identity.provider {
            IdentityProvider::Oidc => "oidc",
            IdentityProvider::Entra => "entra",
        };
        let audience = spec
            .identity
            .api_audience
            .clone()
            .ok_or_else(|| IdentityError("external mode needs apiAudience".into()))?;
        data.insert("provider".to_string(), provider.to_string());
        data.insert("apiAudience".to_string(), audience);
    }
    Ok(Some(data))
}

/// The ConfigMap `stardelt-identity` to apply in `namespace`, or `None` when sign-in is off.
///
/// It carries no owner reference: uninstalling the platform keeps the contract (decision D18,
/// `deletionPolicy: Retain`), and the chart or `scripts/identity-bootstrap.sh` may already own
/// other keys of the same object, which server-side apply leaves alone;
/// `trinoUrl` is the operator's own field and is taken over on a namespace cut over from the
/// platform's scripts.
pub fn config_map(
    spec: &PlatformInstanceSpec,
    namespace: &str,
) -> Result<Option<ConfigMap>, IdentityError> {
    let Some(data) = contract(spec)? else {
        return Ok(None);
    };
    Ok(Some(ConfigMap {
        metadata: ObjectMeta {
            name: Some(CONFIGMAP_NAME.to_string()),
            namespace: Some(namespace.to_string()),
            labels: Some(BTreeMap::from([
                (
                    "app.kubernetes.io/part-of".to_string(),
                    "stardelt".to_string(),
                ),
                (
                    MODE_LABEL.to_string(),
                    mode_label(spec.identity.mode).to_string(),
                ),
            ])),
            ..ObjectMeta::default()
        },
        data: Some(data),
        ..ConfigMap::default()
    }))
}

/// Value of [`MODE_LABEL`].
pub fn mode_label(mode: IdentityMode) -> &'static str {
    match mode {
        IdentityMode::None => "none",
        IdentityMode::Platform => "platform",
        IdentityMode::External => "external",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crd::{
        ClientSecretRef, IdentityClient, IdentityLdap, IdentityLdapBindSecret, IdentitySpec,
    };

    fn spec(identity: IdentitySpec, base_domain: Option<&str>) -> PlatformInstanceSpec {
        serde_json::from_value(serde_json::json!({
            "identity": identity,
            "ingress": { "enabled": true },
            "baseDomain": base_domain,
        }))
        .expect("a PlatformInstanceSpec")
    }

    fn secret_ref(name: &str) -> ClientSecretRef {
        ClientSecretRef {
            name: name.into(),
            key: "client-secret".into(),
        }
    }

    fn client(client_id: &str, secret: Option<ClientSecretRef>) -> IdentityClient {
        IdentityClient {
            client_id: client_id.into(),
            client_secret_ref: secret,
        }
    }

    fn external(url: &str) -> IdentitySpec {
        IdentitySpec {
            mode: IdentityMode::External,
            issuer_url: Some(url.into()),
            token_endpoint: Some(format!("{}/token", url.trim_end_matches('/'))),
            jwks_uri: Some("https://idp.example.com/keys".into()),
            api_audience: Some("api://stardelt".into()),
            clients: BTreeMap::from([(
                "nova".to_string(),
                client("nova-client", Some(secret_ref("idp-nova"))),
            )]),
            ..IdentitySpec::default()
        }
    }

    fn err(spec: &PlatformInstanceSpec) -> String {
        validate(spec).expect_err("invalid identity").0
    }

    #[test]
    fn external_needs_issuer_audience_and_a_nova_client() {
        let valid = spec(
            external("https://idp.example.com"),
            Some("data.example.com"),
        );
        assert_eq!(validate(&valid), Ok(()));

        let mut no_issuer = external("https://idp.example.com");
        no_issuer.issuer_url = None;
        assert_eq!(
            err(&spec(no_issuer, Some("data.example.com"))),
            "external mode needs issuerUrl"
        );

        let http = spec(external("http://idp.example.com"), Some("data.example.com"));
        assert!(err(&http).contains("https"));

        let mut no_audience = external("https://idp.example.com");
        no_audience.api_audience = None;
        assert_eq!(
            err(&spec(no_audience, Some("data.example.com"))),
            "external mode needs apiAudience"
        );

        let mut no_nova = external("https://idp.example.com");
        no_nova.clients.clear();
        assert_eq!(
            err(&spec(no_nova, Some("data.example.com"))),
            "external mode needs a nova client"
        );
    }

    #[test]
    fn platform_mode_refuses_clients_and_audience() {
        let platform = |identity: IdentitySpec| {
            spec(
                IdentitySpec {
                    mode: IdentityMode::Platform,
                    ..identity
                },
                Some("data.example.com"),
            )
        };
        let message =
            "platform mode creates its own clients: leave provider, apiAudience and clients out";
        assert_eq!(
            err(&platform(IdentitySpec {
                api_audience: Some("api://stardelt".into()),
                ..IdentitySpec::default()
            })),
            message
        );
        assert_eq!(
            err(&platform(IdentitySpec {
                clients: BTreeMap::from([(
                    "nova".to_string(),
                    client("nova-client", Some(secret_ref("idp-nova"))),
                )]),
                ..IdentitySpec::default()
            })),
            message
        );
        assert_eq!(
            err(&platform(IdentitySpec {
                provider: IdentityProvider::Entra,
                ..IdentitySpec::default()
            })),
            message
        );
    }

    #[test]
    fn none_mode_refuses_clients() {
        let with_clients = IdentitySpec {
            clients: BTreeMap::from([(
                "nova".to_string(),
                client("nova-client", Some(secret_ref("idp-nova"))),
            )]),
            ..IdentitySpec::default()
        };
        assert_eq!(
            err(&spec(with_clients, None)),
            "platform mode creates its own clients: leave provider, apiAudience and clients out"
        );
    }

    #[test]
    fn client_names_are_limited_to_the_known_set() {
        let mut id = external("https://idp.example.com");
        id.clients.insert(
            "bogus".to_string(),
            client("bogus-client", Some(secret_ref("idp-bogus"))),
        );
        assert_eq!(
            err(&spec(id, Some("data.example.com"))),
            "client names are nova, trino, lakekeeper, superset, airflow, jupyterhub and trino-group-sync"
        );
    }

    #[test]
    fn every_client_but_lakekeeper_needs_a_secret_ref() {
        let mut id = external("https://idp.example.com");
        id.clients
            .insert("trino".to_string(), client("trino-client", None));
        assert_eq!(
            err(&spec(id, Some("data.example.com"))),
            "every client except lakekeeper needs a clientSecretRef"
        );

        let mut fixed = external("https://idp.example.com");
        fixed.clients.insert(
            "trino".to_string(),
            client("trino-client", Some(secret_ref("idp-trino"))),
        );
        assert_eq!(validate(&spec(fixed, Some("data.example.com"))), Ok(()));
    }

    #[test]
    fn lakekeeper_may_be_public() {
        let mut id = external("https://idp.example.com");
        id.clients
            .insert("lakekeeper".to_string(), client("lakekeeper-client", None));
        assert_eq!(validate(&spec(id, Some("data.example.com"))), Ok(()));
    }

    #[test]
    fn secret_ref_key_defaults_to_client_secret() {
        let secret: ClientSecretRef =
            serde_json::from_value(serde_json::json!({ "name": "idp-nova" })).unwrap();
        assert_eq!(secret.key, "client-secret");
    }

    #[test]
    fn entra_defaults_the_group_claim_to_roles() {
        assert_eq!(
            IdentitySpec {
                provider: IdentityProvider::Entra,
                ..IdentitySpec::default()
            }
            .effective_group_claim(),
            "roles"
        );
    }

    #[test]
    fn oidc_defaults_it_to_groups() {
        assert_eq!(IdentitySpec::default().effective_group_claim(), "groups");
    }

    #[test]
    fn an_explicit_group_claim_wins() {
        for provider in [IdentityProvider::Oidc, IdentityProvider::Entra] {
            assert_eq!(
                IdentitySpec {
                    provider,
                    group_claim: Some("custom-groups".into()),
                    ..IdentitySpec::default()
                }
                .effective_group_claim(),
                "custom-groups"
            );
        }
    }

    #[test]
    fn contract_publishes_provider_and_audience_for_external_only() {
        let external_instance = spec(
            external("https://idp.example.com"),
            Some("data.example.com"),
        );
        let data = contract(&external_instance).unwrap().unwrap();
        assert_eq!(data["provider"], "oidc");
        assert_eq!(data["apiAudience"], "api://stardelt");

        let mut entra = external("https://login.microsoftonline.com/tenant/v2.0");
        entra.provider = IdentityProvider::Entra;
        let data = contract(&spec(entra, Some("data.example.com")))
            .unwrap()
            .unwrap();
        assert_eq!(data["provider"], "entra");
        assert_eq!(data["groupClaim"], "roles");

        let platform = spec(
            IdentitySpec {
                mode: IdentityMode::Platform,
                ..IdentitySpec::default()
            },
            Some("data.example.com"),
        );
        let data = contract(&platform).unwrap().unwrap();
        assert!(!data.contains_key("provider"));
        assert!(!data.contains_key("apiAudience"));
        assert_eq!(data["groupClaim"], "groups");
    }

    #[test]
    fn user_claim_is_oid_for_entra_and_sub_otherwise() {
        let entra = spec(
            IdentitySpec {
                provider: IdentityProvider::Entra,
                ..IdentitySpec::default()
            },
            Some("data.example.com"),
        );
        assert_eq!(user_claim(&entra), "oid");
        let oidc = spec(IdentitySpec::default(), Some("data.example.com"));
        assert_eq!(user_claim(&oidc), "sub");
    }

    #[test]
    fn without_sign_in_there_is_no_contract() {
        let s = spec(IdentitySpec::default(), None);
        assert_eq!(contract(&s), Ok(None));
        assert_eq!(issuer_url(&s), Ok(None));
    }

    #[test]
    fn the_platform_mode_derives_the_keycloak_issuer_from_the_base_domain() {
        let s = spec(
            IdentitySpec {
                mode: IdentityMode::Platform,
                ..IdentitySpec::default()
            },
            Some("alpha.dev.stardelt.io"),
        );
        let data = contract(&s).unwrap().unwrap();
        assert_eq!(
            data["issuerUrl"],
            "https://id.alpha.dev.stardelt.io/realms/stardelt"
        );
        assert_eq!(
            data["tokenEndpoint"],
            "https://id.alpha.dev.stardelt.io/realms/stardelt/protocol/openid-connect/token"
        );
        assert_eq!(data["publicUrl"], "https://alpha.dev.stardelt.io");
        assert_eq!(data["authMode"], "oidc");
        assert_eq!(data["groupClaim"], "groups");
        assert_eq!(data["adminGroup"], "stardelt-admins");
    }

    /// Rule 2: no ingress, no explicit issuer — the address that answers inside the cluster.
    #[test]
    fn the_platform_mode_without_ingress_derives_the_in_cluster_issuer() {
        let s: PlatformInstanceSpec = serde_json::from_value(serde_json::json!({
            "namespace": "data",
            "baseDomain": "data.example.com",
            "identity": { "mode": "platform" },
        }))
        .expect("a PlatformInstanceSpec");
        let data = contract(&s).unwrap().unwrap();
        assert_eq!(
            data["issuerUrl"],
            "http://keycloak.data.svc.cluster.local:8080/realms/stardelt"
        );
        assert_eq!(
            data["tokenEndpoint"],
            "http://keycloak.data.svc.cluster.local:8080/realms/stardelt/protocol/openid-connect/token"
        );
        assert_eq!(data["tokenEndpointInCluster"], data["tokenEndpoint"]);
        assert_eq!(
            data["jwksUri"],
            "http://keycloak.data.svc.cluster.local:8080/realms/stardelt/protocol/openid-connect/certs"
        );
        assert_eq!(
            keycloak_host(&s).unwrap(),
            "http://keycloak.data.svc.cluster.local:8080"
        );
    }

    /// Rule 3: the administrator brings their own ingress and names the issuer; the realm is
    /// split off for `KC_HOSTNAME`.
    #[test]
    fn the_platform_mode_takes_an_explicit_issuer() {
        let s: PlatformInstanceSpec = serde_json::from_value(serde_json::json!({
            "namespace": "data",
            "baseDomain": "data.example.com",
            "identity": {
                "mode": "platform",
                "issuerUrl": " https://sso.example.org/realms/stardelt/ ",
            },
        }))
        .expect("a PlatformInstanceSpec");
        assert_eq!(validate(&s), Ok(()));
        assert_eq!(keycloak_host(&s).unwrap(), "https://sso.example.org");
        let data = contract(&s).unwrap().unwrap();
        assert_eq!(data["issuerUrl"], "https://sso.example.org/realms/stardelt");
        assert_eq!(
            data["tokenEndpoint"],
            "https://sso.example.org/realms/stardelt/protocol/openid-connect/token"
        );
        assert_eq!(
            data["tokenEndpointInCluster"],
            "http://keycloak.data.svc.cluster.local:8080/realms/stardelt/protocol/openid-connect/token",
            "workloads still exchange credentials at the in-cluster Service"
        );
    }

    #[test]
    fn a_platform_issuer_must_be_https_and_name_the_realm() {
        let platform = |url: &str| {
            spec(
                IdentitySpec {
                    mode: IdentityMode::Platform,
                    issuer_url: Some(url.into()),
                    ..IdentitySpec::default()
                },
                Some("d.example.com"),
            )
        };
        assert_eq!(
            err(&platform("http://id.example.com/realms/stardelt")),
            "identity.issuerUrl must be an https:// URL"
        );
        for url in [
            "https://id.example.com",
            "https://id.example.com/realms/other",
        ] {
            assert_eq!(
                err(&platform(url)),
                "identity.issuerUrl in platform mode must end in /realms/stardelt"
            );
        }
        assert_eq!(
            validate(&platform("https://id.example.com/realms/stardelt")),
            Ok(())
        );

        let none = spec(
            IdentitySpec {
                issuer_url: Some("https://idp.example.com".into()),
                ..IdentitySpec::default()
            },
            Some("d.example.com"),
        );
        assert_eq!(
            err(&none),
            "mode none has no identity provider; leave identity.issuerUrl out"
        );
    }

    #[test]
    fn contract_points_nova_at_the_tls_endpoint() {
        let s: PlatformInstanceSpec = serde_json::from_value(serde_json::json!({
            "namespace": "data",
            "baseDomain": "alpha.example.com",
            "identity": {"mode": "platform"},
        }))
        .expect("a PlatformInstanceSpec");
        let data = contract(&s).unwrap().unwrap();
        assert_eq!(
            data["trinoUrl"],
            "https://trino.data.svc.cluster.local:8443"
        );
        // Without sign-in there is no contract, so Nova keeps its development default.
        assert_eq!(contract(&spec(IdentitySpec::default(), None)), Ok(None));
    }

    #[test]
    fn the_external_mode_passes_the_issuer_through_without_a_trailing_slash() {
        let s = spec(
            external("https://login.microsoftonline.com/tenant-id/v2.0/"),
            Some("data.example.com"),
        );
        let data = contract(&s).unwrap().unwrap();
        assert_eq!(
            data["issuerUrl"],
            "https://login.microsoftonline.com/tenant-id/v2.0"
        );
        assert_eq!(
            data["tokenEndpoint"],
            "https://login.microsoftonline.com/tenant-id/v2.0/token"
        );
        assert_eq!(data["publicUrl"], "https://data.example.com");
    }

    #[test]
    fn custom_claim_and_admin_group_are_carried() {
        let mut id = external("https://idp.example.com");
        id.group_claim = Some("roles".into());
        id.admin_group = "data-platform-admins".into();
        let data = contract(&spec(id, Some("data.example.com")))
            .unwrap()
            .unwrap();
        assert_eq!(data["groupClaim"], "roles");
        assert_eq!(data["adminGroup"], "data-platform-admins");
    }

    #[test]
    fn broken_settings_are_errors() {
        let no_url = spec(
            IdentitySpec {
                mode: IdentityMode::External,
                ..IdentitySpec::default()
            },
            Some("d.example.com"),
        );
        assert!(contract(&no_url).unwrap_err().0.contains("issuerUrl"));
        let http = spec(external("http://idp.example.com"), Some("d.example.com"));
        assert!(contract(&http).unwrap_err().0.contains("https"));
        let no_domain = spec(external("https://idp.example.com"), None);
        assert!(contract(&no_domain).unwrap_err().0.contains("baseDomain"));
    }

    #[test]
    fn an_external_instance_without_a_token_endpoint_is_refused() {
        let mut no_endpoint = external("https://idp.example.com");
        no_endpoint.token_endpoint = None;
        assert_eq!(
            err(&spec(no_endpoint, Some("d.example.com"))),
            "external mode needs tokenEndpoint"
        );
    }

    #[test]
    fn contract_publishes_the_in_cluster_token_endpoint_for_both_modes() {
        let platform = spec(
            IdentitySpec {
                mode: IdentityMode::Platform,
                ..IdentitySpec::default()
            },
            Some("data.example.com"),
        );
        let data = contract(&platform).unwrap().unwrap();
        assert_eq!(
            data["tokenEndpointInCluster"],
            "http://keycloak.stardelt.svc.cluster.local:8080/realms/stardelt/protocol/openid-connect/token"
        );
        assert_eq!(
            data["tokenEndpoint"],
            "https://id.data.example.com/realms/stardelt/protocol/openid-connect/token"
        );

        let external_instance = spec(
            external("https://idp.example.com"),
            Some("data.example.com"),
        );
        let data = contract(&external_instance).unwrap().unwrap();
        assert_eq!(data["tokenEndpointInCluster"], data["tokenEndpoint"]);
    }

    #[test]
    fn contract_publishes_the_jwks_url_for_both_modes() {
        let platform = spec(
            IdentitySpec {
                mode: IdentityMode::Platform,
                ..IdentitySpec::default()
            },
            Some("data.example.com"),
        );
        let data = contract(&platform).unwrap().unwrap();
        assert_eq!(
            data["jwksUri"],
            "http://keycloak.stardelt.svc.cluster.local:8080/realms/stardelt/protocol/openid-connect/certs"
        );

        let external_instance = spec(
            external("https://idp.example.com"),
            Some("data.example.com"),
        );
        let data = contract(&external_instance).unwrap().unwrap();
        assert_eq!(data["jwksUri"], "https://idp.example.com/keys");
    }

    #[test]
    fn external_mode_needs_a_jwks_uri() {
        let mut no_jwks = external("https://idp.example.com");
        no_jwks.jwks_uri = None;
        assert_eq!(
            err(&spec(no_jwks, Some("d.example.com"))),
            "external mode needs jwksUri"
        );
        let mut http = external("https://idp.example.com");
        http.jwks_uri = Some("http://idp.example.com/keys".into());
        assert_eq!(
            err(&spec(http, Some("d.example.com"))),
            "identity.jwksUri must be an https:// URL"
        );
    }

    #[test]
    fn platform_mode_leaves_the_jwks_uri_out() {
        let platform = IdentitySpec {
            mode: IdentityMode::Platform,
            jwks_uri: Some("https://elsewhere.example.com/keys".into()),
            ..IdentitySpec::default()
        };
        assert_eq!(
            err(&spec(platform, Some("d.example.com"))),
            "platform mode derives the JWKS URL; leave identity.jwksUri out"
        );
    }

    #[test]
    fn a_platform_instance_must_not_write_the_token_endpoint() {
        let mut platform = IdentitySpec {
            mode: IdentityMode::Platform,
            token_endpoint: Some("https://elsewhere.example.com/token".into()),
            ..IdentitySpec::default()
        };
        assert_eq!(
            err(&spec(platform.clone(), Some("d.example.com"))),
            "identity.mode platform derives the token endpoint from the issuer; leave identity.tokenEndpoint out"
        );
        platform.token_endpoint = None;
        assert_eq!(validate(&spec(platform, Some("d.example.com"))), Ok(()));
    }

    #[test]
    fn the_config_map_is_named_labelled_and_carries_the_contract() {
        let s = spec(
            external("https://idp.example.com"),
            Some("data.example.com"),
        );
        let cm = config_map(&s, "stardelt").unwrap().unwrap();
        assert_eq!(cm.metadata.name.as_deref(), Some("stardelt-identity"));
        assert_eq!(cm.metadata.namespace.as_deref(), Some("stardelt"));
        let labels = cm.metadata.labels.unwrap();
        assert_eq!(labels["stardelt.io/identity-mode"], "external");
        assert_eq!(labels["app.kubernetes.io/part-of"], "stardelt");
        assert!(
            cm.metadata.owner_references.is_none(),
            "uninstalling keeps the contract"
        );
        let data = cm.data.unwrap();
        assert_eq!(data["issuerUrl"], "https://idp.example.com");
        assert_eq!(data["tokenEndpoint"], "https://idp.example.com/token");
    }

    #[test]
    fn without_sign_in_there_is_no_config_map_and_bad_settings_are_errors() {
        assert!(
            config_map(&spec(IdentitySpec::default(), None), "stardelt")
                .unwrap()
                .is_none()
        );
        assert!(
            config_map(
                &spec(external("http://x"), Some("d.example.com")),
                "stardelt"
            )
            .is_err()
        );
    }

    #[test]
    fn the_mode_label_matches_the_chart() {
        assert_eq!(mode_label(IdentityMode::None), "none");
        assert_eq!(mode_label(IdentityMode::Platform), "platform");
        assert_eq!(mode_label(IdentityMode::External), "external");
    }

    #[test]
    fn the_schema_carries_the_cel_rules_and_the_fields_default_sensibly() {
        use kube::CustomResourceExt;
        let crd = serde_json::to_string(&crate::crd::PlatformInstance::crd()).unwrap();
        assert!(crd.contains("identity.mode external needs identity.issuerUrl"));
        assert!(crd.contains("baseDomain"));
        for message in [
            "platform mode creates its own clients: leave provider, apiAudience and clients out",
            "external mode needs issuerUrl",
            "identity.issuerUrl must be an https:// URL",
            "external mode needs jwksUri",
            "external mode needs apiAudience",
            "external mode needs a nova client",
            "client names are nova, trino, lakekeeper, superset, airflow, jupyterhub and trino-group-sync",
            "every client except lakekeeper needs a clientSecretRef",
            "identity.ldap.port must be 636 when tls is ldaps",
            "identity.ldap.port 636 needs tls: ldaps",
        ] {
            assert!(crd.contains(message), "the schema carries: {message}");
        }
        let s: PlatformInstanceSpec = serde_json::from_value(serde_json::json!({})).unwrap();
        assert_eq!(s.identity, IdentitySpec::default());
        assert_eq!(s.base_domain, None);
    }

    #[test]
    fn ldap_tls_and_the_port_must_pair() {
        let ldap = |tls, port| IdentityLdap {
            host: "dir.example.com".into(),
            port,
            tls,
            users_dn: "ou=people,dc=example,dc=org".into(),
            group_dn: "ou=groups,dc=example,dc=org".into(),
            bind_secret_ref: IdentityLdapBindSecret {
                name: "corp-directory".into(),
                dn_key: "bind-dn".into(),
                password_key: "bind-password".into(),
            },
            sync_seconds: 3600,
        };
        let platform = |ldap| {
            spec(
                IdentitySpec {
                    mode: IdentityMode::Platform,
                    ldap: Some(ldap),
                    ..IdentitySpec::default()
                },
                Some("data.example.com"),
            )
        };

        assert_eq!(
            err(&platform(ldap(IdentityLdapTls::Ldaps, 389))),
            "identity.ldap.port must be 636 when tls is ldaps"
        );
        assert_eq!(
            err(&platform(ldap(IdentityLdapTls::Starttls, 636))),
            "identity.ldap.port 636 needs tls: ldaps"
        );
        assert_eq!(
            err(&platform(ldap(IdentityLdapTls::None, 636))),
            "identity.ldap.port 636 needs tls: ldaps"
        );
        assert_eq!(
            validate(&platform(ldap(IdentityLdapTls::Ldaps, 636))),
            Ok(())
        );
    }

    #[test]
    fn the_token_endpoint_cidrs_are_published_for_an_external_provider_only() {
        let mut with_cidrs = external("https://idp.example.com");
        with_cidrs.token_endpoint_cidrs = vec!["10.20.0.0/16".into(), "192.168.5.10/32".into()];
        let published = contract(&spec(with_cidrs, Some("data.example.com")))
            .expect("contract")
            .expect("a contract");
        assert_eq!(
            published.get("tokenEndpointCidrs").map(String::as_str),
            Some("10.20.0.0/16,192.168.5.10/32")
        );

        let without = contract(&spec(
            external("https://idp.example.com"),
            Some("data.example.com"),
        ))
        .expect("contract")
        .expect("a contract");
        assert!(!without.contains_key("tokenEndpointCidrs"));
    }

    #[test]
    fn token_endpoint_cidrs_must_be_private_and_external() {
        for cidr in [
            "0.0.0.0/0",
            "8.8.8.0/24",
            "169.254.169.254/32",
            "10.0.0.0/7",
            "10.0.0.0",
            "fd00::/8",
            // Host bits set: the address is private but the *network* is not.
            "192.168.1.1/8",
            "172.16.0.1/8",
            "10.0.0.1/8",
            // Canonical but wider than the private block it starts in.
            "192.168.0.0/15",
            "172.16.0.0/11",
            // Leading zero: outside the CRD's pattern, and not a canonical prefix.
            "10.0.0.0/08",
        ] {
            let mut identity = external("https://idp.example.com");
            identity.token_endpoint_cidrs = vec![cidr.into()];
            let message = err(&spec(identity, Some("data.example.com")));
            assert!(message.contains("tokenEndpointCidrs"), "{cidr}: {message}");
        }

        let mut too_many = external("https://idp.example.com");
        too_many.token_endpoint_cidrs = (0..9).map(|i| format!("10.{i}.0.0/16")).collect();
        let message = err(&spec(too_many, Some("data.example.com")));
        assert!(message.contains("at most 8"), "nine entries: {message}");

        let platform = spec(
            IdentitySpec {
                mode: IdentityMode::Platform,
                token_endpoint_cidrs: vec!["10.0.0.0/8".into()],
                ..IdentitySpec::default()
            },
            Some("data.example.com"),
        );
        assert_eq!(
            err(&platform),
            "identity.tokenEndpointCidrs is for an external provider only; leave it out"
        );
    }
}
