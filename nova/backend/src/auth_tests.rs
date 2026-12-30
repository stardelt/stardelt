use super::*;

fn principal_with_token(token: Option<&str>) -> Principal {
    Principal {
        identity: Identity {
            sub: "s".into(),
            display_name: "u".into(),
            email: None,
            name: None,
            groups: vec![],
            roles: vec![],
            groups_overage: false,
            is_admin: false,
        },
        via: "session",
        access_token: token.map(Secret::new),
        client_id: None,
    }
}

/// The rule in one place: forward only when asked, only for somebody signed in, and
/// never a token that is not there. `dev` mode has no token, which is the honest answer.
#[test]
fn upstream_authorization_is_gated() {
    let signed_in = principal_with_token(Some("tok"));
    assert_eq!(
        upstream_authorization(true, Some(&signed_in)).as_deref(),
        Some("Bearer tok")
    );
    // Off by default: the platform has to ask.
    assert_eq!(upstream_authorization(false, Some(&signed_in)), None);
    // Nobody signed in (dev mode, or an anonymous call).
    assert_eq!(upstream_authorization(true, None), None);
    // Signed in without a token (a dev session).
    let no_token = principal_with_token(None);
    assert_eq!(upstream_authorization(true, Some(&no_token)), None);
}

#[test]
fn forwarded_tokens_are_redacted_in_debug_output() {
    let p = principal_with_token(Some("super-secret-token"));
    let rendered = format!("{p:?}");
    assert!(!rendered.contains("super-secret-token"), "{rendered}");
    assert!(rendered.contains("[redacted]"), "{rendered}");
}

/// The admin middleware must read the extension type `require_auth` actually inserts.
/// It shipped reading `Identity` instead of `Principal`, which refused *everyone*
/// including administrators — a bug no other test could see, because the mismatch is
/// invisible until a request flows through both layers.
#[tokio::test]
async fn admin_layer_allows_admins_only() {
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    fn ident(admin: bool) -> Identity {
        Identity {
            sub: "s".into(),
            display_name: "u".into(),
            email: None,
            name: None,
            groups: vec![],
            roles: vec![],
            groups_overage: false,
            is_admin: admin,
        }
    }

    async fn status_for(identity: Option<Identity>) -> StatusCode {
        let app = Router::new()
            .route("/x", get(|| async { StatusCode::OK }))
            .layer(axum::middleware::from_fn(require_admin))
            // Applied last = outermost, so the extension exists before the check runs —
            // the same order `main` builds.
            .layer(axum::middleware::from_fn(
                move |mut req: Request<Body>, next: Next| {
                    let identity = identity.clone();
                    async move {
                        if let Some(identity) = identity {
                            req.extensions_mut().insert(Principal {
                                identity,
                                via: "session",
                                access_token: None,
                                client_id: None,
                            });
                        }
                        next.run(req).await
                    }
                },
            ));
        app.oneshot(Request::builder().uri("/x").body(Body::empty()).unwrap())
            .await
            .unwrap()
            .status()
    }

    assert_eq!(status_for(Some(ident(true))).await, StatusCode::OK);
    assert_eq!(status_for(Some(ident(false))).await, StatusCode::FORBIDDEN);
    assert_eq!(status_for(None).await, StatusCode::FORBIDDEN);
}
use axum::body::Body;
use axum::http::Request as HttpRequest;
use jsonwebtoken::{EncodingKey, Header, encode};
use serde_json::json;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU64, AtomicUsize, Ordering};
use tower::ServiceExt;

// Test-only RSA key (generated for these tests, never used anywhere else).
const TEST_KEY_DER: &[u8] = include_bytes!("testdata/test-rsa-pkcs1.der");
const TEST_KEY_N: &str = include_str!("testdata/test-rsa-n.txt");
const ISS: &str = "https://login.microsoftonline.com/tid/v2.0";
const CLIENT: &str = "nova";

fn now() -> u64 {
    jsonwebtoken::get_current_timestamp()
}

fn jwks() -> Vec<Jwk> {
    vec![
        serde_json::from_value(json!({
            "kty": "RSA", "use": "sig", "kid": "k1",
            "n": TEST_KEY_N.trim(), "e": "AQAB",
            // Entra adds fields like these; they must not break parsing.
            "x5t": "ignored", "issuer": ISS
        }))
        .unwrap(),
    ]
}

fn sign(claims: &Value, kid: Option<&str>) -> String {
    let mut h = Header::new(Algorithm::RS256);
    h.kid = kid.map(str::to_string);
    encode(&h, claims, &EncodingKey::from_rsa_der(TEST_KEY_DER)).unwrap()
}

fn base_claims() -> Value {
    json!({ "iss": ISS, "aud": CLIENT, "sub": "u-123", "exp": now() + 300, "nonce": "n0" })
}

fn aud() -> Vec<String> {
    vec![CLIENT.to_string()]
}

/// An ID-token expectation: `nonce` is `Some` for a code exchange, `None` for a
/// refresh response (which carries no nonce, and `id_token=true` says an ID token is
/// still what we expect).
fn expect_id_token<'a>(aud: &'a [String], nonce: Option<&'a str>) -> Expect<'a> {
    Expect {
        issuer: ISS,
        audiences: aud,
        client_id: CLIENT,
        id_token: true,
        nonce,
    }
}

/// An access-token expectation: `typ: ID` is refused.
fn expect_access<'a>(aud: &'a [String]) -> Expect<'a> {
    Expect {
        issuer: ISS,
        audiences: aud,
        client_id: CLIENT,
        id_token: false,
        nonce: None,
    }
}

// --- JWT validation --------------------------------------------------

#[test]
fn valid_id_token_passes() {
    let a = aud();
    let c = verify_jwt(
        &sign(&base_claims(), Some("k1")),
        &jwks(),
        &expect_id_token(&a, Some("n0")),
    )
    .unwrap();
    assert_eq!(c["sub"], "u-123");
}

#[test]
fn rejects_wrong_iss_aud_exp_nonce_kid() {
    let a = aud();
    let keys = jwks();
    let check = |claims: Value, kid: Option<&str>, nonce: Option<&str>| {
        verify_jwt(&sign(&claims, kid), &keys, &expect_id_token(&a, nonce))
    };
    let mut c = base_claims();
    c["iss"] = json!("https://evil.example/v2.0");
    assert!(matches!(
        check(c, Some("k1"), Some("n0")),
        Err(AuthError::InvalidToken("wrong issuer"))
    ));
    let mut c = base_claims();
    c["aud"] = json!("someone-else");
    assert!(matches!(
        check(c, Some("k1"), Some("n0")),
        Err(AuthError::InvalidToken("wrong audience"))
    ));
    let mut c = base_claims();
    c["exp"] = json!(now() - 3600);
    assert!(matches!(
        check(c, Some("k1"), Some("n0")),
        Err(AuthError::InvalidToken("expired"))
    ));
    assert!(matches!(
        check(base_claims(), Some("k1"), Some("other")),
        Err(AuthError::InvalidToken("nonce mismatch"))
    ));
    assert!(matches!(
        check(base_claims(), Some("k9"), Some("n0")),
        Err(AuthError::UnknownKey)
    ));
    let mut c = base_claims();
    c.as_object_mut().unwrap().remove("sub");
    assert!(check(c, Some("k1"), Some("n0")).is_err());
}

#[test]
fn rejects_bad_signature_and_hmac() {
    let a = aud();
    let token = sign(&base_claims(), Some("k1"));
    let mut parts: Vec<String> = token.split('.').map(str::to_string).collect();
    let mut sig = URL_SAFE_NO_PAD.decode(&parts[2]).unwrap();
    sig[0] ^= 0xff;
    parts[2] = URL_SAFE_NO_PAD.encode(sig);
    assert!(verify_jwt(&parts.join("."), &jwks(), &expect_id_token(&a, Some("n0"))).is_err());

    // HS256 signed with the public modulus as a "secret": the classic key-confusion attack.
    let mut h = Header::new(Algorithm::HS256);
    h.kid = Some("k1".into());
    let forged = encode(
        &h,
        &base_claims(),
        &EncodingKey::from_secret(TEST_KEY_N.as_bytes()),
    )
    .unwrap();
    assert!(matches!(
        verify_jwt(&forged, &jwks(), &expect_id_token(&a, Some("n0"))),
        Err(AuthError::InvalidToken("algorithm not allowed"))
    ));
}

#[test]
fn id_token_with_foreign_azp_rejected_and_id_token_not_a_bearer() {
    let a = aud();
    let mut c = base_claims();
    c["azp"] = json!("other-client");
    assert!(
        verify_jwt(
            &sign(&c, Some("k1")),
            &jwks(),
            &expect_id_token(&a, Some("n0"))
        )
        .is_err()
    );
    let mut c = base_claims();
    c["typ"] = json!("ID");
    assert!(verify_jwt(&sign(&c, Some("k1")), &jwks(), &expect_access(&a)).is_err());

    // A refreshed ID token has no nonce, and is still an ID token: `typ: ID` passes
    // (this is what `Provider::verify_id_token(_, _, None)` relies on).
    let mut c = base_claims();
    c["typ"] = json!("ID");
    c.as_object_mut().unwrap().remove("nonce");
    assert!(verify_jwt(&sign(&c, Some("k1")), &jwks(), &expect_id_token(&a, None)).is_ok());
}

#[test]
fn kidless_token_uses_single_key() {
    let a = aud();
    assert!(
        verify_jwt(
            &sign(&base_claims(), None),
            &jwks(),
            &expect_id_token(&a, Some("n0"))
        )
        .is_ok()
    );
}

// --- claims ------------------------------------------------------------

#[test]
fn keycloak_groups_with_full_path() {
    let cfg = ClaimConfig::default();
    let c = json!({ "sub": "kc-1", "preferred_username": "admin",
                    "email": "admin@example.com", "groups": ["/stardelt-admins", "/analysts"] });
    let id = identity_from_claims(&c, &cfg).unwrap();
    assert_eq!(id.display_name, "admin");
    assert!(id.is_admin);
    assert!(!id.groups_overage);
    assert_eq!(id.groups.len(), 2);
}

#[test]
fn entra_app_roles_grant_admin_without_groups() {
    let cfg = ClaimConfig {
        admin_role: Some("Nova.Admin".into()),
        ..ClaimConfig::default()
    };
    let c =
        json!({ "sub": "e-1", "upn": "ada@contoso.com", "name": "Ada", "roles": ["Nova.Admin"] });
    let id = identity_from_claims(&c, &cfg).unwrap();
    assert!(id.is_admin);
    assert_eq!(id.display_name, "ada@contoso.com");
    assert_eq!(id.roles, vec!["Nova.Admin"]);
}

#[test]
fn entra_group_object_id_as_admin_group() {
    let gid = "8f1c2b7e-0000-4000-8000-000000000001";
    let cfg = ClaimConfig {
        admin_group: Some(gid.into()),
        admin_role: Some("unused".into()),
        ..ClaimConfig::default()
    };
    let c = json!({ "sub": "e-2", "groups": [gid] });
    assert!(identity_from_claims(&c, &cfg).unwrap().is_admin);
}

#[test]
fn entra_overage_is_no_groups_not_admin() {
    let cfg = ClaimConfig::default();
    let c = json!({
        "sub": "e-3", "preferred_username": "bob@contoso.com",
        "groups": ["stardelt-admins"], // must be ignored once overage is flagged
        "_claim_names": { "groups": "src1" },
        "_claim_sources": { "src1": { "endpoint": "https://graph.microsoft.com/..." } }
    });
    let id = identity_from_claims(&c, &cfg).unwrap();
    assert!(id.groups_overage);
    assert!(id.groups.is_empty());
    assert!(!id.is_admin);

    let c = json!({ "sub": "e-4", "hasgroups": true });
    assert!(identity_from_claims(&c, &cfg).unwrap().groups_overage);
    // Roles still work during an overage.
    let c = json!({ "sub": "e-5", "hasgroups": true, "roles": ["stardelt-admins"] });
    assert!(identity_from_claims(&c, &cfg).unwrap().is_admin);
}

#[test]
fn display_fallbacks_and_sub_required() {
    let cfg = ClaimConfig::default();
    let id = identity_from_claims(&json!({ "sub": "s", "email": "e@x" }), &cfg).unwrap();
    assert_eq!(id.display_name, "e@x");
    let id = identity_from_claims(&json!({ "sub": "s", "name": "N" }), &cfg).unwrap();
    assert_eq!(id.display_name, "N");
    let id = identity_from_claims(&json!({ "sub": "s" }), &cfg).unwrap();
    assert_eq!(id.display_name, "s");
    assert!(!id.is_admin);
    assert!(identity_from_claims(&json!({ "email": "e@x" }), &cfg).is_err());
}

#[test]
fn custom_group_claim() {
    let cfg = ClaimConfig {
        group_claim: "nova_groups".into(),
        ..ClaimConfig::default()
    };
    let c = json!({ "sub": "s", "nova_groups": "stardelt-admins", "groups": [] });
    assert!(identity_from_claims(&c, &cfg).unwrap().is_admin);
}

#[test]
fn group_to_admin_mapping() {
    let cfg = ClaimConfig::default();
    let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
    assert!(is_admin(&[], &s(&["stardelt-admins"]), &cfg));
    assert!(is_admin(&[], &s(&["/stardelt-admins"]), &cfg));
    assert!(is_admin(&s(&["stardelt-admins"]), &[], &cfg));
    assert!(!is_admin(
        &[],
        &s(&["stardelt-admins-x", "/a/stardelt-admins"]),
        &cfg
    ));
    assert!(!is_admin(&[], &s(&["STARDELT-ADMINS"]), &cfg));
    assert!(!is_admin(&[], &[], &cfg));
}

// --- return_to / PKCE ----------------------------------------------------

#[test]
fn return_to_only_same_origin_paths() {
    for ok in ["/", "/catalog", "/query?sql=select%201#x", "/apps/trino"] {
        assert_eq!(safe_return_to(Some(ok)), ok);
    }
    for bad in [
        "https://evil.example/",
        "//evil.example",
        "/\\evil.example",
        "\\\\evil",
        "evil",
        "javascript:alert(1)",
        "/api/auth/login",
        "/a\nb",
        "",
    ] {
        assert_eq!(safe_return_to(Some(bad)), "/", "{bad:?}");
    }
    assert_eq!(safe_return_to(None), "/");
}

#[test]
fn pkce_rfc7636_vector() {
    assert_eq!(
        pkce_challenge("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"),
        "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
    );
}

// --- config ----------------------------------------------------------------

fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
    let m: HashMap<String, String> = pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    move |k| m.get(k).cloned()
}

const FULL: &[(&str, &str)] = &[
    ("NOVA_AUTH_MODE", "oidc"),
    ("NOVA_OIDC_ISSUER", ISS),
    ("NOVA_OIDC_CLIENT_ID", CLIENT),
    ("NOVA_OIDC_CLIENT_SECRET", "s3cret"),
    ("NOVA_SESSION_SECRET", "0123456789abcdef0123456789abcdef!"),
    ("NOVA_PUBLIC_URL", "https://nova.example.com/"),
];

#[test]
fn auth_config_device_client_is_optional() {
    let with = |extra: &[(&'static str, &'static str)]| {
        let mut pairs = FULL.to_vec();
        pairs.extend_from_slice(extra);
        let Ok(AuthMode::Oidc(c)) = AuthMode::from_lookup(env(&pairs)) else {
            panic!()
        };
        c.device_client_id
    };
    assert_eq!(with(&[]), None);
    assert_eq!(with(&[("NOVA_OIDC_DEVICE_CLIENT_ID", "  ")]), None);
    assert_eq!(
        with(&[("NOVA_OIDC_DEVICE_CLIENT_ID", " stardelt-dev ")]).as_deref(),
        Some("stardelt-dev")
    );
}

#[tokio::test]
async fn auth_config_names_the_issuer_without_sign_in() {
    let app = app(test_auth());
    let (status, body) = call(&app, "/api/auth/config", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap(),
        json!({ "mode": "oidc", "issuer": ISS, "deviceClientId": null })
    );
    assert!(!body.contains("s3cret"), "no secret in the answer: {body}");
}

#[tokio::test]
async fn auth_config_in_dev_mode_names_no_issuer() {
    let app = Router::new().nest("/api", Router::new().nest("/auth", dev_router()));
    let (status, body) = call(&app, "/api/auth/config", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap(),
        json!({ "mode": "dev", "issuer": null, "deviceClientId": null })
    );
}

#[test]
fn config_defaults_and_fail_closed() {
    assert!(matches!(AuthMode::from_lookup(env(&[])), Ok(AuthMode::Dev)));
    assert!(matches!(
        AuthMode::from_lookup(env(&[("NOVA_AUTH_MODE", "dev")])),
        Ok(AuthMode::Dev)
    ));
    assert!(AuthMode::from_lookup(env(&[("NOVA_AUTH_MODE", "off")])).is_err());

    let Ok(AuthMode::Oidc(c)) = AuthMode::from_lookup(env(FULL)) else {
        panic!()
    };
    assert_eq!(c.public_url, "https://nova.example.com");
    assert_eq!(
        c.redirect_uri(),
        "https://nova.example.com/api/auth/callback"
    );
    assert!(c.secure_cookies());
    assert_eq!(c.scopes, "openid profile email");
    assert_eq!(c.audiences, vec![CLIENT]);
    assert_eq!(c.claims.group_claim, "groups");
    assert_eq!(c.claims.admin_role.as_deref(), Some("stardelt-admins"));
    assert_eq!(c.claims.admin_group.as_deref(), Some("stardelt-admins"));
    assert!(!format!("{c:?}").contains("s3cret"));

    for missing in [
        "NOVA_OIDC_ISSUER",
        "NOVA_OIDC_CLIENT_ID",
        "NOVA_OIDC_CLIENT_SECRET",
        "NOVA_SESSION_SECRET",
        "NOVA_PUBLIC_URL",
    ] {
        let v: Vec<_> = FULL
            .iter()
            .copied()
            .filter(|(k, _)| *k != missing)
            .collect();
        let e = AuthMode::from_lookup(env(&v)).unwrap_err();
        assert!(e.contains(missing), "{e}");
    }
    let with = |k: &'static str, val: &'static str| {
        let mut v: Vec<_> = FULL.iter().copied().filter(|(x, _)| *x != k).collect();
        v.push((k, val));
        AuthMode::from_lookup(env(&v))
    };
    assert!(with("NOVA_SESSION_SECRET", "short").is_err());
    assert!(with("NOVA_OIDC_ISSUER", "http://id.example.com/realms/stardelt").is_err());
    assert!(with("NOVA_OIDC_ISSUER", "http://localhost:8081/realms/stardelt").is_ok());
    assert!(
        with(
            "NOVA_OIDC_ISSUER",
            "http://keycloak.stardelt.svc.cluster.local:8080/realms/stardelt"
        )
        .is_ok()
    );
    assert!(
        with(
            "NOVA_OIDC_ISSUER",
            "http://keycloak.stardelt.svc.cluster.local.evil.example/realms/stardelt"
        )
        .is_err()
    );
    assert!(with("NOVA_OIDC_SCOPES", "profile email").is_err());
    assert!(with("NOVA_PUBLIC_URL", "https://nova.example.com/sub").is_err());
}

/// `NOVA_OIDC_ADMIN_GROUP` and `NOVA_OIDC_ADMIN_ROLE` are on by default and are
/// turned off by an explicitly empty value — the configuration that makes `/api/me`
/// report `admin_group: null` (#213). Unset still means the default.
#[test]
fn an_empty_admin_setting_turns_the_mechanism_off() {
    let claims_for = |pairs: &[(&'static str, &'static str)]| {
        let mut v: Vec<_> = FULL.to_vec();
        v.extend_from_slice(pairs);
        let Ok(AuthMode::Oidc(c)) = AuthMode::from_lookup(env(&v)) else {
            panic!()
        };
        c.claims
    };

    let claims = claims_for(&[("NOVA_OIDC_ADMIN_GROUP", ""), ("NOVA_OIDC_ADMIN_ROLE", "")]);
    assert_eq!(claims.admin_group, None);
    assert_eq!(claims.admin_role, None);

    let claims = claims_for(&[("NOVA_OIDC_ADMIN_ROLE", "")]);
    assert_eq!(claims.admin_group.as_deref(), Some("stardelt-admins"));
    assert_eq!(claims.admin_role, None);

    // The role's default is the group value, so turning the group off turns both off
    // unless a role is named.
    let claims = claims_for(&[("NOVA_OIDC_ADMIN_GROUP", "")]);
    assert_eq!(claims.admin_group, None);
    assert_eq!(claims.admin_role, None);

    let claims = claims_for(&[
        ("NOVA_OIDC_ADMIN_GROUP", ""),
        ("NOVA_OIDC_ADMIN_ROLE", "Nova.Admin"),
    ]);
    assert_eq!(claims.admin_group, None);
    assert_eq!(claims.admin_role.as_deref(), Some("Nova.Admin"));
}

#[test]
fn discovery_issuer_must_match() {
    let d = Discovery {
        issuer: ISS.into(),
        authorization_endpoint: "https://login.microsoftonline.com/tid/oauth2/v2.0/authorize"
            .into(),
        token_endpoint: "https://login.microsoftonline.com/tid/oauth2/v2.0/token".into(),
        jwks_uri: "https://login.microsoftonline.com/tid/discovery/v2.0/keys".into(),
        end_session_endpoint: None,
        token_endpoint_auth_methods_supported: Some(vec!["client_secret_post".into()]),
    };
    assert!(d.validate(ISS).is_ok());
    assert!(d.validate(&format!("{ISS}/")).is_ok());
    assert!(
        d.validate("https://login.microsoftonline.com/other/v2.0")
            .is_err()
    );
    assert!(d.use_secret_post());
    let d = Discovery {
        token_endpoint: "http://plain.example/token".into(),
        ..d
    };
    assert!(d.validate(ISS).is_err());

    let cluster = Discovery {
        issuer: "http://keycloak.data.svc.cluster.local:8080/realms/stardelt".into(),
        authorization_endpoint:
            "http://keycloak.data.svc.cluster.local:8080/realms/stardelt/protocol/openid-connect/auth"
                .into(),
        token_endpoint:
            "http://keycloak.data.svc.cluster.local:8080/realms/stardelt/protocol/openid-connect/token"
                .into(),
        jwks_uri:
            "http://keycloak.data.svc.cluster.local:8080/realms/stardelt/protocol/openid-connect/certs"
                .into(),
        end_session_endpoint: None,
        token_endpoint_auth_methods_supported: None,
    };
    assert!(cluster.validate(&cluster.issuer).is_ok());
}

#[test]
fn discovery_refuses_off_cluster_plain_http_endpoints() {
    let cluster = Discovery {
        issuer: "http://keycloak.data.svc.cluster.local:8080/realms/stardelt".into(),
        authorization_endpoint:
            "http://keycloak.data.svc.cluster.local:8080/realms/stardelt/protocol/openid-connect/auth"
                .into(),
        token_endpoint:
            "http://keycloak.data.svc.cluster.local:8080/realms/stardelt/protocol/openid-connect/token"
                .into(),
        jwks_uri:
            "http://keycloak.data.svc.cluster.local:8080/realms/stardelt/protocol/openid-connect/certs"
                .into(),
        end_session_endpoint: None,
        token_endpoint_auth_methods_supported: None,
    };
    assert!(cluster.validate(&cluster.issuer).is_ok());

    let bad_auth = Discovery {
        authorization_endpoint: "http://plain.example/authorize".into(),
        ..cluster.clone()
    };
    assert!(bad_auth.validate(&cluster.issuer).is_err());

    let bad_token = Discovery {
        token_endpoint: "http://plain.example/token".into(),
        ..cluster.clone()
    };
    assert!(bad_token.validate(&cluster.issuer).is_err());

    let bad_jwks = Discovery {
        jwks_uri: "http://plain.example/jwks".into(),
        ..cluster.clone()
    };
    assert!(bad_jwks.validate(&cluster.issuer).is_err());

    let off_cluster_logout = Discovery {
        end_session_endpoint: Some("http://plain.example/logout".into()),
        ..cluster.clone()
    };
    assert!(off_cluster_logout.validate(&cluster.issuer).is_err());

    let cluster_logout = Discovery {
        end_session_endpoint: Some(
            "http://keycloak.data.svc.cluster.local:8080/realms/stardelt/logout".into(),
        ),
        ..cluster.clone()
    };
    assert!(cluster_logout.validate(&cluster.issuer).is_ok());

    let https_logout = Discovery {
        end_session_endpoint: Some("https://id.example.com/logout".into()),
        ..cluster.clone()
    };
    assert!(https_logout.validate(&cluster.issuer).is_ok());

    let invalid_logout = Discovery {
        end_session_endpoint: Some("not a url".into()),
        ..cluster.clone()
    };
    match invalid_logout.validate(&cluster.issuer) {
        Err(AuthError::Misconfigured(msg)) => {
            assert!(msg.contains("end_session_endpoint"), "message: {msg}")
        }
        other => panic!("expected Misconfigured for end_session_endpoint, got {other:?}"),
    }
}

#[test]
fn allows_plain_http_accepts_loopback_and_cluster_dns_only() {
    for allowed in [
        "http://localhost:8080/",
        "http://127.0.0.1:8080/",
        "http://[::1]:8080/",
        "http://keycloak.data.svc.cluster.local:8080/realms/stardelt",
        "http://keycloak.data.svc.cluster.local.:8080/realms/stardelt",
    ] {
        let u = Url::parse(allowed).unwrap();
        assert!(allows_plain_http(&u), "expected allowed: {allowed}");
    }
    for refused in [
        "http://plain.example/",
        "http://keycloak.data.svc.cluster.local.example/",
        "http://evil.svc.cluster.local.attacker.test/",
    ] {
        let u = Url::parse(refused).unwrap();
        assert!(!allows_plain_http(&u), "expected refused: {refused}");
    }
}

// --- token refresh -------------------------------------------------------

/// An in-process OIDC provider for the refresh path: discovery, JWKS, and a token
/// endpoint that answers `grant_type=refresh_token` the way a real one does — it
/// checks the client credentials, rotates the refresh token and carries the group
/// claim. Counts what it was asked for.
struct FakeIdp {
    base: String,
    refreshes: AtomicUsize,
    /// Discovery documents it was asked for.
    discoveries: AtomicUsize,
    /// Status a refresh answers with (`200` refreshes normally).
    refresh_status: AtomicU16,
    /// Latency before answering a refresh, so two concurrent requests really race.
    refresh_delay_ms: AtomicU64,
    /// `expires_in` in its responses.
    expires_in: AtomicU64,
    /// Whether a refresh response carries an ID token.
    id_token: AtomicBool,
    /// Answer with tokens Nova cannot verify (neither an ID token nor a signed
    /// access token).
    unverifiable: AtomicBool,
    /// `groups` in the tokens it issues.
    groups: Mutex<Vec<String>>,
}

impl FakeIdp {
    async fn start() -> Arc<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let idp = Arc::new(Self {
            base: format!("http://{}", listener.local_addr().unwrap()),
            refreshes: AtomicUsize::new(0),
            discoveries: AtomicUsize::new(0),
            refresh_status: AtomicU16::new(200),
            refresh_delay_ms: AtomicU64::new(0),
            expires_in: AtomicU64::new(300),
            id_token: AtomicBool::new(true),
            unverifiable: AtomicBool::new(false),
            groups: Mutex::new(vec!["stardelt-admins".to_string()]),
        });
        let router = Router::new()
            .route("/.well-known/openid-configuration", get(disc))
            .route("/jwks", get(|| async { Json(json!({ "keys": jwks() })) }))
            .route("/token", post(token))
            .with_state(idp.clone());
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        idp
    }

    fn refusals(&self) -> usize {
        self.refreshes.load(Ordering::SeqCst)
    }

    fn discoveries(&self) -> usize {
        self.discoveries.load(Ordering::SeqCst)
    }

    fn set_groups(&self, groups: &[&str]) {
        *self.groups.lock().unwrap() = groups.iter().map(|g| g.to_string()).collect();
    }

    /// An ID token as Keycloak signs one: `typ: ID`, aud = the client, groups.
    fn id_token(&self, sub: &str) -> String {
        sign(
            &json!({ "iss": &self.base, "aud": CLIENT, "sub": sub, "typ": "ID",
                     "exp": now() + 300, "groups": self.groups.lock().unwrap().clone() }),
            Some("k1"),
        )
    }

    /// An access token as Keycloak signs one: `typ: Bearer`, the audience mapper's
    /// `aud` list would add more, groups included.
    fn access_token(&self, sub: &str) -> String {
        sign(
            &json!({ "iss": &self.base, "aud": CLIENT, "sub": sub, "typ": "Bearer",
                     "exp": now() + 300, "groups": self.groups.lock().unwrap().clone() }),
            Some("k1"),
        )
    }
}

async fn disc(State(idp): State<Arc<FakeIdp>>) -> Json<Value> {
    idp.discoveries.fetch_add(1, Ordering::SeqCst);
    let b = &idp.base;
    Json(json!({
        "issuer": b,
        "authorization_endpoint": format!("{b}/authorize"),
        "token_endpoint": format!("{b}/token"),
        "jwks_uri": format!("{b}/jwks"),
        "end_session_endpoint": format!("{b}/logout"),
        "token_endpoint_auth_methods_supported": ["client_secret_post"],
    }))
}

async fn token(
    State(idp): State<Arc<FakeIdp>>,
    axum::Form(f): axum::Form<HashMap<String, String>>,
) -> Response {
    // The client authenticates the same way it does for the code exchange.
    let authed = f.get("client_id").map(String::as_str) == Some(CLIENT)
        && f.get("client_secret").map(String::as_str) == Some("s3cret");
    match (f.get("grant_type").map(String::as_str), authed) {
        (Some("refresh_token"), true) => {}
        (Some("refresh_token"), false) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error": "invalid_client"})),
            )
                .into_response();
        }
        _ => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": "unsupported_grant_type"})),
            )
                .into_response();
        }
    }
    idp.refreshes.fetch_add(1, Ordering::SeqCst);
    let delay = idp.refresh_delay_ms.load(Ordering::SeqCst);
    if delay > 0 {
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
    let status = StatusCode::from_u16(idp.refresh_status.load(Ordering::SeqCst)).unwrap();
    if !status.is_success() {
        return (status, Json(json!({"error": "invalid_grant"}))).into_response();
    }
    let mut body = json!({
        "token_type": "Bearer",
        "expires_in": idp.expires_in.load(Ordering::SeqCst),
        // Rotated, as Keycloak does: a second spend of "r1" would be refused.
        "refresh_token": "r2",
    });
    if idp.unverifiable.load(Ordering::SeqCst) {
        body["access_token"] = json!("opaque");
    } else {
        body["access_token"] = json!(idp.access_token("kc-42"));
        if idp.id_token.load(Ordering::SeqCst) {
            body["id_token"] = json!(idp.id_token("kc-42"));
        }
    }
    (StatusCode::OK, Json(body)).into_response()
}

/// Auth state as `main` builds it in `oidc` mode, pointed at the fake provider.
fn auth_for_idp_with_pool(idp: &FakeIdp, db: Option<sqlx::PgPool>) -> Arc<AuthState> {
    let Ok(AuthMode::Oidc(mut cfg)) = AuthMode::from_lookup(env(FULL)) else {
        panic!()
    };
    cfg.issuer = idp.base.clone();
    AuthState::new(*cfg, reqwest::Client::new(), db)
}

fn auth_for_idp(idp: &FakeIdp) -> Arc<AuthState> {
    auth_for_idp_with_pool(idp, None)
}

/// The bug this fixes: the stored access token runs out mid-session; the next request
/// refreshes it, and the identity comes from the refreshed claims.
#[tokio::test]
async fn refreshes_before_use_and_rederives_the_identity() {
    let idp = FakeIdp::start().await;
    let auth = auth_for_idp(&idp);
    let sid = session_with(
        &auth,
        json!({ "sub": "kc-42", "preferred_username": "analyst",
                "groups": ["stardelt-admins"] }),
        "the-old-access-token",
        Some("r1"),
        Duration::ZERO,
    );
    // Taken out of the admin group since that token was issued.
    idp.set_groups(&[]);
    let session_expires = auth.sessions.find(&sid).unwrap().expires;
    let headers = cookie_map(&auth, &sid);

    let (p, _) = auth.authenticate(&headers).await.unwrap();
    assert_eq!(p.via, "session");
    assert_eq!(p.identity.sub, "kc-42");
    assert!(p.identity.groups.is_empty());
    assert!(!p.identity.is_admin, "the demotion must take effect");
    assert_ne!(
        p.access_token.as_ref().unwrap().expose(),
        "the-old-access-token"
    );

    // One refresh, its rotated refresh token stored, its lifetime respected.
    let new_token = p.access_token.unwrap().expose().to_string();
    assert_eq!(idp.refusals(), 1);
    {
        let s = auth.sessions.find(&sid).unwrap();
        let creds = s.credentials.lock().await;
        assert_eq!(creds.tokens.refresh_token.as_ref().unwrap().expose(), "r2");
        assert_eq!(creds.tokens.access_token.expose(), new_token);
        assert_eq!(creds.lifetime, Duration::from_secs(300));
    }
    // A request with a fresh token spends nothing.
    let (again, _) = auth.authenticate(&headers).await.unwrap();
    assert_eq!(again.access_token.unwrap().expose(), new_token);
    assert_eq!(idp.refusals(), 1);
    // A refresh does not extend the session: the 8 h cap is the 8 h cap.
    assert_eq!(auth.sessions.find(&sid).unwrap().expires, session_expires);
}

/// Concurrent requests on one expiring session spend the refresh token **once**:
/// Keycloak rotates it, so spending it twice would invalidate the session. Real
/// tasks on a multi-threaded runtime, which is how requests actually arrive.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_requests_spend_the_refresh_token_once() {
    let idp = FakeIdp::start().await;
    idp.refresh_delay_ms.store(150, Ordering::SeqCst);
    let auth = auth_for_idp(&idp);
    let sid = session_with(
        &auth,
        json!({ "sub": "kc-42" }),
        "the-old-access-token",
        Some("r1"),
        Duration::ZERO,
    );
    let headers = cookie_map(&auth, &sid);

    let mut tasks = Vec::new();
    for _ in 0..4 {
        let auth = auth.clone();
        let headers = headers.clone();
        tasks.push(tokio::spawn(async move {
            auth.authenticate(&headers)
                .await
                .unwrap()
                .0
                .access_token
                .unwrap()
                .expose()
                .to_string()
        }));
    }
    let mut tokens = Vec::new();
    for task in tasks {
        tokens.push(task.await.unwrap());
    }
    assert_eq!(idp.refusals(), 1, "the refresh token must be spent once");
    assert!(tokens.iter().all(|t| *t == tokens[0]), "{tokens:?}");
    assert_ne!(tokens[0], "the-old-access-token");
}

/// A refused refresh (revoked session, spent refresh token) drops the session and
/// answers exactly like any other signed-out request, so the browser signs in again
/// instead of looping on a 500.
#[tokio::test]
async fn refresh_failure_drops_the_session_with_the_sign_in_401() {
    let idp = FakeIdp::start().await;
    idp.refresh_status
        .store(StatusCode::BAD_REQUEST.as_u16(), Ordering::SeqCst);
    let auth = auth_for_idp(&idp);
    let app = app(auth.clone());
    let sid = session_with(
        &auth,
        json!({ "sub": "kc-42" }),
        "the-old-access-token",
        Some("r1"),
        Duration::ZERO,
    );
    let headers = cookie_header(&auth, &sid);

    let (status, body) = call(&app, "/api/me", &headers).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap(),
        json!({
            "detail": "not signed in",
            "error": "unauthenticated",
            "login": "/api/auth/login",
        })
    );
    assert_eq!(idp.refusals(), 1);
    // The session is gone, so the next request does not ask the IdP again.
    assert!(auth.sessions.find(&sid).is_none());
    assert_eq!(
        call(&app, "/api/me", &headers).await.0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(idp.refusals(), 1);
}

/// A session that never got a refresh token cannot outlive its access token: it is
/// signed out, and the IdP is not asked for something it never issued.
#[tokio::test]
async fn a_session_without_a_refresh_token_is_signed_out() {
    let idp = FakeIdp::start().await;
    let auth = auth_for_idp(&idp);
    let app = app(auth.clone());
    let sid = session_with(
        &auth,
        json!({ "sub": "kc-42" }),
        "the-old-access-token",
        None,
        Duration::ZERO,
    );
    assert_eq!(
        call(&app, "/api/me", &cookie_header(&auth, &sid)).await.0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(idp.refusals(), 0);
    assert!(auth.sessions.find(&sid).is_none());
}

#[tokio::test]
async fn me_in_dev_mode_reports_the_stage() {
    let app = Router::new().route("/api/me", get(crate::me)).with_state(
        crate::router_tests::test_state_with_stage(Some("prod-eu".into()), "prod"),
    );
    let (status, body) = call(&app, "/api/me", &[]).await;
    assert_eq!(status, StatusCode::OK);
    let body: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(body["stage_kind"], "prod");
    assert_eq!(body["stage_name"], "prod-eu");
}

/// An IdP that sends no ID token on a refresh still refreshes the identity: the
/// access token carries the same claims and is verified the same way.
#[tokio::test]
async fn refreshed_identity_falls_back_to_the_access_token() {
    let idp = FakeIdp::start().await;
    idp.id_token.store(false, Ordering::SeqCst);
    let auth = auth_for_idp(&idp);
    let sid = session_with(
        &auth,
        json!({ "sub": "kc-42", "groups": ["stardelt-admins"] }),
        "the-old-access-token",
        Some("r1"),
        Duration::ZERO,
    );
    idp.set_groups(&[]);

    let (p, _) = auth.authenticate(&cookie_map(&auth, &sid)).await.unwrap();
    assert_eq!(p.identity.sub, "kc-42");
    assert!(!p.identity.is_admin);
    assert_eq!(idp.refusals(), 1);
}

/// A refresh response Nova cannot verify is a failed refresh, not a reason to keep
/// serving the old identity.
#[tokio::test]
async fn an_unverifiable_refresh_response_fails_closed() {
    let idp = FakeIdp::start().await;
    idp.unverifiable.store(true, Ordering::SeqCst);
    let auth = auth_for_idp(&idp);
    let app = app(auth.clone());
    let sid = session_with(
        &auth,
        json!({ "sub": "kc-42" }),
        "the-old-access-token",
        Some("r1"),
        Duration::ZERO,
    );
    let (status, _) = call(&app, "/api/me", &cookie_header(&auth, &sid)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(auth.sessions.find(&sid).is_none());
}

/// The number the IdP reports is what schedules the next refresh — not a constant.
#[tokio::test]
async fn the_reported_lifetime_schedules_the_next_refresh() {
    let idp = FakeIdp::start().await;
    idp.expires_in.store(45, Ordering::SeqCst);
    let auth = auth_for_idp(&idp);
    let sid = session_with(
        &auth,
        json!({ "sub": "kc-42" }),
        "the-old-access-token",
        Some("r1"),
        Duration::ZERO,
    );
    auth.authenticate(&cookie_map(&auth, &sid)).await.unwrap();

    let s = auth.sessions.find(&sid).unwrap();
    let creds = s.credentials.lock().await;
    assert_eq!(creds.lifetime, Duration::from_secs(45));
    let remaining = creds.expires_at.saturating_duration_since(Instant::now());
    assert!(
        remaining > Duration::from_secs(40) && remaining <= Duration::from_secs(45),
        "{remaining:?}"
    );
}

/// Where the lifetime comes from, and how the refresh window is sized: a minute, but
/// never more than half the token's life, so short-lived tokens are not refreshed on
/// every request.
#[test]
fn the_refresh_window_sizes_itself_to_the_token() {
    let ttl = |expires_in: Option<Value>, access_token: &str| {
        access_token_lifetime(&TokenResponse {
            access_token: access_token.to_string(),
            id_token: None,
            refresh_token: None,
            expires_in,
        })
    };
    assert_eq!(ttl(Some(json!(300)), "opaque"), Duration::from_secs(300));
    // RFC 6749 says a number; a string happens in the wild.
    assert_eq!(ttl(Some(json!("120")), "opaque"), Duration::from_secs(120));
    // No `expires_in`: the access token's own `exp` is used. The clock is read once to build
    // the token and again to measure it, and signing takes a few milliseconds in between: when
    // a second ticks over meanwhile, the answer is 89, which is the same answer.
    let from_exp = ttl(None, &sign(&json!({ "exp": now() + 90 }), Some("k1")));
    assert!(
        (Duration::from_secs(89)..=Duration::from_secs(90)).contains(&from_exp),
        "{from_exp:?}"
    );
    // Neither: a conservative default, not a refresh per request.
    assert_eq!(ttl(Some(json!(null)), "opaque"), DEFAULT_ACCESS_TTL);
    assert_eq!(ttl(None, "opaque"), DEFAULT_ACCESS_TTL);

    fn creds(lifetime: Duration, remaining: Duration) -> Credentials {
        let mut c = Credentials::new(
            identity_from_claims(&json!({ "sub": "s" }), &ClaimConfig::default()).unwrap(),
            TokenSet {
                access_token: Secret::new("a"),
                id_token: None,
                refresh_token: None,
            },
            lifetime,
        );
        c.expires_at = Instant::now() + remaining;
        c
    }
    // A 5-minute token: refreshed with a minute left.
    assert_eq!(
        creds(Duration::from_secs(300), Duration::from_secs(300)).refresh_window(),
        Duration::from_secs(60)
    );
    assert!(!creds(Duration::from_secs(300), Duration::from_secs(61)).needs_refresh());
    assert!(creds(Duration::from_secs(300), Duration::from_secs(59)).needs_refresh());
    assert!(creds(Duration::from_secs(300), Duration::ZERO).needs_refresh());
    // A 60-second token (the realm setting used to verify this by hand): refreshed
    // half-way through, not on every request.
    assert_eq!(
        creds(Duration::from_secs(60), Duration::from_secs(60)).refresh_window(),
        Duration::from_secs(30)
    );
    assert!(!creds(Duration::from_secs(60), Duration::from_secs(31)).needs_refresh());
    assert!(creds(Duration::from_secs(60), Duration::from_secs(29)).needs_refresh());
}

// --- session cookie + middleware ----------------------------------------

struct MockValidator;
impl BearerValidator for MockValidator {
    fn validate<'a>(&'a self, token: &'a str) -> BoxFuture<'a, Result<Identity, AuthError>> {
        Box::pin(async move {
            match token {
                "good" => {
                    identity_from_claims(&json!({ "sub": "bearer-user" }), &ClaimConfig::default())
                }
                "idp-down" => Err(AuthError::ProviderUnavailable("down".into())),
                _ if unverified_claims(token)
                    .and_then(|c| c.get("sub").and_then(Value::as_str).map(str::to_string))
                    == Some("idp-down-agent".to_string()) =>
                {
                    Err(AuthError::ProviderUnavailable("down".into()))
                }
                _ => Err(AuthError::InvalidToken("bad signature")),
            }
        })
    }

    /// The MCP resource's own audience: a token is good only for `stardelt-mcp`.
    fn validate_for<'a>(
        &'a self,
        token: &'a str,
        audiences: &'a [String],
    ) -> BoxFuture<'a, Result<Identity, AuthError>> {
        Box::pin(async move {
            if token == "good" && audiences.len() == 1 && audiences[0] == "stardelt-mcp" {
                identity_from_claims(&json!({ "sub": "mcp-user" }), &ClaimConfig::default())
            } else {
                Err(AuthError::InvalidToken("wrong audience"))
            }
        })
    }
}

fn test_auth() -> Arc<AuthState> {
    let Ok(AuthMode::Oidc(cfg)) = AuthMode::from_lookup(env(FULL)) else {
        panic!()
    };
    let provider = Arc::new(Provider::new(reqwest::Client::new(), cfg.issuer.clone()));
    AuthState::with_validator(*cfg, provider, Arc::new(MockValidator), None)
}

/// The MCP endpoint's bearer check: the header only, and only for its own audience.
#[tokio::test]
async fn mcp_bearer_rejects_another_audience() {
    let auth = test_auth();
    let mcp = ["stardelt-mcp".to_string()];

    // No `Authorization` header: unauthenticated, never a fallback to the cookie.
    let no_token = HeaderMap::new();
    assert!(matches!(
        auth.authenticate_bearer_for(&no_token, &mcp).await,
        Err(AuthError::Unauthenticated)
    ));

    let mut headers = HeaderMap::new();
    headers.insert(header::AUTHORIZATION, "Bearer good".parse().unwrap());
    let principal = auth
        .authenticate_bearer_for(&headers, &mcp)
        .await
        .expect("a token for the MCP audience");
    assert_eq!(principal.identity.sub, "mcp-user");
    assert_eq!(principal.via, "bearer");

    // The browser audience is not the MCP audience.
    let nova = ["nova".to_string()];
    assert!(matches!(
        auth.authenticate_bearer_for(&headers, &nova).await,
        Err(AuthError::InvalidToken(_))
    ));
}

fn session_for(auth: &AuthState, sub: &str) -> String {
    session_with(
        auth,
        json!({ "sub": sub }),
        "a",
        None,
        Duration::from_secs(300),
    )
}

/// A session as the callback creates it, with the token's remaining life under the
/// test's control (`Duration::ZERO` = the token is already inside the refresh window,
/// which is the state that triggers a refresh).
fn session_with(
    auth: &AuthState,
    claims: Value,
    access_token: &str,
    refresh_token: Option<&str>,
    remaining: Duration,
) -> String {
    let identity = identity_from_claims(&claims, &auth.config.claims).unwrap();
    let mut creds = Credentials::new(
        identity,
        TokenSet {
            access_token: Secret::new(access_token),
            id_token: Some(Secret::new("i")),
            refresh_token: refresh_token.map(Secret::new),
        },
        Duration::from_secs(300),
    );
    creds.expires_at = Instant::now() + remaining;
    auth.sessions.insert(creds).unwrap()
}

/// The `Cookie` header a browser would send for this session id.
fn cookie_header(auth: &AuthState, sid: &str) -> Vec<(header::HeaderName, String)> {
    vec![(
        header::COOKIE,
        set_cookie_for(auth, sid.to_string())
            .split(';')
            .next()
            .unwrap()
            .to_string(),
    )]
}

/// The same cookie for a direct `authenticate` call (which wants a `HeaderMap`).
fn cookie_map(auth: &AuthState, sid: &str) -> HeaderMap {
    let mut h = HeaderMap::new();
    for (k, v) in cookie_header(auth, sid) {
        h.insert(k, v.parse().unwrap());
    }
    h
}

/// Set-Cookie value (`name=value; attrs`) for a session id, as the browser gets it.
fn set_cookie_for(auth: &AuthState, sid: String) -> String {
    let jar = SignedCookieJar::new(auth.key.clone()).add(auth.cookie(SESSION_COOKIE, sid, "/"));
    let resp = (jar, "").into_response();
    resp.headers()[header::SET_COOKIE]
        .to_str()
        .unwrap()
        .to_string()
}

#[test]
fn session_cookie_roundtrip_and_tamper() {
    let auth = test_auth();
    let set = set_cookie_for(&auth, "sid-1".into());
    assert!(set.contains("HttpOnly"));
    assert!(set.contains("SameSite=Lax"));
    assert!(set.contains("Secure"));
    assert!(set.contains("Path=/"));
    let pair = set.split(';').next().unwrap().to_string();
    assert!(!pair.ends_with("=sid-1"), "value must be signed");

    let mut h = HeaderMap::new();
    h.insert(header::COOKIE, pair.parse().unwrap());
    assert_eq!(auth.jar(&h).get(SESSION_COOKIE).unwrap().value(), "sid-1");

    // Tampered value, or plain unsigned value: rejected.
    let tampered = pair.replace("sid-1", "sid-2");
    let mut h = HeaderMap::new();
    h.insert(header::COOKIE, tampered.parse().unwrap());
    assert!(auth.jar(&h).get(SESSION_COOKIE).is_none());
    let mut h = HeaderMap::new();
    h.insert(header::COOKIE, "nova_session=sid-1".parse().unwrap());
    assert!(auth.jar(&h).get(SESSION_COOKIE).is_none());

    // A different secret cannot read it.
    let other = Key::derive_from(b"a-completely-different-secret-of-32b!");
    let mut h = HeaderMap::new();
    h.insert(header::COOKIE, pair.parse().unwrap());
    assert!(
        SignedCookieJar::from_headers(&h, other)
            .get(SESSION_COOKIE)
            .is_none()
    );
}

fn app(auth: Arc<AuthState>) -> Router {
    app_with_state(auth, crate::router_tests::test_state())
}

fn app_with_state(auth: Arc<AuthState>, state: Arc<crate::AppState>) -> Router {
    let context = AuthContext {
        auth: auth.clone(),
        app: state,
    };
    let protected = Router::new()
        .route(
            "/me",
            get(|axum::Extension(p): axum::Extension<Principal>| async move { p.identity.sub }),
        )
        // A mutating route with no body, like `POST /api/pipelines/{ns}/{name}/runs`.
        .route("/write", post(|| async { "written" }))
        .route_layer(axum::middleware::from_fn_with_state(context, require_auth));
    let api = Router::new()
        .route("/health", get(|| async { "ok" }))
        .merge(protected)
        .nest("/auth", router(auth));
    Router::new().nest("/api", api)
}

async fn call(
    app: &Router,
    uri: &str,
    headers: &[(header::HeaderName, String)],
) -> (StatusCode, String) {
    let mut req = HttpRequest::builder().uri(uri);
    for (k, v) in headers {
        req = req.header(k, v);
    }
    let resp = app
        .clone()
        .oneshot(req.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let body = axum::body::to_bytes(resp.into_body(), 1 << 16)
        .await
        .unwrap();
    (status, String::from_utf8_lossy(&body).into_owned())
}

/// [`call`] for a mutating request: cookie writes are the ones the origin check guards.
async fn call_post(
    app: &Router,
    uri: &str,
    headers: &[(header::HeaderName, String)],
) -> (StatusCode, String) {
    let mut req = HttpRequest::builder().method("POST").uri(uri);
    for (k, v) in headers {
        req = req.header(k, v);
    }
    let resp = app
        .clone()
        .oneshot(req.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let body = axum::body::to_bytes(resp.into_body(), 1 << 16)
        .await
        .unwrap();
    (status, String::from_utf8_lossy(&body).into_owned())
}

#[tokio::test]
async fn middleware_allow_deny() {
    let auth = test_auth();
    let app = app(auth.clone());

    assert_eq!(call(&app, "/api/health", &[]).await.0, StatusCode::OK);
    assert_eq!(call(&app, "/api/me", &[]).await.0, StatusCode::UNAUTHORIZED);

    let bearer = |t: &str| vec![(header::AUTHORIZATION, format!("Bearer {t}"))];
    assert_eq!(
        call(&app, "/api/me", &bearer("good")).await,
        (StatusCode::OK, "bearer-user".into())
    );
    assert_eq!(
        call(&app, "/api/me", &bearer("forged")).await.0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        call(&app, "/api/me", &bearer("idp-down")).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    let basic = vec![(header::AUTHORIZATION, "Basic Zm9vOmJhcg==".to_string())];
    assert_eq!(
        call(&app, "/api/me", &basic).await.0,
        StatusCode::UNAUTHORIZED
    );

    let sid = session_for(&auth, "cookie-user");
    let pair = set_cookie_for(&auth, sid.clone())
        .split(';')
        .next()
        .unwrap()
        .to_string();
    let cookie = vec![(header::COOKIE, pair.clone())];
    assert_eq!(
        call(&app, "/api/me", &cookie).await,
        (StatusCode::OK, "cookie-user".into())
    );

    // Invalid bearer does not fall back to a valid cookie.
    let both = vec![
        (header::COOKIE, pair.clone()),
        (header::AUTHORIZATION, "Bearer forged".to_string()),
    ];
    assert_eq!(
        call(&app, "/api/me", &both).await.0,
        StatusCode::UNAUTHORIZED
    );

    // Unsigned cookie with a real session id is not accepted.
    let raw = vec![(header::COOKIE, format!("nova_session={sid}"))];
    assert_eq!(
        call(&app, "/api/me", &raw).await.0,
        StatusCode::UNAUTHORIZED
    );

    // After the session is gone, the cookie is worthless.
    auth.sessions.remove(&sid);
    assert_eq!(
        call(&app, "/api/me", &cookie).await.0,
        StatusCode::UNAUTHORIZED
    );
}

/// An identity provider outage does not lock out an agent pod: its token is the API
/// server's to verify.
#[tokio::test]
async fn an_identity_provider_outage_does_not_lock_out_an_agent_pod() {
    let auth = test_auth();
    let app = app_with_state(
        auth.clone(),
        crate::router_tests::test_state_with_kube(fake_cluster::start().await),
    );
    wilmas_session(&auth);
    let token = sign(
        &json!({ "aud": AGENT_TOKEN_AUDIENCE, "sub": "idp-down-agent", "exp": now() + 300 }),
        Some("k1"),
    );
    let bearer = vec![(header::AUTHORIZATION, format!("Bearer {token}"))];
    assert_eq!(
        call(&app, "/api/me", &bearer).await,
        (StatusCode::OK, "kc-42".into())
    );
}

/// An agent pod reaches the read operations as its person (#2873).
#[tokio::test]
async fn an_agent_pod_reads_me() {
    let auth = test_auth();
    let app = app_with_state(
        auth.clone(),
        crate::router_tests::test_state_with_kube(fake_cluster::start().await),
    );
    wilmas_session(&auth);
    let token = sign(
        &json!({ "aud": AGENT_TOKEN_AUDIENCE, "sub": "agent-of-wilma", "exp": now() + 300 }),
        Some("k1"),
    );
    let bearer = vec![(header::AUTHORIZATION, format!("Bearer {token}"))];
    assert_eq!(
        call(&app, "/api/me", &bearer).await,
        (StatusCode::OK, "kc-42".into())
    );
}

/// An agent pod is refused a route the contract does not give it; the person's own browser
/// session still writes (#2873).
#[tokio::test]
async fn an_agent_pod_is_refused_a_write_route() {
    let auth = test_auth();
    let app = app_with_state(
        auth.clone(),
        crate::router_tests::test_state_with_kube(fake_cluster::start().await),
    );
    let sid = wilmas_session(&auth);
    let token = sign(
        &json!({ "aud": AGENT_TOKEN_AUDIENCE, "sub": "agent-of-wilma", "exp": now() + 300 }),
        Some("k1"),
    );
    let bearer = vec![(header::AUTHORIZATION, format!("Bearer {token}"))];
    let (status, body) = call_post(&app, "/api/write", &bearer).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(body.contains("may only read"), "{body}");
    assert_eq!(
        call_post(&app, "/api/write", &cookie_header(&auth, &sid)).await,
        (StatusCode::OK, "written".into())
    );
}

// --- `/api/me` beyond the identity (#213) ---------------------------------

/// The real `/api/me` behind the real `require_auth`: what a browser gets.
fn me_app(auth: Arc<AuthState>) -> Router {
    let context = AuthContext {
        auth,
        app: crate::router_tests::test_state(),
    };
    Router::new()
        .route("/api/me", get(crate::me))
        .route_layer(axum::middleware::from_fn_with_state(context, require_auth))
        .with_state(crate::router_tests::test_state())
}

/// Auth state with a claim configuration of the test's choosing.
fn auth_with_claims(claims: ClaimConfig) -> Arc<AuthState> {
    let Ok(AuthMode::Oidc(mut cfg)) = AuthMode::from_lookup(env(FULL)) else {
        panic!()
    };
    cfg.claims = claims;
    let provider = Arc::new(Provider::new(reqwest::Client::new(), cfg.issuer.clone()));
    AuthState::with_validator(*cfg, provider, Arc::new(MockValidator), None)
}

/// The JSON body of a 200 from `/api/me`.
async fn me_json(app: &Router, headers: &[(header::HeaderName, String)]) -> Value {
    let (status, body) = call(app, "/api/me", headers).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    serde_json::from_str(&body).expect("the answer is JSON")
}

#[tokio::test]
async fn me_tells_a_member_nothing_about_how_administrators_are_decided() {
    let auth = test_auth();
    let sid = session_with(
        &auth,
        json!({ "sub": "m-1", "groups": ["visitors"] }),
        "a",
        None,
        Duration::from_secs(300),
    );
    let me = me_json(&me_app(auth.clone()), &cookie_header(&auth, &sid)).await;
    assert_eq!(me["is_admin"], false);
    assert_eq!(me["admin_group"], Value::Null);
    assert_eq!(me["admin_by"], Value::Null);
    assert_eq!(me["admin_console_url"], Value::Null);
    assert_eq!(
        me["groups"],
        json!(["visitors"]),
        "the member's own claims stay"
    );
}

#[tokio::test]
async fn me_in_oidc_mode_reports_the_admin_group_and_how_it_is_decided() {
    // A group decides it (the default configuration): the matched group is named.
    let auth = test_auth();
    let sid = session_with(
        &auth,
        json!({ "sub": "kc-1", "groups": ["/stardelt-admins"] }),
        "a",
        None,
        Duration::from_secs(300),
    );
    let me = me_json(&me_app(auth.clone()), &cookie_header(&auth, &sid)).await;
    assert_eq!(me["is_admin"], true);
    assert_eq!(me["admin_by"], "group");
    assert_eq!(me["admin_group"], "stardelt-admins");

    // A role decides it: the role's value is named and `admin_by` says so.
    let auth = auth_with_claims(ClaimConfig {
        admin_role: Some("Nova.Admin".into()),
        ..ClaimConfig::default()
    });
    let sid = session_with(
        &auth,
        json!({ "sub": "e-1", "roles": ["Nova.Admin"] }),
        "a",
        None,
        Duration::from_secs(300),
    );
    let me = me_json(&me_app(auth.clone()), &cookie_header(&auth, &sid)).await;
    assert_eq!(me["is_admin"], true);
    assert_eq!(me["admin_by"], "role");
    assert_eq!(me["admin_group"], "Nova.Admin");

    // Neither configured: nobody is an administrator because of a claim, and the two
    // fields are null rather than a name nobody configured.
    let auth = auth_with_claims(ClaimConfig {
        admin_group: None,
        admin_role: None,
        ..ClaimConfig::default()
    });
    let sid = session_with(
        &auth,
        json!({ "sub": "e-2", "groups": ["stardelt-admins"], "roles": ["Nova.Admin"] }),
        "a",
        None,
        Duration::from_secs(300),
    );
    let me = me_json(&me_app(auth.clone()), &cookie_header(&auth, &sid)).await;
    assert_eq!(me["is_admin"], false);
    assert_eq!(me["admin_by"], Value::Null);
    assert_eq!(me["admin_group"], Value::Null);
}

#[tokio::test]
async fn me_in_oidc_mode_reports_the_session_end_for_a_browser_session_and_null_for_a_bearer_call()
{
    let auth = test_auth();
    let sid = session_with(
        &auth,
        json!({ "sub": "kc-1" }),
        "a",
        None,
        Duration::from_secs(300),
    );
    let stored = auth.sessions.find(&sid).unwrap().expires_unix;
    let now = unix_now();

    let me = me_json(&me_app(auth.clone()), &cookie_header(&auth, &sid)).await;
    assert_eq!(me["via"], "session");
    assert_eq!(me["session_expires_at"].as_u64(), Some(stored));
    // The end of the session, not the end of the access token: the token here has
    // 300 s left, the session its 8 h lifetime.
    assert!(
        stored >= now + SESSION_TTL.as_secs() - 5 && stored <= now + SESSION_TTL.as_secs() + 5,
        "session end {stored} is not ~{}s from {now}",
        SESSION_TTL.as_secs()
    );

    // A bearer call has no session, so there is no end to report — and the access
    // token's own `exp` is never used in its place.
    let bearer = [(header::AUTHORIZATION, "Bearer good".to_string())];
    let me = me_json(&me_app(auth.clone()), &bearer).await;
    assert_eq!(me["via"], "bearer");
    assert_eq!(me["session_expires_at"], Value::Null);
}

/// `dev` mode keeps the pre-OIDC answer: no administrator decision, no session, and not
/// the oidc-only keys (`skip_serializing_if` territory — a separate struct). The one
/// exception is `shared_account` (stardelt-nova#725): the public-demo banner reads it, so
/// it is always there and always `false` here — a shared account is a fact about an
/// oidc sign-in name (`NOVA_SHARED_ACCOUNTS`), and `dev` mode has no IdP.
#[tokio::test]
async fn me_in_dev_mode_has_the_old_keys_and_shared_account_false() {
    let app = Router::new()
        .route("/api/me", get(crate::me))
        .with_state(crate::router_tests::test_state());
    let (status, body) = call(&app, "/api/me", &[]).await;
    assert_eq!(status, StatusCode::OK);
    let value: Value = serde_json::from_str(&body).unwrap();
    let mut keys: Vec<&str> = value
        .as_object()
        .expect("the answer is an object")
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "admin_console_url",
            "agent_pods",
            "agent_writes",
            "auth_mode",
            "peers",
            "shared_account",
            "stage_kind",
            "stage_name",
            "user",
            "warehouse"
        ],
        "{body}"
    );
    assert_eq!(value["auth_mode"], "static-dev");
    assert_eq!(value["shared_account"], false);
    assert_eq!(
        value["agent_writes"], true,
        "dev mode's administrator has no groups, so Agent mode is not restricted"
    );
}

/// The answer holds claims, never credentials: a session whose access token is
/// `tok-canary-7f3a` never serialises it.
#[tokio::test]
async fn me_never_contains_a_token() {
    let auth = test_auth();
    let sid = session_with(
        &auth,
        json!({ "sub": "kc-1" }),
        "tok-canary-7f3a",
        None,
        Duration::from_secs(300),
    );
    let (status, body) = call(
        &me_app(auth.clone()),
        "/api/me",
        &cookie_header(&auth, &sid),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(!body.contains("tok-canary-7f3a"), "{body}");
}

#[tokio::test]
async fn callback_requires_matching_state_cookie() {
    let auth = test_auth();
    let app = app(auth);
    let (status, body) = call(&app, "/api/auth/callback?code=c&state=s", &[]).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(body.contains("state does not match"));
    let (status, body) = call(
        &app,
        "/api/auth/callback?error=access_denied%3Cscript%3E",
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(body.contains("access_deniedscript"));
    assert!(!body.contains('<'));
}

/// A login hint is a sign-in name, not free text: it goes into the IdP's URL, so
/// anything that is not `[A-Za-z0-9._@-]{1,64}` is dropped rather than escaped.
#[test]
fn safe_login_hint_accepts_names_and_drops_the_rest() {
    assert_eq!(safe_login_hint(Some("demo")), Some("demo"));
    assert_eq!(safe_login_hint(Some(" ada@x.io ")), Some("ada@x.io"));
    assert_eq!(safe_login_hint(Some("")), None);
    assert_eq!(safe_login_hint(Some("a b")), None);
    assert_eq!(safe_login_hint(Some("<x>")), None);
    assert_eq!(safe_login_hint(Some(&"a".repeat(65))), None);
    assert_eq!(safe_login_hint(None), None);
}

#[tokio::test]
async fn login_with_unreachable_idp_fails_closed() {
    let Ok(AuthMode::Oidc(mut cfg)) = AuthMode::from_lookup(env(FULL)) else {
        panic!()
    };
    cfg.issuer = "http://127.0.0.1:9/realms/none".into();
    let auth = AuthState::new(*cfg, reqwest::Client::new(), None);
    let app = app(auth);
    assert_eq!(
        call(&app, "/api/auth/login", &[]).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
}

/// The whole browser flow against an in-process mock IdP: login → callback →
/// session → /api/me → logout. PKCE, state, nonce and client auth are all checked.
#[tokio::test]
async fn full_login_flow_against_mock_idp() {
    #[derive(Default)]
    struct Idp {
        challenge: Mutex<Option<String>>,
        nonce: Mutex<Option<String>>,
    }
    let idp = Arc::new(Idp::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());

    let b = base.clone();
    let disc = move || {
        let b = b.clone();
        async move {
            Json(json!({
                "issuer": b,
                "authorization_endpoint": format!("{b}/authorize"),
                "token_endpoint": format!("{b}/token"),
                "jwks_uri": format!("{b}/jwks"),
                "end_session_endpoint": format!("{b}/logout"),
                "token_endpoint_auth_methods_supported": ["client_secret_post"],
            }))
        }
    };
    let b = base.clone();
    let token = move |State(idp): State<Arc<Idp>>,
                      axum::Form(f): axum::Form<HashMap<String, String>>| {
        let b = b.clone();
        async move {
            let challenge = idp.challenge.lock().unwrap().clone().unwrap();
            let ok = f.get("grant_type").map(String::as_str) == Some("authorization_code")
                && f.get("code").map(String::as_str) == Some("the-code")
                && f.get("client_id").map(String::as_str) == Some(CLIENT)
                && f.get("client_secret").map(String::as_str) == Some("s3cret")
                && f.get("redirect_uri").map(String::as_str)
                    == Some("https://nova.example.com/api/auth/callback")
                && f.get("code_verifier").map(|v| pkce_challenge(v)) == Some(challenge);
            if !ok {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"error": "invalid_grant"})),
                );
            }
            let nonce = idp.nonce.lock().unwrap().clone().unwrap();
            let id = sign(
                &json!({ "iss": b, "aud": CLIENT, "sub": "kc-42", "exp": now() + 300,
                         "nonce": nonce, "preferred_username": "admin",
                         "groups": ["/stardelt-admins"] }),
                Some("k1"),
            );
            (
                StatusCode::OK,
                Json(json!({ "access_token": "opaque", "id_token": id,
                             "token_type": "Bearer", "expires_in": 300 })),
            )
        }
    };
    let mock = Router::new()
        .route("/.well-known/openid-configuration", get(disc))
        .route("/jwks", get(|| async { Json(json!({ "keys": jwks() })) }))
        .route("/token", post(token))
        .with_state(idp.clone());
    tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });

    let Ok(AuthMode::Oidc(mut cfg)) = AuthMode::from_lookup(env(FULL)) else {
        panic!()
    };
    cfg.issuer = base.clone();
    let auth = AuthState::new(*cfg, reqwest::Client::new(), None);
    let app = app(auth);

    // 1. login → 303 to the IdP with PKCE + state + nonce, and a login cookie.
    let resp = app
        .clone()
        .oneshot(
            HttpRequest::get("/api/auth/login?return_to=/catalog&login_hint=demo")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::SEE_OTHER);
    let loc = Url::parse(resp.headers()[header::LOCATION].to_str().unwrap()).unwrap();
    assert!(loc.as_str().starts_with(&format!("{base}/authorize?")));
    let q: HashMap<String, String> = loc.query_pairs().into_owned().collect();
    assert_eq!(q["code_challenge_method"], "S256");
    assert_eq!(q["response_type"], "code");
    assert_eq!(q["login_hint"], "demo");
    *idp.challenge.lock().unwrap() = Some(q["code_challenge"].clone());
    *idp.nonce.lock().unwrap() = Some(q["nonce"].clone());
    let login_cookie = resp.headers()[header::SET_COOKIE].to_str().unwrap();
    assert!(login_cookie.contains("Path=/api/auth"));
    let login_pair = login_cookie.split(';').next().unwrap().to_string();

    // 2. callback with the browser's login cookie → session cookie + redirect.
    let cb = format!("/api/auth/callback?code=the-code&state={}", q["state"]);
    let resp = app
        .clone()
        .oneshot(
            HttpRequest::get(&cb)
                .header(header::COOKIE, &login_pair)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::SEE_OTHER);
    assert_eq!(resp.headers()[header::LOCATION], "/catalog");
    let session_pair = resp
        .headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .map(|v| v.to_str().unwrap())
        .find(|c| c.starts_with("nova_session=") && c.contains("HttpOnly"))
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();

    // The state is one-shot: replaying the callback fails.
    let (status, _) = call(&app, &cb, &[(header::COOKIE, login_pair.clone())]).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // 3. the session authenticates API calls.
    let cookie = vec![(header::COOKIE, session_pair.clone())];
    assert_eq!(
        call(&app, "/api/me", &cookie).await,
        (StatusCode::OK, "kc-42".into())
    );

    // 4. logout → 303 to the IdP's end-session endpoint, no token in the URL.
    let resp = app
        .clone()
        .oneshot(
            HttpRequest::post("/api/auth/logout")
                .header(header::COOKIE, &session_pair)
                .header(header::ORIGIN, "https://nova.example.com")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::SEE_OTHER);
    let loc = resp.headers()[header::LOCATION].to_str().unwrap();
    assert!(loc.starts_with(&format!("{base}/logout?client_id=nova")));
    assert!(!loc.contains("id_token"));
    assert_eq!(
        call(&app, "/api/me", &cookie).await.0,
        StatusCode::UNAUTHORIZED
    );

    // Cross-origin logout is refused.
    let resp = app
        .clone()
        .oneshot(
            HttpRequest::post("/api/auth/logout")
                .header(header::ORIGIN, "https://evil.example")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
}

/// `SameSite=Lax` is not an origin check: a page on a sibling host is the same *site*, so
/// a cookie write must be refused unless its `Origin` is Nova's own. A bearer caller is not
/// a browser and sends no `Origin`; a browser write does.
#[tokio::test]
async fn cross_origin_cookie_writes_are_refused() {
    let auth = test_auth();
    let app = app(auth.clone());
    let sid = session_for(&auth, "kc-42");
    let cookie = cookie_header(&auth, &sid);

    // A signed-in cookie POST from another host: refused before the session is read.
    let mut evil = cookie.clone();
    evil.push((header::ORIGIN, "https://evil.example".into()));
    let (status, body) = call_post(&app, "/api/write", &evil).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(body.contains("cross-origin request refused"), "{body}");

    // From Nova's own origin: allowed.
    let mut same = cookie.clone();
    same.push((header::ORIGIN, auth.config.public_url.clone()));
    let (status, body) = call_post(&app, "/api/write", &same).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, "written");

    // A bearer token identifies the caller, not a browser cookie: its `Origin` is not consulted.
    let bearer = vec![
        (header::AUTHORIZATION, "Bearer good".to_string()),
        (header::ORIGIN, "https://evil.example".to_string()),
    ];
    assert_eq!(
        call_post(&app, "/api/write", &bearer).await.0,
        StatusCode::OK
    );
}

/// The hint reaches the IdP's URL only when it is a plain sign-in name. `a b` is
/// dropped, never escaped — and never echoed by Nova.
#[tokio::test]
async fn login_drops_an_unsafe_login_hint() {
    #[derive(Default)]
    struct Idp {
        challenge: Mutex<Option<String>>,
        nonce: Mutex<Option<String>>,
    }
    let idp = Arc::new(Idp::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());

    let b = base.clone();
    let disc = move || {
        let b = b.clone();
        async move {
            Json(json!({
                "issuer": b,
                "authorization_endpoint": format!("{b}/authorize"),
                "token_endpoint": format!("{b}/token"),
                "jwks_uri": format!("{b}/jwks"),
                "end_session_endpoint": format!("{b}/logout"),
                "token_endpoint_auth_methods_supported": ["client_secret_post"],
            }))
        }
    };
    let b = base.clone();
    let token = move |State(idp): State<Arc<Idp>>,
                      axum::Form(f): axum::Form<HashMap<String, String>>| {
        let b = b.clone();
        async move {
            let challenge = idp.challenge.lock().unwrap().clone().unwrap();
            let ok = f.get("grant_type").map(String::as_str) == Some("authorization_code")
                && f.get("code").map(String::as_str) == Some("the-code")
                && f.get("client_id").map(String::as_str) == Some(CLIENT)
                && f.get("client_secret").map(String::as_str) == Some("s3cret")
                && f.get("redirect_uri").map(String::as_str)
                    == Some("https://nova.example.com/api/auth/callback")
                && f.get("code_verifier").map(|v| pkce_challenge(v)) == Some(challenge);
            if !ok {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"error": "invalid_grant"})),
                );
            }
            let nonce = idp.nonce.lock().unwrap().clone().unwrap();
            let id = sign(
                &json!({ "iss": b, "aud": CLIENT, "sub": "kc-42", "exp": now() + 300,
                         "nonce": nonce, "preferred_username": "admin",
                         "groups": ["/stardelt-admins"] }),
                Some("k1"),
            );
            (
                StatusCode::OK,
                Json(json!({ "access_token": "opaque", "id_token": id,
                             "token_type": "Bearer", "expires_in": 300 })),
            )
        }
    };
    let mock = Router::new()
        .route("/.well-known/openid-configuration", get(disc))
        .route("/jwks", get(|| async { Json(json!({ "keys": jwks() })) }))
        .route("/token", post(token))
        .with_state(idp.clone());
    tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });

    let Ok(AuthMode::Oidc(mut cfg)) = AuthMode::from_lookup(env(FULL)) else {
        panic!()
    };
    cfg.issuer = base.clone();
    let auth = AuthState::new(*cfg, reqwest::Client::new(), None);
    let app = app(auth);

    let resp = app
        .clone()
        .oneshot(
            HttpRequest::get("/api/auth/login?login_hint=a%20b")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::SEE_OTHER);
    let loc = Url::parse(resp.headers()[header::LOCATION].to_str().unwrap()).unwrap();
    let q: HashMap<String, String> = loc.query_pairs().into_owned().collect();
    assert!(!q.contains_key("login_hint"), "{q:?}");
    assert!(!loc.as_str().contains("a%20b"), "{}", loc.as_str());
}

// --- sessions in the state store (#103 slice c) ---------------------------

/// A session's credentials survive the row's round trip, and a token that ended while
/// Nova was down comes back needing a refresh rather than being replayed.
#[test]
fn stored_credentials_round_trip_and_an_ended_token_needs_a_refresh() {
    let identity = identity_from_claims(&json!({ "sub": "s" }), &ClaimConfig::default()).unwrap();
    let mut creds = Credentials::new(
        identity.clone(),
        TokenSet {
            access_token: Secret::new("a"),
            id_token: Some(Secret::new("i")),
            refresh_token: Some(Secret::new("r")),
        },
        Duration::from_secs(300),
    );
    // The token ended while the process was down.
    creds.expires_at = Instant::now();
    let plain = serde_json::to_vec(&StoredCredentials::from_credentials(&creds)).unwrap();
    let back: StoredCredentials = serde_json::from_slice(&plain).unwrap();
    let back = back.into_credentials();
    assert_eq!(back.identity, identity);
    assert_eq!(back.tokens.access_token.expose(), "a");
    assert!(back.needs_refresh());
    assert_eq!(back.lifetime, Duration::from_secs(300));
}

/// The restart case: the map is empty, the row is not. The next request with the same
/// cookie loads the session back under its own id and deadline.
#[tokio::test]
#[ignore = "needs NOVA_TEST_DATABASE_URL"]
async fn a_session_survives_a_restart_when_the_state_store_is_on() {
    let pool = crate::db::test_support::migrated_pool().await;
    let idp = FakeIdp::start().await;
    let auth = auth_for_idp_with_pool(&idp, Some(pool.clone()));
    let sid = session_with(
        &auth,
        json!({ "sub": "kc-42" }),
        "a",
        Some("r1"),
        Duration::from_secs(300),
    );
    let (expires_unix, identity) = {
        let session = auth.sessions.find(&sid).unwrap();
        let creds = session.credentials.lock().await;
        auth.persist_session(&sid, &creds, session.expires_unix)
            .await;
        (session.expires_unix, creds.identity.clone())
    };

    // The second process: same config and secret, an empty map.
    let second = auth_for_idp_with_pool(&idp, Some(pool.clone()));
    assert!(
        second.sessions.find(&sid).is_none(),
        "the restart emptied the map"
    );
    let (loaded, token, ends_at) = second.session_credentials(&sid).await.unwrap();
    assert_eq!(loaded, identity);
    assert_eq!(token.unwrap().expose(), "a");
    assert_eq!(ends_at, Some(expires_unix));
    // The load put it back in the map, so the next request does not read the store.
    assert!(second.sessions.find(&sid).is_some());
}

/// A row this Nova cannot open (another secret, another layout) is deleted and the
/// request signs in again — never served, never retried on every request.
#[tokio::test]
#[ignore = "needs NOVA_TEST_DATABASE_URL"]
async fn a_session_sealed_with_another_secret_is_deleted_and_signs_out() {
    let pool = crate::db::test_support::migrated_pool().await;
    let idp = FakeIdp::start().await;
    let auth = auth_for_idp_with_pool(&idp, Some(pool.clone()));
    let sid = "a-session-id-from-another-nova";
    let hash = session_store::id_hash(sid);
    let sealed = seal::Sealer::from_secret(b"a different secret of 32 bytes ok")
        .seal(b"{}", hash.as_bytes())
        .unwrap();
    let now = unix_now() as i64;
    session_store::save(Some(&pool), &hash, &sealed, now + 3600, now).await;

    let err = auth.session_credentials(sid).await.unwrap_err();
    assert!(matches!(err, AuthError::Unauthenticated), "{err}");
    assert!(
        session_store::load(Some(&pool), &hash, unix_now() as i64)
            .await
            .is_none(),
        "the row must be deleted"
    );
}

// --- Deploy principals (#57, #1038) ---------------------------------

#[test]
fn deploy_stage_is_read_from_azp() {
    assert_eq!(deploy_stage(Some("stardelt-deploy-prod")), Some("prod"));
    assert_eq!(deploy_stage(Some("stardelt-deploy-")), None);
    assert_eq!(deploy_stage(Some("nova")), None);
    assert_eq!(deploy_stage(None), None);
}

// --- CI tokens (#1845 slice 1) --------------------------------------

/// GitHub's immutable-id `sub` form, as spike #1868 measured it.
const CI_MAIN: &str = "repo:stardelt@285991931/stardelt@1453997446:ref:refs/heads/main";
const CI_OTHER: &str = "repo:stardelt@285991931/stardelt@1453997446:ref:refs/heads/release";

/// One `DeployStage` as the API server holds it: only the fields the verifier reads.
fn ci_stage(name: &str, subject: &str, audience: &str) -> DeployStage {
    serde_json::from_value(json!({
        "metadata": { "name": name, "namespace": "stardelt" },
        "spec": { "audience": audience, "subject": subject, "group": "analytics" }
    }))
    .expect("a DeployStage")
}

/// A GitHub Actions token: RS256 with the test key, `iss` the fake provider's.
fn ci_token(idp: &FakeIdp, sub: &str, aud: &str, jti: &str) -> String {
    sign(
        &json!({
            "iss": idp.base, "aud": aud, "sub": sub, "jti": jti,
            "exp": now() + 300, "iat": now(), "typ": "JWT",
        }),
        Some("k1"),
    )
}

#[tokio::test]
async fn ci_tokens_match_a_stage_by_subject_and_audience() {
    let idp = FakeIdp::start().await;
    let ci = CiTokens::with_issuer(reqwest::Client::new(), idp.base.clone());
    let stages = vec![
        ci_stage("prod", CI_MAIN, "stardelt-deploy"),
        ci_stage("staging", CI_OTHER, "stardelt-deploy"),
    ];
    let token = ci_token(&idp, CI_MAIN, "stardelt-deploy", "j1");
    assert_eq!(ci.stage_for(&token, &stages).await.unwrap(), "prod");
    let token = ci_token(&idp, CI_OTHER, "stardelt-deploy", "j2");
    assert_eq!(ci.stage_for(&token, &stages).await.unwrap(), "staging");
    // A branch no stage names is refused, whatever else matches.
    let unknown = "repo:stardelt@285991931/stardelt@1453997446:ref:refs/heads/feature";
    let token = ci_token(&idp, unknown, "stardelt-deploy", "j3");
    assert!(matches!(
        ci.stage_for(&token, &stages).await,
        Err(AuthError::Unauthenticated)
    ));
}

#[tokio::test]
async fn ci_tokens_refuse_a_replayed_jti() {
    let idp = FakeIdp::start().await;
    let ci = CiTokens::with_issuer(reqwest::Client::new(), idp.base.clone());
    let stages = vec![ci_stage("prod", CI_MAIN, "stardelt-deploy")];
    let token = ci_token(&idp, CI_MAIN, "stardelt-deploy", "once");
    assert_eq!(ci.stage_for(&token, &stages).await.unwrap(), "prod");
    assert!(matches!(
        ci.stage_for(&token, &stages).await,
        Err(AuthError::Unauthenticated)
    ));
}

#[tokio::test]
async fn ci_tokens_refuse_a_foreign_issuer_and_a_wrong_audience() {
    let idp = FakeIdp::start().await;
    let ci = CiTokens::with_issuer(reqwest::Client::new(), idp.base.clone());
    let stages = vec![ci_stage("prod", CI_MAIN, "stardelt-deploy")];
    let foreign = sign(
        &json!({
            "iss": "https://evil.example", "aud": "stardelt-deploy",
            "sub": CI_MAIN, "jti": "x1", "exp": now() + 300,
        }),
        Some("k1"),
    );
    assert!(matches!(
        ci.stage_for(&foreign, &stages).await,
        Err(AuthError::Unauthenticated)
    ));
    let wrong_aud = ci_token(&idp, CI_MAIN, "other", "x2");
    assert!(matches!(
        ci.stage_for(&wrong_aud, &stages).await,
        Err(AuthError::Unauthenticated)
    ));
    assert_eq!(
        idp.discoveries(),
        0,
        "a token that cannot match must not cost a discovery request"
    );
}

#[tokio::test]
async fn a_ci_token_is_a_deploy_principal() {
    let idp = FakeIdp::start().await;
    let Ok(AuthMode::Oidc(cfg)) = AuthMode::from_lookup(env(FULL)) else {
        panic!()
    };
    let provider = Arc::new(Provider::new(reqwest::Client::new(), idp.base.clone()));
    let auth = AuthState::with_validator_and_ci(
        *cfg,
        provider,
        Arc::new(MockValidator),
        CiTokens::with_issuer(reqwest::Client::new(), idp.base.clone()),
        None,
    );
    let token = ci_token(&idp, CI_MAIN, "stardelt-deploy", "j4");
    let stages = vec![ci_stage("prod", CI_MAIN, "stardelt-deploy")];
    let (principal, _) = auth.authenticate_ci(&token, &stages).await.unwrap();
    assert_eq!(principal.client_id.as_deref(), Some("stardelt-deploy-prod"));
    assert_eq!(principal.via, "ci");
    assert!(!principal.identity.is_admin);
}

// --- Agent pods (#2384 slice 3a-i) ---------------------------------

/// A fake API server for the two calls an agent pod's token costs: the TokenReview and
/// the `AgentPod` read. Same shape as `admin_catalogs.rs`'s `mod fake_kube`.
mod fake_cluster {
    use std::sync::{Arc, Mutex};

    use axum::{
        Json, Router,
        extract::{Path, State},
        routing::{get, post},
    };
    use serde_json::{Value, json};

    pub struct Fake {
        /// The `status.podName` the `AgentPod` answers: the pod the operator recorded.
        pub pod_name: String,
        /// The `status.podUid` the `AgentPod` answers: that pod's own UID.
        pub pod_uid: String,
        /// The pod the token was minted for, as the kubelet bound it: name and UID.
        pub token_pod_name: String,
        pub token_pod_uid: String,
        /// What the TokenReview says about the token.
        pub authenticated: bool,
    }

    type Shared = Arc<Mutex<Fake>>;

    async fn review(State(state): State<Shared>, _body: String) -> Json<Value> {
        let state = state.lock().unwrap();
        Json(json!({
            "apiVersion": "authentication.k8s.io/v1",
            "kind": "TokenReview",
            "status": {
                "authenticated": state.authenticated,
                "audiences": ["nova-agent"],
                // A bound token names the pod the kubelet minted it for: name and UID.
                "user": {
                    "username": format!(
                        "system:serviceaccount:{}:agent-wilma",
                        crate::cluster::namespace()
                    ),
                    "extra": {
                        "authentication.kubernetes.io/pod-name": [state.token_pod_name],
                        "authentication.kubernetes.io/pod-uid": [state.token_pod_uid]
                    }
                }
            }
        }))
    }

    async fn agent_pod(
        State(state): State<Shared>,
        Path((_namespace, name)): Path<(String, String)>,
    ) -> Json<Value> {
        let state = state.lock().unwrap();
        Json(json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "AgentPod",
            "metadata": { "name": name, "namespace": crate::cluster::namespace() },
            "spec": {
                "owner": "kc-42",
                "image": "ghcr.io/stardelt/agent:dev",
                "modelEndpoint": "lab"
            },
            "status": {
                "phase": "Running",
                "podName": state.pod_name,
                "podUid": state.pod_uid
            }
        }))
    }

    pub async fn start() -> kube::Client {
        start_with("agent-wilma", true).await
    }

    pub async fn start_with(pod_name: &str, authenticated: bool) -> kube::Client {
        start_full(pod_name, "pod-uid-1", pod_name, "pod-uid-1", authenticated).await
    }

    pub async fn start_full(
        pod_name: &str,
        pod_uid: &str,
        token_pod_name: &str,
        token_pod_uid: &str,
        authenticated: bool,
    ) -> kube::Client {
        let shared = Arc::new(Mutex::new(Fake {
            pod_name: pod_name.to_string(),
            pod_uid: pod_uid.to_string(),
            token_pod_name: token_pod_name.to_string(),
            token_pod_uid: token_pod_uid.to_string(),
            authenticated,
        }));
        let app = Router::new()
            .route("/apis/authentication.k8s.io/v1/tokenreviews", post(review))
            .route(
                "/apis/stardelt.io/v1alpha1/namespaces/{namespace}/agentpods/{name}",
                get(agent_pod),
            )
            .with_state(shared);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let url = format!("http://{addr}").parse().unwrap();
        kube::Client::try_from(kube::Config::new(url)).expect("a client for the fake API")
    }
}

/// Wilma's live browser session: the one an agent pod of hers acts as.
fn wilmas_session(auth: &AuthState) -> String {
    session_with(
        auth,
        json!({ "sub": "kc-42", "preferred_username": "wilma", "groups": ["shop"] }),
        "the-person-token",
        None,
        Duration::from_secs(300),
    )
}

/// The one door an agent pod's token opens: the person, marked `agent`, with that
/// person's own access token — nothing is minted.
#[tokio::test]
async fn agent_pod_token_becomes_the_person() {
    let idp = FakeIdp::start().await;
    let auth = auth_for_idp(&idp);
    let app = crate::router_tests::test_state_with_kube(fake_cluster::start().await);
    wilmas_session(&auth);
    let principal = auth.authenticate_agent_pod("a-token", &app).await.unwrap();
    assert_eq!(principal.identity.sub, "kc-42");
    assert_eq!(principal.via, "agent");
    assert_eq!(principal.access_token.unwrap().expose(), "the-person-token");
    assert!(principal.client_id.is_none());
}

/// Signing out of the newest browser session leaves the older live session as the pod's
/// identity; it used to answer 401 until the person signed in again.
#[tokio::test]
async fn a_signed_out_newest_session_leaves_the_older_one_for_the_pod() {
    let idp = FakeIdp::start().await;
    let auth = auth_for_idp(&idp);
    let app = crate::router_tests::test_state_with_kube(fake_cluster::start().await);
    let claims = json!({ "sub": "kc-42", "preferred_username": "wilma", "groups": ["shop"] });
    let _older = session_with(
        &auth,
        claims.clone(),
        "the-older-token",
        None,
        Duration::from_secs(300),
    );
    let newer = session_with(
        &auth,
        claims,
        "the-newer-token",
        None,
        Duration::from_secs(300),
    );
    auth.sessions.remove(&newer);
    let principal = auth.authenticate_agent_pod("a-token", &app).await.unwrap();
    assert_eq!(principal.access_token.unwrap().expose(), "the-older-token");
}

/// No sign-in, no door: the pod's person must have a live session.
#[tokio::test]
async fn agent_pod_without_a_live_session_is_refused() {
    let idp = FakeIdp::start().await;
    let auth = auth_for_idp(&idp);
    let app = crate::router_tests::test_state_with_kube(fake_cluster::start().await);
    assert!(matches!(
        auth.authenticate_agent_pod("a-token", &app).await,
        Err(AuthError::Unauthenticated)
    ));
}

/// A pod somebody else started with the agent's ServiceAccount is not the recorded pod.
#[tokio::test]
async fn agent_pod_that_is_not_the_recorded_pod_is_refused() {
    let idp = FakeIdp::start().await;
    let auth = auth_for_idp(&idp);
    // The operator recorded `agent-other`; the token is from `agent-wilma`.
    let client =
        fake_cluster::start_full("agent-other", "pod-uid-1", "agent-wilma", "pod-uid-1", true)
            .await;
    let app = crate::router_tests::test_state_with_kube(client);
    wilmas_session(&auth);
    assert!(matches!(
        auth.authenticate_agent_pod("a-token", &app).await,
        Err(AuthError::Unauthenticated)
    ));
}

/// A pod that took the recorded name is not the operator's pod: its UID is another one.
#[tokio::test]
async fn agent_pod_token_from_another_pod_with_the_same_name_is_refused() {
    let idp = FakeIdp::start().await;
    let auth = auth_for_idp(&idp);
    // The AgentPod records `agent-wilma` / `pod-uid-1`; the token was minted for a pod
    // that took the same name (`pod-uid-2`).
    let client =
        fake_cluster::start_full("agent-wilma", "pod-uid-1", "agent-wilma", "pod-uid-2", true)
            .await;
    let app = crate::router_tests::test_state_with_kube(client);
    wilmas_session(&auth);
    assert!(matches!(
        auth.authenticate_agent_pod("a-token", &app).await,
        Err(AuthError::Unauthenticated)
    ));
}

/// The API server is the one that decides; its refusal is Nova's 401.
#[tokio::test]
async fn agent_pod_token_review_refusal_is_refused() {
    let idp = FakeIdp::start().await;
    let auth = auth_for_idp(&idp);
    let client = fake_cluster::start_with("agent-wilma", false).await;
    let app = crate::router_tests::test_state_with_kube(client);
    wilmas_session(&auth);
    assert!(matches!(
        auth.authenticate_agent_pod("a-token", &app).await,
        Err(AuthError::Unauthenticated)
    ));
}

/// The API server could not be asked: the pod's person is told to retry (503), not to
/// sign in again (401).
#[tokio::test]
async fn an_unreachable_cluster_api_is_a_503_not_a_401() {
    let idp = FakeIdp::start().await;
    let auth = auth_for_idp(&idp);
    // Nothing listens on port 1, so the TokenReview cannot be asked.
    let client = kube::Client::try_from(kube::Config::new("http://127.0.0.1:1".parse().unwrap()))
        .expect("a client for a closed port");
    let app = crate::router_tests::test_state_with_kube(client);
    match auth.authenticate_agent_pod("a-token", &app).await {
        Err(error) => {
            assert!(
                matches!(error, AuthError::ClusterUnavailable(_)),
                "{error:?}"
            );
            assert_eq!(
                error.into_response().status(),
                StatusCode::SERVICE_UNAVAILABLE
            );
        }
        Ok(_) => panic!("a closed API server must not authenticate an agent pod"),
    }
}

/// Only a token that names the agent audience costs a TokenReview; every other bad
/// bearer keeps the plain 401 without an API-server call.
#[test]
fn a_bearer_without_the_agent_audience_is_not_tried() {
    let unsigned = |aud: Value| {
        let header = URL_SAFE_NO_PAD.encode(b"{\"alg\":\"RS256\"}");
        let payload = URL_SAFE_NO_PAD
            .encode(serde_json::to_vec(&json!({ "aud": aud, "exp": now() + 300 })).unwrap());
        format!("{header}.{payload}.sig")
    };
    let headers = |token: &str| {
        let mut h = HeaderMap::new();
        h.insert(
            header::AUTHORIZATION,
            format!("Bearer {token}").parse().unwrap(),
        );
        h
    };
    assert!(agent_token(&headers(&unsigned(json!("stardelt")))).is_none());
    // An array audiences claim is read the same way.
    assert!(agent_token(&headers(&unsigned(json!(["stardelt", "other"])))).is_none());
    // The audience that does name an agent: the prefilter must let it through.
    let agent = unsigned(json!("nova-agent"));
    assert_eq!(agent_token(&headers(&agent)), Some(agent.as_str()));
}

/// A fake API server holding `DeployStage` objects: `deploy_stages` lists them and
/// `stage_owner_group` reads one.
async fn fake_stage_api(stages: Vec<DeployStage>) -> kube::Client {
    async fn list(State(items): State<Arc<Vec<DeployStage>>>) -> Json<Value> {
        Json(json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "DeployStageList",
            "metadata": { "resourceVersion": "1" },
            "items": *items,
        }))
    }
    async fn one(
        State(items): State<Arc<Vec<DeployStage>>>,
        axum::extract::Path((_ns, name)): axum::extract::Path<(String, String)>,
    ) -> Response {
        match items
            .iter()
            .find(|stage| stage.metadata.name.as_deref() == Some(name.as_str()))
        {
            Some(stage) => Json(stage.clone()).into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
        }
    }
    let app = Router::new()
        .route(
            "/apis/stardelt.io/v1alpha1/namespaces/{ns}/deploystages",
            get(list),
        )
        .route(
            "/apis/stardelt.io/v1alpha1/namespaces/{ns}/deploystages/{name}",
            get(one),
        )
        .with_state(Arc::new(stages));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let url = format!("http://{addr}").parse().unwrap();
    kube::Client::try_from(kube::Config::new(url)).expect("a client for the fake API")
}

/// The CI verifier's own auth state, with the fake provider as GitHub.
fn ci_auth(idp: &FakeIdp) -> Arc<AuthState> {
    let Ok(AuthMode::Oidc(cfg)) = AuthMode::from_lookup(env(FULL)) else {
        panic!()
    };
    let provider = Arc::new(Provider::new(reqwest::Client::new(), idp.base.clone()));
    AuthState::with_validator_and_ci(
        *cfg,
        provider,
        Arc::new(MockValidator),
        CiTokens::with_issuer(reqwest::Client::new(), idp.base.clone()),
        None,
    )
}

/// The whole path, not just `stage_for`: a GitHub token reaches the deployment routes as
/// the stage's principal, and every other route refuses it (#1845).
#[tokio::test]
async fn a_github_token_passes_the_middleware_as_its_stage_only() {
    let idp = FakeIdp::start().await;
    let auth = ci_auth(&idp);
    let kube = fake_stage_api(vec![ci_stage("prod", CI_MAIN, "stardelt-deploy")]).await;
    let app = app_with_state(auth, crate::router_tests::test_state_with_kube(kube));
    let bearer = |t: &str| vec![(header::AUTHORIZATION, format!("Bearer {t}"))];

    // A route outside the deployment routes: refused as a deploy principal.
    let token = ci_token(&idp, CI_MAIN, "stardelt-deploy", "mw-1");
    let (status, body) = call_post(&app, "/api/write", &bearer(&token)).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "body: {body}");
    assert!(body.contains("plan and record deployments"), "{body}");

    // A deployment read: admitted with the stage's identity (a fresh `jti` — one token
    // is one request).
    let token = ci_token(&idp, CI_MAIN, "stardelt-deploy", "mw-2");
    assert_eq!(
        call(&app, "/api/me", &bearer(&token)).await,
        (StatusCode::OK, "ci:prod".into())
    );
}

/// The fail-closed case: no readable `DeployStage` means no CI principal, never a plain
/// unauthenticated bypass.
#[tokio::test]
async fn a_github_token_without_readable_stages_is_refused() {
    let idp = FakeIdp::start().await;
    let app = app(ci_auth(&idp));
    let token = ci_token(&idp, CI_MAIN, "stardelt-deploy", "mw-3");
    let bearer = vec![(header::AUTHORIZATION, format!("Bearer {token}"))];
    let (status, body) = call(&app, "/api/me", &bearer).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(body.contains("unauthenticated"), "{body}");
}

/// A deploy principal is admitted by `require_auth` for the deployments routes, the two
/// reads a bundle plan makes, and the CLI's sign-in confirmation only (`/api/me/extra` is a
/// different route).
#[test]
fn deploy_route_is_the_deployment_routes_and_the_plans_reads() {
    for path in [
        "/api/me",
        "/api/deployments",
        "/api/deployments/plan",
        "/api/deployments/7/rollback",
        "/api/catalog/catalogs",
        "/api/pipelines/validate",
    ] {
        assert!(deploy_route(path), "{path} must be admitted");
    }
    for path in [
        "/api/pipelines",
        "/api/query",
        "/api/catalog/namespaces",
        "/api/me/extra",
    ] {
        assert!(!deploy_route(path), "{path} must be refused");
    }
}

/// A deploy principal's identity carries its stage's group (#57): the validate route checks
/// the owner group against it, and the token itself carries none.
#[test]
fn a_deploy_principal_takes_its_stages_group() {
    let identity = Identity {
        sub: "service-account-stardelt-deploy-dev".into(),
        display_name: "service-account-stardelt-deploy-dev".into(),
        email: None,
        name: None,
        groups: vec!["visitors".into()],
        roles: Vec::new(),
        groups_overage: false,
        is_admin: false,
    };
    let with = with_deploy_group(identity.clone(), Some("demo".into()));
    assert_eq!(
        with.groups,
        vec!["demo".to_string()],
        "the stage's group replaces the token's groups"
    );
    let without = with_deploy_group(identity.clone(), None);
    assert_eq!(
        without.groups,
        vec!["visitors".to_string()],
        "no stage group leaves the token's groups alone"
    );
}

/// `aud: stardelt-deploy` alone is not a credential: the `azp` must name a stage.
#[test]
fn deploy_audience_without_a_stage_azp_is_wrong_audience() {
    let deploy = vec!["stardelt-deploy".to_string()];
    let mut claims = base_claims();
    claims["aud"] = json!("stardelt-deploy");
    claims["azp"] = json!("nova");
    let verified = verify_jwt(&sign(&claims, Some("k1")), &jwks(), &expect_access(&deploy))
        .expect("the audience half succeeds");
    assert_eq!(claim_str(&verified, "azp").as_deref(), Some("nova"));
    assert_eq!(
        deploy_stage(claim_str(&verified, "azp").as_deref()),
        None,
        "a foreign azp is refused"
    );

    claims.as_object_mut().unwrap().remove("azp");
    let verified = verify_jwt(&sign(&claims, Some("k1")), &jwks(), &expect_access(&deploy))
        .expect("the audience half succeeds");
    assert_eq!(claim_str(&verified, "azp"), None);
    assert_eq!(deploy_stage(None), None, "a missing azp is refused");
}

/// The middleware reads the *public* path: the API router is nested at `/api`, so
/// `uri().path()` is `/me` and `/deployments/plan` inside `require_auth` (#1051).
#[tokio::test]
async fn a_deploy_principal_is_admitted_on_the_deployments_routes_behind_the_nested_router() {
    struct DeployValidator;
    impl BearerValidator for DeployValidator {
        fn validate<'a>(&'a self, _token: &'a str) -> BoxFuture<'a, Result<Identity, AuthError>> {
            Box::pin(async move {
                identity_from_claims(&json!({ "sub": "ci" }), &ClaimConfig::default())
            })
        }
        fn validate_browser_facts<'a>(
            &'a self,
            token: &'a str,
        ) -> BoxFuture<'a, Result<(Identity, BearerFacts), AuthError>> {
            Box::pin(async move {
                Ok((
                    self.validate(token).await?,
                    BearerFacts {
                        scopes: Vec::new(),
                        client_id: Some("stardelt-deploy-dev".into()),
                        agent: None,
                    },
                ))
            })
        }
    }

    let Ok(AuthMode::Oidc(cfg)) = AuthMode::from_lookup(env(FULL)) else {
        panic!("the test configuration is an oidc one")
    };
    let provider = Arc::new(Provider::new(reqwest::Client::new(), cfg.issuer.clone()));
    let auth = AuthState::with_validator(*cfg, provider, Arc::new(DeployValidator), None);
    let context = AuthContext {
        auth,
        app: crate::router_tests::test_state(),
    };
    // The shape `main` builds: routes without `/api`, the layer on them, then the nest.
    let protected = Router::new()
        .route("/me", get(|| async { "me" }))
        .route(
            "/deployments/plan",
            axum::routing::post(|| async { "plan" }),
        )
        .route("/pipelines", get(|| async { "pipelines" }))
        .route_layer(axum::middleware::from_fn_with_state(context, require_auth));
    let app = Router::new().nest("/api", protected);
    async fn ask(app: &Router, method: &str, uri: &str) -> (StatusCode, String) {
        let request = HttpRequest::builder()
            .method(method)
            .uri(uri)
            .header(header::AUTHORIZATION, "Bearer t")
            .body(Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(request).await.unwrap();
        let status = resp.status();
        let body = axum::body::to_bytes(resp.into_body(), 1 << 16)
            .await
            .unwrap();
        (status, String::from_utf8_lossy(&body).into_owned())
    }

    assert_eq!(ask(&app, "GET", "/api/me").await.0, StatusCode::OK);
    assert_eq!(
        ask(&app, "POST", "/api/deployments/plan").await.0,
        StatusCode::OK
    );
    let (status, body) = ask(&app, "GET", "/api/pipelines").await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body.contains("a deploy principal may only plan and record deployments (stage `dev`)"),
        "{body}"
    );
}

#[test]
fn a_system_identity_is_an_administrator() {
    let job = Identity::system("job");
    assert!(job.is_admin, "a platform job is an administrator");
    assert!(job.groups.is_empty(), "a platform job has no groups");
    assert_eq!(job.sub, "job");
}
