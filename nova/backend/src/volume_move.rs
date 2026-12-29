//! Volume move (stardelt/stardelt#4144): rename or move one file, or one folder
//! recursively, inside a volume (design note `design/volumes.md`). The handler lives
//! here so `volume_files.rs` stays within the backend file-size budget.

use std::sync::Arc;

use axum::{
    Extension, Json,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use rusty_s3::S3Action;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::AppState;
use crate::auth::Principal;
use crate::volume_files::{
    PRESIGN_TTL, VolumeStoreError, authorize, clean_path, refuse, resolve_s3, send_s3,
    store_unavailable,
};

/// The most objects one folder move may touch.
const MAX_MOVE_OBJECTS: usize = 200;
/// Characters left unencoded in the `x-amz-copy-source` header path.
const COPY_SOURCE_SAFE: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~')
    .remove(b'/');

#[derive(Debug, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct MoveRequest {
    pub from: String,
    pub to: String,
    #[serde(default)]
    pub overwrite: bool,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct MovedObject {
    pub from: String,
    pub to: String,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct MoveResponse {
    pub from: String,
    pub to: String,
    pub moved: Vec<MovedObject>,
}

/// A move refusal (502). Every 502 from the move route carries `error` and `code`; a folder
/// move that failed partway also names how many objects moved and the source that failed.
#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct MovePartialResponse {
    pub error: String,
    pub code: String,
    pub moved: Option<usize>,
    pub failed: Option<String>,
}

async fn object_exists(
    http: &reqwest::Client,
    bucket: &rusty_s3::Bucket,
    credentials: &rusty_s3::Credentials,
    key: &str,
) -> Result<bool, VolumeStoreError> {
    let action = bucket.head_object(Some(credentials), key);
    let url = action.sign(PRESIGN_TTL);
    match send_s3(http.head(url)).await {
        Ok(_) => Ok(true),
        Err(VolumeStoreError::Refused(404)) => Ok(false),
        Err(e) => Err(e),
    }
}

/// S3 server-side copy: an authenticated `PUT` of the destination key with an empty
/// body and a signed `x-amz-copy-source` header naming the source key. S3 may answer
/// 200 OK with an `<Error>` document, so the body is checked before calling it done.
async fn copy_object(
    http: &reqwest::Client,
    bucket: &rusty_s3::Bucket,
    credentials: &rusty_s3::Credentials,
    src_key: &str,
    dst_key: &str,
) -> Result<(), VolumeStoreError> {
    let source = format!(
        "/{}/{}",
        bucket.name(),
        percent_encoding::utf8_percent_encode(src_key, COPY_SOURCE_SAFE)
    );
    let mut action = bucket.put_object(Some(credentials), dst_key);
    action
        .headers_mut()
        .insert("x-amz-copy-source", source.clone());
    let url = action.sign(PRESIGN_TTL);
    let request = http
        .put(url)
        .header("x-amz-copy-source", source)
        .header("content-length", "0")
        .body(Vec::<u8>::new());
    let response = send_s3(request).await?;
    let body = response
        .text()
        .await
        .map_err(|_| VolumeStoreError::Malformed)?;
    let lower = body.to_ascii_lowercase();
    // S3 may answer 200 OK with an `<Error>` document (possibly with attributes or a
    // namespace prefix). Require the success document instead of trusting the status.
    if lower.contains("<error") || !body.contains("<CopyObjectResult") {
        return Err(VolumeStoreError::Malformed);
    }
    Ok(())
}

async fn delete_object(
    http: &reqwest::Client,
    bucket: &rusty_s3::Bucket,
    credentials: &rusty_s3::Credentials,
    key: &str,
) -> Result<(), VolumeStoreError> {
    let action = bucket.delete_object(Some(credentials), key);
    let url = action.sign(PRESIGN_TTL);
    send_s3(http.delete(url)).await.map(|_| ())
}

/// Best-effort cleanup of a destination this move created when the copy or the source delete
/// did not complete. Checks the key first so it never removes a pre-existing destination.
async fn remove_orphan_destination(
    http: &reqwest::Client,
    bucket: &rusty_s3::Bucket,
    credentials: &rusty_s3::Credentials,
    volume: &str,
    key: &str,
) {
    match object_exists(http, bucket, credentials, key).await {
        Ok(true) => {
            if let Err(e) = delete_object(http, bucket, credentials, key).await {
                tracing::warn!(
                    volume = %volume,
                    key = %key,
                    error = ?e,
                    "a failed move cleanup left an orphan destination copy"
                );
            }
        }
        Ok(false) => {}
        Err(e) => tracing::warn!(
            volume = %volume,
            key = %key,
            error = ?e,
            "a failed move cleanup could not check the destination"
        ),
    }
}

fn partial_error(moved: usize, total: usize, failed: &str, replaced: Option<&str>) -> String {
    match replaced {
        Some(to) => format!(
            "the move stopped after {moved} of {total} objects; {failed} did not move and the existing {to} was replaced"
        ),
        None => format!("the move stopped after {moved} of {total} objects; {failed} did not move"),
    }
}

fn move_partial(moved: usize, failed: &str, error: impl Into<String>) -> Response {
    (
        StatusCode::BAD_GATEWAY,
        Json(MovePartialResponse {
            error: error.into(),
            code: "move_partial".to_string(),
            moved: Some(moved),
            failed: Some(failed.to_string()),
        }),
    )
        .into_response()
}

/// `POST /api/volumes/{name}/move`
#[utoipa::path(
    post,
    operation_id = "volume_files_move",
    path = "/api/volumes/{name}/move",
    tag = "public",
    params(
        ("name" = String, Path, description = "Volume name"),
    ),
    request_body = MoveRequest,
    description = "Rename or move one file, or one folder recursively, inside a volume (stardelt/stardelt#4144). `from` and `to` must both be files or both end with `/` for folders. Paths are relative to the volume and follow the same hygiene rules as every other file route. A folder move is capped at 200 objects (400 `too_many_objects`) and cannot move into itself or into a parent folder. Without overwrite an existing destination answers 409 `file_exists` before anything is copied. A move that fails partway answers 502 with `{error, code: \"move_partial\", moved: <objects already moved>, failed: <source path that failed>}` and audits how many objects moved; other store failures answer 502 with `{error, code}`. Audited as a move with person, volume, from, to and count.",
    responses(
        (status = 200, description = "The moved objects", body = MoveResponse),
        (status = 400, description = "Bad path, kind mismatch, target inside or above the source, or too many objects (too_many_objects)", body = crate::openapi::ErrorResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 403, description = "No grant or missing verb", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such volume or file", body = crate::openapi::ErrorResponse),
        (status = 409, description = "Destination exists, or external storage connection unavailable", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The volume store or cluster did not answer, or a move stopped partway (move_partial)", body = MovePartialResponse),
        (status = 503, description = "Volume storage or cluster not configured, or external credentials not available", body = crate::openapi::ErrorResponse),
    )
)]
#[allow(clippy::result_large_err)]
pub(crate) async fn move_objects(
    State(state): State<Arc<AppState>>,
    principal: Option<Extension<Principal>>,
    Path(name): Path<String>,
    Json(body): Json<MoveRequest>,
) -> Response {
    let identity = crate::auth::caller_identity(&state.dev_user, principal.as_ref().map(|e| &e.0));

    let from_is_folder = body.from.ends_with('/');
    let to_is_folder = body.to.ends_with('/');
    if from_is_folder != to_is_folder {
        return refuse(
            StatusCode::BAD_REQUEST,
            "bad_path",
            "from and to must both be files or both be folders",
        );
    }
    let from = match clean_path(&body.from, from_is_folder) {
        Ok(p) => p,
        Err(msg) => return refuse(StatusCode::BAD_REQUEST, "bad_path", msg),
    };
    let to = match clean_path(&body.to, to_is_folder) {
        Ok(p) => p,
        Err(msg) => return refuse(StatusCode::BAD_REQUEST, "bad_path", msg),
    };
    if from.is_empty() || to.is_empty() {
        return refuse(
            StatusCode::BAD_REQUEST,
            "bad_path",
            "the volume root cannot be moved",
        );
    }
    if from == to {
        return refuse(
            StatusCode::BAD_REQUEST,
            "bad_path",
            "from and to are the same path",
        );
    }
    if from_is_folder && to.starts_with(&from) {
        return refuse(
            StatusCode::BAD_REQUEST,
            "bad_path",
            "a folder cannot be moved into itself",
        );
    }
    if from_is_folder && from.starts_with(&to) {
        return refuse(
            StatusCode::BAD_REQUEST,
            "bad_path",
            "a folder cannot be moved into a parent folder",
        );
    }

    let target = match authorize(&state, &identity, &name, "write").await {
        Ok(t) => t,
        Err(resp) => return resp,
    };
    let (http, bucket, credentials) = match resolve_s3(&state, &target) {
        Ok(resolved) => resolved,
        Err(resp) => return resp,
    };

    if !from_is_folder {
        let src_key = format!("{}{}", target.prefix, from);
        let dst_key = format!("{}{}", target.prefix, to);
        match object_exists(http, bucket, credentials, &src_key).await {
            Ok(true) => {}
            Ok(false) => {
                return refuse(
                    StatusCode::NOT_FOUND,
                    "file_not_found",
                    format!("no file {from} in volume {}", target.name),
                );
            }
            Err(_) => return store_unavailable(),
        }
        let dst_existed = match object_exists(http, bucket, credentials, &dst_key).await {
            Ok(true) => {
                if !body.overwrite {
                    return refuse(
                        StatusCode::CONFLICT,
                        "file_exists",
                        format!(
                            "volume {} already has {to}; retry with overwrite to replace it",
                            target.name
                        ),
                    );
                }
                true
            }
            Ok(false) => false,
            Err(_) => return store_unavailable(),
        };
        if copy_object(http, bucket, credentials, &src_key, &dst_key)
            .await
            .is_err()
        {
            if !dst_existed {
                remove_orphan_destination(http, bucket, credentials, &target.name, &dst_key).await;
            }
            crate::audit::volume_file_move_event(&identity, &target.name, &from, &to, 0);
            return move_partial(0, &from, partial_error(0, 1, &from, None));
        }
        if delete_object(http, bucket, credentials, &src_key)
            .await
            .is_err()
        {
            // Roll back only a destination this move created; an overwritten destination
            // cannot be restored and must not be deleted.
            if !dst_existed {
                remove_orphan_destination(http, bucket, credentials, &target.name, &dst_key).await;
            }
            crate::audit::volume_file_move_event(&identity, &target.name, &from, &to, 0);
            let replaced = dst_existed.then_some(to.as_str());
            return move_partial(0, &from, partial_error(0, 1, &from, replaced));
        }
        crate::audit::volume_file_move_event(&identity, &target.name, &from, &to, 1);
        let pair = MovedObject {
            from: from.clone(),
            to: to.clone(),
        };
        return (
            StatusCode::OK,
            Json(MoveResponse {
                from,
                to,
                moved: vec![pair],
            }),
        )
            .into_response();
    }

    // Folder move: list every object below the source folder, with no delimiter.
    let full_from = format!("{}{}", target.prefix, from);
    let mut list_action = bucket.list_objects_v2(Some(credentials));
    list_action.with_prefix(full_from.clone());
    list_action.with_max_keys(MAX_MOVE_OBJECTS + 1);
    let list_url = list_action.sign(PRESIGN_TTL);
    let list_response = match send_s3(http.get(list_url)).await {
        Ok(r) => r,
        Err(_) => return store_unavailable(),
    };
    let list_body = match list_response.text().await {
        Ok(b) => b,
        Err(_) => return store_unavailable(),
    };
    let page = match rusty_s3::actions::ListObjectsV2::parse_response(&list_body) {
        Ok(p) => p,
        Err(_) => return store_unavailable(),
    };
    let truncated = page
        .next_continuation_token
        .as_deref()
        .is_some_and(|token| !token.is_empty());
    if page.contents.len() > MAX_MOVE_OBJECTS || truncated {
        return refuse(
            StatusCode::BAD_REQUEST,
            "too_many_objects",
            format!(
                "a folder move may touch at most {MAX_MOVE_OBJECTS} objects; split the move into smaller ones"
            ),
        );
    }

    let mut pairs: Vec<MovedObject> = Vec::with_capacity(page.contents.len());
    for obj in page.contents {
        let key = obj.key;
        if key.ends_with('/') || !key.starts_with(&full_from) {
            continue;
        }
        let rel = &key[full_from.len()..];
        if let Err(msg) = clean_path(rel, false) {
            return refuse(
                StatusCode::BAD_REQUEST,
                "bad_path",
                format!("the folder holds a path that cannot be moved ({rel}): {msg}"),
            );
        }
        let dst_rel = format!("{to}{rel}");
        if let Err(msg) = clean_path(&dst_rel, false) {
            return refuse(StatusCode::BAD_REQUEST, "bad_path", msg);
        }
        pairs.push(MovedObject {
            from: format!("{from}{rel}"),
            to: dst_rel,
        });
    }
    if pairs.is_empty() {
        return refuse(
            StatusCode::NOT_FOUND,
            "file_not_found",
            format!("no folder {from} in volume {}", target.name),
        );
    }

    let mut dst_existed: Vec<bool> = Vec::with_capacity(pairs.len());
    for pair in &pairs {
        let dst_key = format!("{}{}", target.prefix, pair.to);
        match object_exists(http, bucket, credentials, &dst_key).await {
            Ok(true) => {
                if !body.overwrite {
                    return refuse(
                        StatusCode::CONFLICT,
                        "file_exists",
                        format!(
                            "volume {} already has {}; retry with overwrite to replace it",
                            target.name, pair.to
                        ),
                    );
                }
                dst_existed.push(true);
            }
            Ok(false) => dst_existed.push(false),
            Err(_) => return store_unavailable(),
        }
    }

    let total = pairs.len();
    let mut moved: Vec<MovedObject> = Vec::with_capacity(total);
    for (index, pair) in pairs.iter().enumerate() {
        let src_key = format!("{}{}", target.prefix, pair.from);
        let dst_key = format!("{}{}", target.prefix, pair.to);
        let existed = dst_existed[index];
        let copied = copy_object(http, bucket, credentials, &src_key, &dst_key).await;
        let (done, replaced) = match copied {
            Ok(()) => match delete_object(http, bucket, credentials, &src_key).await {
                Ok(()) => (true, None),
                Err(_) => {
                    if !existed {
                        remove_orphan_destination(
                            http,
                            bucket,
                            credentials,
                            &target.name,
                            &dst_key,
                        )
                        .await;
                        (false, None)
                    } else {
                        (false, Some(pair.to.as_str()))
                    }
                }
            },
            Err(_) => {
                if !existed {
                    remove_orphan_destination(http, bucket, credentials, &target.name, &dst_key)
                        .await;
                }
                (false, None)
            }
        };
        if !done {
            let moved_count = moved.len();
            crate::audit::volume_file_move_event(&identity, &target.name, &from, &to, moved_count);
            return move_partial(
                moved_count,
                &pair.from,
                partial_error(moved_count, total, &pair.from, replaced),
            );
        }
        moved.push(pair.clone());
    }

    crate::audit::volume_file_move_event(&identity, &target.name, &from, &to, moved.len());
    (StatusCode::OK, Json(MoveResponse { from, to, moved })).into_response()
}
