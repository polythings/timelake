//! The [Iceberg REST catalog API](https://iceberg.apache.org/rest-catalog-spec/) over a
//! [`Catalog`]: which paths there are, and what they answer.

pub(crate) mod answer;
mod types;

use axum::Json;
use axum::Router;
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use timelake::{Lake, TableName};

use self::answer::{Answer, Failure, NoContent, Read, has_tag, json, not_modified};
use self::types::{
    CommitTable, CommitTransaction, Config, ConfigQuery, CreateNamespace, CreateTable, DropQuery, ErrorBody,
    ListNamespaces, ListTables, LoadQuery, LoadTable, Namespace, NamespaceProperties, NamespacesQuery, PlanScan,
    Planned, table_name,
};
use crate::catalog::Catalog;
use crate::error::Error;

/// What a client is told that it can call (`GET /v1/config`): the rest of the API isn't there, and a client that reads
/// this won't try it.
const ENDPOINTS: [&str; 13] = [
    "GET /v1/{prefix}/namespaces",
    "POST /v1/{prefix}/namespaces",
    "GET /v1/{prefix}/namespaces/{namespace}",
    "HEAD /v1/{prefix}/namespaces/{namespace}",
    "DELETE /v1/{prefix}/namespaces/{namespace}",
    "GET /v1/{prefix}/namespaces/{namespace}/tables",
    "POST /v1/{prefix}/namespaces/{namespace}/tables",
    "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan",
    "POST /v1/{prefix}/transactions/commit",
];

/// The header by which a client says that its appends can go on top of commits that came before them (`true`), or that they
/// can't. It isn't part of the Iceberg REST API.
const REBASE_APPENDS: &str = "timelake-rebase-appends";

/// The most that a request can hold. A commit has no rows, and grows with a table's columns and with the snapshots that it
/// expires.
pub(crate) const MAX_REQUEST_BYTES: usize = 8 << 20;

/// The REST API of `catalog`, to serve over HTTP or to call in-process as a [`tower::Service`]. It
/// doesn't ask who a client is, as [`serve`](crate::serve) does: whoever reaches it can read and change every
/// table of the warehouse.
///
/// [`tower::Service`]: https://docs.rs/tower/latest/tower/trait.Service.html
pub fn router(catalog: Catalog) -> Router {
    Router::new()
        .route("/v1/config", get(config))
        .route("/v1/namespaces", get(list_namespaces).post(create_namespace))
        .route("/v1/namespaces/{namespace}", get(load_namespace).head(namespace_exists).delete(drop_namespace))
        .route("/v1/namespaces/{namespace}/tables", get(list_tables).post(create_table))
        .route(
            "/v1/namespaces/{namespace}/tables/{table}",
            get(load_table).head(table_exists).post(commit).delete(drop_table),
        )
        .route("/v1/namespaces/{namespace}/tables/{table}/plan", post(plan))
        .route("/v1/transactions/commit", post(commit_transaction))
        .layer(DefaultBodyLimit::max(MAX_REQUEST_BYTES))
        .fallback(unsupported)
        .method_not_allowed_fallback(unsupported)
        .with_state(catalog)
}

async fn config(State(catalog): State<Catalog>, Read(Query(query)): Read<Query<ConfigQuery>>) -> Answer<Config> {
    if let Some(warehouse) = query.warehouse.filter(|given| !given.is_empty() && !serves(catalog.lake(), given)) {
        return Err(Error::BadRequest(format!(
            "This catalog has one warehouse, {}, not {warehouse}. Leave the warehouse out, or give that",
            catalog.lake().location()
        ))
        .into());
    }
    json(Config::with(&ENDPOINTS))
}

/// Whether `warehouse` means the catalog's: its location, or the last part of it.
fn serves(lake: &Lake, warehouse: &str) -> bool {
    let (given, location) = (warehouse.trim_end_matches('/'), lake.location());
    given == location || location.rsplit('/').next() == Some(given)
}

async fn list_namespaces(
    State(catalog): State<Catalog>,
    Read(Query(query)): Read<Query<NamespacesQuery>>,
) -> Answer<ListNamespaces> {
    let namespaces = match query.parent.filter(|parent| !parent.is_empty()) {
        None => catalog.namespaces().await?,
        // Namespaces have one level, so there are none in one.
        Some(parent) => catalog.namespace(&parent).await.map(|_| vec![])?,
    };
    json(ListNamespaces::of(namespaces))
}

async fn load_namespace(
    State(catalog): State<Catalog>,
    Read(Path(namespace)): Read<Path<String>>,
) -> Answer<NamespaceProperties> {
    let properties = catalog.namespace(&namespace).await?;
    json(NamespaceProperties { namespace: Namespace::of(namespace), properties })
}

async fn create_namespace(
    State(catalog): State<Catalog>,
    Read(Json(new)): Read<Json<CreateNamespace>>,
) -> Answer<NamespaceProperties> {
    catalog.create_namespace(&new.namespace.path(), new.properties.clone()).await?;
    json(NamespaceProperties { namespace: new.namespace, properties: new.properties })
}

async fn drop_namespace(State(catalog): State<Catalog>, Read(Path(namespace)): Read<Path<String>>) -> NoContent {
    catalog.drop_namespace(&namespace).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn namespace_exists(State(catalog): State<Catalog>, Read(Path(namespace)): Read<Path<String>>) -> NoContent {
    catalog.namespace(&namespace).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_tables(State(catalog): State<Catalog>, Read(Path(namespace)): Read<Path<String>>) -> Answer<ListTables> {
    json(ListTables::of(&catalog.tables(&namespace).await?))
}

async fn create_table(
    State(catalog): State<Catalog>,
    Read(Path(namespace)): Read<Path<String>>,
    Read(Json(new)): Read<Json<CreateTable>>,
) -> Result<LoadTable, Failure> {
    let (name, new, stage) = new.in_namespace(&namespace)?;
    Ok(if stage {
        LoadTable::staged(&catalog.stage_table(&name, new).await?)?
    } else {
        LoadTable::of(&catalog.create_table(&name, new).await?, LoadQuery::default())?
    })
}

/// The table that a path names.
type InPath = Read<Path<(String, String)>>;

fn in_path(Read(Path((namespace, table))): InPath) -> Result<TableName, Error> {
    table_name(&namespace, &table)
}

async fn load_table(
    State(catalog): State<Catalog>,
    path: InPath,
    Read(Query(query)): Read<Query<LoadQuery>>,
    headers: HeaderMap,
) -> Result<Response, Failure> {
    let table = catalog.table(&in_path(path)?).await?;
    let tag = query.tag(&table);
    Ok(if has_tag(&headers, &tag) { not_modified(&tag) } else { LoadTable::of(&table, query)?.into_response() })
}

async fn table_exists(State(catalog): State<Catalog>, path: InPath) -> NoContent {
    catalog.table(&in_path(path)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn drop_table(
    State(catalog): State<Catalog>,
    path: InPath,
    Read(Query(query)): Read<Query<DropQuery>>,
) -> NoContent {
    catalog.drop_table(&in_path(path)?, query.purge_requested).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// What a client says in [`REBASE_APPENDS`].
fn rebase(headers: &HeaderMap) -> Result<Option<bool>, Error> {
    let Some(said) = headers.get(REBASE_APPENDS) else { return Ok(None) };
    match said.as_bytes() {
        said if said.eq_ignore_ascii_case(b"true") => Ok(Some(true)),
        said if said.eq_ignore_ascii_case(b"false") => Ok(Some(false)),
        _ => Err(Error::BadRequest(format!("the header {REBASE_APPENDS} is true or false"))),
    }
}

async fn commit(
    State(catalog): State<Catalog>,
    path: InPath,
    headers: HeaderMap,
    Read(Json(change)): Read<Json<CommitTable>>,
) -> Result<LoadTable, Failure> {
    let name = in_path(path)?;
    Ok(LoadTable::of(&catalog.commit(&name, change.commit(rebase(&headers)?)).await?, LoadQuery::default())?)
}

async fn plan(
    State(catalog): State<Catalog>,
    path: InPath,
    Read(Json(scan)): Read<Json<PlanScan>>,
) -> Result<Response, Failure> {
    let name = in_path(path)?;
    let scan = scan.scan()?;
    let files = catalog.plan(&name, &scan).await?;
    Ok(Json(Planned::of(&files, &scan)).into_response())
}

async fn commit_transaction(
    State(catalog): State<Catalog>,
    headers: HeaderMap,
    Read(Json(transaction)): Read<Json<CommitTransaction>>,
) -> NoContent {
    let Ok([change]) = <[CommitTable; 1]>::try_from(transaction.table_changes) else {
        let why = "a transaction can change one table here: every table has its own current version in the bucket, and \
                   there is no step that changes two at once";
        return Err(Error::Unsupported(why.into()).into());
    };
    let name = change.name()?;
    catalog.commit(&name, change.commit(rebase(&headers)?)).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Every other endpoint, whether the API has it or not.
async fn unsupported(method: Method, uri: Uri) -> NoContent {
    Err(ErrorBody::unsupported(&method, uri.path()).into())
}
