//! `timelake-catalog`: an optional [Iceberg REST catalog](https://iceberg.apache.org/rest-catalog-spec/)
//! for Timelake warehouses, so that other engines find and load the tables in place (spec 32).
//!
//! It is stateless. The bucket holds everything: the catalog serves the layout that Timelake's tables
//! have anyway (spec 3), and commits with the same conditional write as Timelake's writers (spec 2), which needn't know
//! about it.
//!
//! ```no_run
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! use timelake::Lake;
//! use timelake_catalog::{Catalog, router};
//!
//! let catalog = Catalog::new(Lake::open("s3://bucket/warehouse", Default::default())?);
//! let app = router(catalog); // an axum::Router: serve it, or call it in-process as a tower service
//! # Ok(()) }
//! ```
//!
//! [`serve`] serves it over HTTP with a token and limits, and the program `timelake-catalog` does that from the command
//! line.

#![warn(missing_docs)]

mod append;
mod catalog;
mod commit;
mod create;
mod error;
mod filter;
mod guard;
mod namespace;
mod plan;
mod rest;
mod service;

pub use catalog::{Catalog, RebasedAppends};
pub use commit::Commit;
pub use create::NewTable;
pub use error::{Error, Result};
pub use namespace::Properties;
pub use plan::{Scan, ScannedFile};
pub use rest::router;
pub use service::{Access, Token, serve};
pub use timelake_service::Limits;
