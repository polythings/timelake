//! `timelake-catalog`: an optional [Iceberg REST catalog](https://iceberg.apache.org/rest-catalog-spec/)
//! for Timelake warehouses, so that other engines find and load the tables in place (spec 32).
//!
//! It is stateless. The bucket holds everything: the catalog serves the layout that Timelake's tables
//! have anyway (spec 3), next to writers that don't know about it.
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

mod catalog;
mod error;
mod rest;
mod service;

pub use catalog::Catalog;
pub use error::{Error, Result};
pub use rest::router;
pub use service::{Access, Token, serve};
pub use timelake_service::Limits;
