//! What Timelake's services (`timelake-ingest`, `timelake-catalog`) have in common: serving HTTP to clients that may be
//! broken or unfriendly ([`serve`]), checking a bearer token ([`has_token`]), and the signals that ask a process to stop
//! ([`Signals`]).

#![warn(missing_docs)]

mod server;
mod signals;
mod token;

pub use server::{Limits, serve};
pub use signals::Signals;
pub use token::has_token;
