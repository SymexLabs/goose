//! Agent runs owned by the server instead of a client connection: commands come in as POST
//! requests, and everything a session does goes out through one replayable event buffer.

mod buffer;
mod hub;
pub mod protocol;
mod routes;

pub use hub::DaemonHub;
pub use routes::routes;
