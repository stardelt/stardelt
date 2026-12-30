//! The stardelt operator's typed custom resources (#1628), in one crate the operator and
//! Nova share, so a renamed field is a compile error on both sides.
pub mod agent_pod;
pub mod catalog;
pub mod condition;
pub mod connection;
pub mod connection_key_ref;
pub mod deploy_stage;
pub mod model_endpoint;
pub mod pipeline;

pub use pipeline::{IngestFormat, IngestMode, PipelineIngestFiles, SchemaEvolution};
pub mod recipient;
pub mod service_principal;
pub mod share;
pub mod spark_cluster;
pub mod sql_warehouse;
pub mod stream_app;
pub mod volume;
