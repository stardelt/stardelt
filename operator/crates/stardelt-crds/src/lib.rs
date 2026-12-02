//! The stardelt operator's typed custom resources (#1628), in one crate the operator and
//! Nova share, so a renamed field is a compile error on both sides.
pub mod agent_pod;
pub mod condition;
pub mod deploy_stage;
pub mod pipeline;
pub mod sql_warehouse;
