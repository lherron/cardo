//! Neutral host foundation. Execution, journaling, and actor lifecycle arrive
//! in T-08460; this scaffold exposes only bounded service discovery.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostFoundationStatus {
    pub service_boundary: &'static str,
    pub actor_state: &'static str,
    pub serial_dispatch: bool,
    pub implementation: &'static str,
}

pub fn foundation_status() -> HostFoundationStatus {
    HostFoundationStatus {
        service_boundary: "arris-agent-host",
        actor_state: "absent",
        serial_dispatch: true,
        implementation: "not_implemented:T-08460",
    }
}
