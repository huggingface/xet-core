//! Network simulation: bandwidth-limit proxy with configurable bandwidth, latency, and drop, plus per-request fault
//! injection.
//!
//! The proxy (bandwidth_limit_router) sits between clients and LocalTestServer.
//! Profiles are constructed only via NetworkProfileBuilder, which returns a NetworkProfileProvider.

mod bandwidth_limit_router;
mod fault_injection;
mod http_framing;
mod network_profile;

pub use bandwidth_limit_router::NetworkSimulationProxy;
pub use fault_injection::{FaultAction, FaultInjector, FaultRule, FaultRuleId};
pub use network_profile::{NetworkConfig, NetworkProfile, NetworkProfileOptions};
