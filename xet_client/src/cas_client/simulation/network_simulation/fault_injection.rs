//! Per-request TCP fault injection for [`super::NetworkSimulationProxy`].
//!
//! Rules match a substring of an HTTP/1.1 request line (e.g. `"GET /v1/fetch_term"`). The proxy detects request
//! boundaries without parsing HTTP: the client is HTTP/1.1 without pipelining, so client bytes that follow server bytes
//! on a connection start a new request. The request line is read from the first read of that request.

use std::sync::{Arc, Mutex};

/// What the proxy does to a request matched by a [`FaultRule`]. Byte counts include HTTP headers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FaultAction {
    /// Reset the connection (RST) when the request arrives, before forwarding any of it.
    ResetOnRequest,
    /// Forward this many response bytes, then reset the connection.
    ResetAfterResponseBytes(u64),
    /// Forward this many response bytes, then close the connection cleanly (FIN), truncating the response.
    CloseAfterResponseBytes(u64),
    /// Forward this many response bytes, then forward nothing more while keeping the connection open.
    StallAfterResponseBytes(u64),
    /// Forward this many request bytes upstream, then reset the connection.
    ResetAfterRequestBytes(u64),
}

impl FaultAction {
    fn response_byte_limit(self) -> Option<u64> {
        match self {
            FaultAction::ResetAfterResponseBytes(n)
            | FaultAction::CloseAfterResponseBytes(n)
            | FaultAction::StallAfterResponseBytes(n) => Some(n),
            FaultAction::ResetOnRequest | FaultAction::ResetAfterRequestBytes(_) => None,
        }
    }
}

/// A fault applied to requests whose request line contains `request_line_contains`, for at most `times` requests.
#[derive(Clone, Debug)]
pub struct FaultRule {
    request_line_contains: String,
    action: FaultAction,
    times: usize,
}

impl FaultRule {
    /// A rule that fires once.
    pub fn new(request_line_contains: impl Into<String>, action: FaultAction) -> Self {
        Self {
            request_line_contains: request_line_contains.into(),
            action,
            times: 1,
        }
    }

    /// Fire on up to `times` matching requests.
    pub fn with_times(mut self, times: usize) -> Self {
        self.times = times;
        self
    }
}

/// Identifies a rule added to a [`FaultInjector`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FaultRuleId(usize);

struct RuleState {
    rule: FaultRule,
    fired: usize,
}

/// Shared fault rules for a proxy. Cloning shares the rules. Rules are checked in insertion order; the first rule that
/// matches and has not fired `times` times applies.
#[derive(Clone, Default)]
pub struct FaultInjector {
    rules: Arc<Mutex<Vec<RuleState>>>,
}

impl FaultInjector {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_rule(&self, rule: FaultRule) -> FaultRuleId {
        let mut rules = self.rules.lock().expect("fault rules lock poisoned");
        rules.push(RuleState { rule, fired: 0 });
        FaultRuleId(rules.len() - 1)
    }

    /// Number of requests the rule has been applied to.
    pub fn fired_count(&self, id: FaultRuleId) -> usize {
        self.rules.lock().expect("fault rules lock poisoned")[id.0].fired
    }

    /// Returns the action for a new request with this request line, counting it against the matched rule.
    pub(super) fn match_request(&self, request_line: &str) -> Option<FaultAction> {
        let mut rules = self.rules.lock().expect("fault rules lock poisoned");
        let state = rules
            .iter_mut()
            .find(|s| s.fired < s.rule.times && request_line.contains(&s.rule.request_line_contains))?;
        state.fired += 1;
        tracing::debug!(request_line, action = ?state.rule.action, "injecting network fault");
        Some(state.rule.action)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_match_request_respects_order_and_times() {
        let injector = FaultInjector::new();
        let first = injector.add_rule(FaultRule::new("GET /a", FaultAction::ResetOnRequest).with_times(2));
        let second = injector.add_rule(FaultRule::new("GET /", FaultAction::CloseAfterResponseBytes(5)));

        assert_eq!(injector.match_request("GET /a HTTP/1.1"), Some(FaultAction::ResetOnRequest));
        assert_eq!(injector.match_request("GET /a HTTP/1.1"), Some(FaultAction::ResetOnRequest));
        assert_eq!(injector.match_request("GET /a HTTP/1.1"), Some(FaultAction::CloseAfterResponseBytes(5)));
        assert_eq!(injector.match_request("GET /a HTTP/1.1"), None);
        assert_eq!(injector.match_request("POST /a HTTP/1.1"), None);

        assert_eq!(injector.fired_count(first), 2);
        assert_eq!(injector.fired_count(second), 1);
    }

    #[test]
    fn test_clones_share_rules() {
        let injector = FaultInjector::new();
        let id = injector.add_rule(FaultRule::new("GET /a", FaultAction::ResetOnRequest));
        let clone = injector.clone();

        assert_eq!(clone.match_request("GET /a HTTP/1.1"), Some(FaultAction::ResetOnRequest));
        assert_eq!(injector.fired_count(id), 1);
    }
}
