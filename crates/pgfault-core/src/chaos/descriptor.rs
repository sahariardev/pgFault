//! Action descriptor registry.
//!
//! The control plane (task 8) and `explain` (task 16) must validate and document
//! every rule kind without hardcoding a list in the API. This table is that
//! list: one entry per action the engine understands, with its parameters and
//! safety class.

#![allow(dead_code)] // task 7 scaffolding: consumed by the control plane in task 8

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ActionDescriptor {
    pub(crate) name: &'static str,
    pub(crate) parameters: &'static [&'static str],
    /// Short, user-facing note about protocol safety.
    pub(crate) safety: &'static str,
}

pub(crate) const ACTION_DESCRIPTORS: &[ActionDescriptor] = &[
    ActionDescriptor {
        name: "delay",
        parameters: &["delay_ms", "jitter_ms"],
        safety: "always safe; message order is preserved",
    },
    ActionDescriptor {
        name: "stall",
        parameters: &["stall_ms"],
        safety: "always safe; applied as a forwarding delay at this layer",
    },
    ActionDescriptor {
        name: "drop",
        parameters: &[],
        safety: "safe mode rewrites a dropped query into an error; raw mode hangs the client",
    },
    ActionDescriptor {
        name: "duplicate",
        parameters: &["times"],
        safety: "safe only for asynchronous frame types (N, A, D)",
    },
    ActionDescriptor {
        name: "replace",
        parameters: &["payload_text", "payload_hex"],
        safety: "body length is bounded; unavailable for streamed bodies",
    },
    ActionDescriptor {
        name: "truncate",
        parameters: &["bytes"],
        safety: "raw mode only; a framing violation by construction",
    },
    ActionDescriptor {
        name: "error_response",
        parameters: &["severity", "sqlstate", "message"],
        safety: "safe when the real response is suppressed and ReadyForQuery follows",
    },
    ActionDescriptor {
        name: "notice",
        parameters: &["severity", "sqlstate", "message"],
        safety: "always safe; notices are asynchronous",
    },
    ActionDescriptor {
        name: "tcp_reset",
        parameters: &[],
        safety: "terminates the session; true RST needs the connection owner",
    },
    ActionDescriptor {
        name: "terminate",
        parameters: &["send_error_first"],
        safety: "closes the session, optionally after an ErrorResponse",
    },
];

#[must_use]
pub(crate) fn descriptor(name: &str) -> Option<&'static ActionDescriptor> {
    ACTION_DESCRIPTORS.iter().find(|entry| entry.name == name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_registered_name_is_unique() {
        for (index, entry) in ACTION_DESCRIPTORS.iter().enumerate() {
            assert!(
                !ACTION_DESCRIPTORS[..index]
                    .iter()
                    .any(|other| other.name == entry.name),
                "duplicate descriptor for {}",
                entry.name
            );
        }
    }

    #[test]
    fn known_actions_are_registered() {
        for name in [
            "delay",
            "stall",
            "drop",
            "duplicate",
            "replace",
            "truncate",
            "error_response",
            "notice",
            "tcp_reset",
            "terminate",
        ] {
            assert!(descriptor(name).is_some(), "{name} is missing");
        }
        assert!(descriptor("nonsense").is_none());
    }
}
