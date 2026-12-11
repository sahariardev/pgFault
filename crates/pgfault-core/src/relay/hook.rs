use crate::relay::capture::CapturedQuery;
use crate::relay::classification::{Direction, MessageInfo, Phase};
use crate::relay::degrade::BodyAccess;
use crate::relay::reader::Frame;
use crate::relay::state::{CopyMode, TxnStatus};
use crate::relay::{Mode, RelayError};
use std::time::Duration;

pub(crate) struct FrameContext<'a> {
    pub(crate) direction: Direction,
    pub(crate) info: MessageInfo,
    pub(crate) mode: Mode,
    pub(crate) phase: Phase,
    pub(crate) txn: TxnStatus,
    pub(crate) copy: CopyMode,
    pub(crate) pending: u32,
    pub(crate) body_access: BodyAccess,
    pub(crate) last_query: Option<&'a CapturedQuery>,
}

#[derive(Default)]
pub(crate) struct ChaosAction {
    /// Sleep before forwarding.
    pub(crate) delay: Option<Duration>,
    /// Forward the original frame to its destination.
    pub(crate) forward: bool,
    /// Number of times to forward the original (1 = once, 2 = duplicate once).
    pub(crate) copies: u8,
    /// Write only this many body bytes (raw-mode truncation).
    pub(crate) truncate_to: Option<usize>,
    /// Replacement frames written in the original direction.
    pub(crate) to_target: Vec<Frame>,
    /// Synthesized backend messages written to the client (frontend).
    pub(crate) to_client: Vec<Frame>,
    /// Close the session after the writes above.
    pub(crate) terminate: bool,
}

#[allow(dead_code)]
pub(crate) enum HookDecision {
    Pass,
    Forward {
        delay: Option<Duration>,
    },
    Emit {
        frames: Vec<Frame>,
    },
    SuppressResponse,
    Drop,
    Terminate,
    /// A compound chaos action (delay + forward + synthesize + truncate +
    /// terminate) that the plain variants cannot express.
    Chaos(ChaosAction),
}

pub(crate) trait RelayHooks: Send {
    fn on_frame(
        &mut self,
        ctx: &FrameContext<'_>,
        frame: &Frame,
    ) -> Result<HookDecision, RelayError>;
}

pub(crate) struct NoopHooks;

impl RelayHooks for NoopHooks {
    fn on_frame(
        &mut self,
        _ctx: &FrameContext<'_>,
        _frame: &Frame,
    ) -> Result<HookDecision, RelayError> {
        Ok(HookDecision::Pass)
    }
}
