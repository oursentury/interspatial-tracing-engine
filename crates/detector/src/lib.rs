pub mod depth;
pub mod flow;
pub mod rules;
pub mod types;

pub use rules::Detector;
pub use types::{
    BookMetrics, CandidateEvent, DetectorConfig, Direction, FlowMetrics, MarketSnapshot, TapeTrade,
};
