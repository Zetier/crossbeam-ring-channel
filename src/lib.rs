//! Ring-buffer channels built alongside `crossbeam-channel`, plus a `Select` wrapper
//! that can mix ring receivers with standard crossbeam-channel operations.
//!
//! ```rust
//! use crossbeam_ring_channel::{ring_bounded, select};
//!
//! let (tx, rx) = ring_bounded(2);
//! tx.send(1).unwrap();
//!
//! select! {
//!     recv(rx) -> msg => {
//!         assert_eq!(msg.unwrap(), 1);
//!     },
//! }
//! ```
//!
mod channel;
pub use channel::{RingReceiver, RingSender, ring_bounded};

mod select;
#[doc(hidden)]
pub use select::SelectRecvAdapter;
pub use select::{Select, SelectRecv, SelectSend, SelectedOperation, SelectedRecv, SelectedSend};
