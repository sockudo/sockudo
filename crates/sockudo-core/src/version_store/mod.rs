pub mod append_storage;
mod leased;
mod memory;
mod patch;
mod store;
mod types;

pub use leased::LeasedVersionStore;
pub use memory::MemoryVersionStore;
pub use patch::MessagePatches;
pub use store::{NoopVersionStore, VersionStore};
pub use types::*;

#[cfg(test)]
mod tests;
