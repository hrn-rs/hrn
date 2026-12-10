//! Thin binary-side shell around [`hrn_mux`]: detached daemon bootstrap (`hrn mux`),
//! fullscreen TUI client, fast native statusline renderer, and concrete [`hrn_mux::MuxHost`].

pub(crate) mod bootstrap;
pub(crate) mod host;
pub(crate) mod statusline;
pub(crate) mod tui_client;
