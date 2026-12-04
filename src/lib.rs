//! Lua 5.5 embedded in Claviron.
//!
//! Every script runs the way PHP runs one: a fresh sandboxed state, the
//! registered extensions installed into it, the script driven to its end as a
//! future on Tokio, and the state dropped. Nothing a script keeps outlives it;
//! what must be shared goes through Orbit. See `ARCHITECTURE.md`.

#[cfg(feature = "app")]
pub mod app;
#[cfg(feature = "backend")]
pub mod backend;
#[cfg(feature = "server")]
pub mod config;
#[cfg(any(feature = "postgres", feature = "mysql", feature = "sqlite"))]
pub mod db;
#[cfg(feature = "edge")]
pub mod edge;
mod engine;
#[cfg(feature = "orbit")]
pub mod events;
mod execution;
#[cfg(feature = "fetch")]
pub mod fetch;
#[cfg(feature = "server")]
pub mod host;
#[cfg(feature = "orbit")]
pub mod invoke;
pub mod json;
#[cfg(feature = "log")]
pub mod log;
#[cfg(feature = "orbit")]
pub mod orbit;
mod packages;
#[cfg(feature = "server")]
pub mod process;
pub mod regex;
pub mod router;
#[cfg(feature = "app")]
pub mod serve;
#[cfg(any(feature = "websocket", feature = "webtransport"))]
mod socket;
#[cfg(feature = "orbit")]
pub mod stream;
#[cfg(feature = "tasks")]
pub mod task;
#[cfg(feature = "websocket")]
pub mod websocket;
#[cfg(feature = "webtransport")]
pub mod webtransport;

/// Lua on an instance: the fleet's Orbitals and streams, the applications
/// `lua.yaml` declares with their events and invocations, the search path and
/// `lua:` tasks. With `edge`, the `lua:` route directive goes on the Edge, and
/// with `webtransport` its native session endpoints; an instance without an
/// Edge refuses the feature.
#[cfg(all(feature = "app", feature = "orbit"))]
pub struct Lua;

#[cfg(all(feature = "app", feature = "orbit"))]
impl claviron::Feature for Lua {
    fn define(
        lua: &mut claviron::Definition<'_>
    ) -> claviron::registry::Result<()> {
        let state = lua.undeclared();
        register_fleet(state)?;
        let service = serve::LuaApplications::new();
        let controller = service.controller(state);
        lua.application_runtime(controller)?.component(service)?;
        register_support(state)?;
        #[cfg(feature = "edge")]
        lua.route_directive(backend::register)?;
        #[cfg(all(feature = "edge", feature = "webtransport"))]
        lua.routable(std::sync::Arc::new(edge::Sessions))?;
        Ok(())
    }
}

/// Register what a host's Lua needs, in order, each from its own module:
/// the fleet's Orbitals and streams, the applications `lua.yaml` declares, the
/// application events, the invocations, the search path and `lua:` tasks.
/// With `edge`, also install the site's `lua:` route factory on Edge.
/// Native session bindings are installed when `webtransport` is enabled.
/// [`Lua`] is the same registration as a feature type.
#[cfg(all(feature = "app", feature = "orbit"))]
pub fn register(
    state: &claviron_runtime::AppState
) -> claviron_runtime::registry::Result<()> {
    register_fleet(state)?;
    serve::register(state)?;
    register_support(state)?;
    #[cfg(feature = "edge")]
    if state
        .registry_ref()
        .resolve::<claviron_edge::HostAppRegistry>()
        .is_some()
    {
        edge::register(state)?;
    }
    Ok(())
}

#[cfg(all(feature = "app", feature = "orbit"))]
fn register_fleet(
    state: &claviron_runtime::AppState
) -> claviron_runtime::registry::Result<()> {
    claviron_orbit::register_orbitals(state)?;
    claviron_orbit::register_streams(state)
}

#[cfg(all(feature = "app", feature = "orbit"))]
fn register_support(
    state: &claviron_runtime::AppState
) -> claviron_runtime::registry::Result<()> {
    events::register(state)?;
    claviron_orbit::register_invoke(state)?;
    config::register(state)?;
    #[cfg(feature = "tasks")]
    task::register(state).map_err(claviron_runtime::registry::Error::msg)?;
    Ok(())
}

pub use engine::{Engine, Error, Extension, Output, Script};
pub use execution::Execution;
pub use json::JsonExtension;
pub use mlua;
pub use regex::RegexExtension;
pub use router::RouterExtension;

#[cfg(test)]
#[path = "../tests/tools.rs"]
mod tools_tests;
