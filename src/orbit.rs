//! The fleet's shared state as Lua modules.
//!
//! `claviron.orbit.orbital` is the first: a shared 64-bit value as a Lua
//! value, the counterpart of PHP's `Claviron\Orbital`.
//!
//! ```lua
//! local progress = claviron.orbital(0)       -- an int: its type is 0's
//! progress:add(1)
//! local same = claviron.orbital.open(progress:id())
//! local now = progress:wait(1)               -- parks until it is not 1
//! ```
//!
//! An Orbital is a handle, not a copy: every read and write goes to the
//! fleet's shared memory. Making one is a declaration: it takes a slot of the
//! fleet's table for as long as the table lives, and nothing gives it back.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use claviron_orbit::atomic::{Kind, Orbital, OrbitalId, Orbitals};
use mlua::{
    Lua, MetaMethod, Table, UserData, UserDataMethods, UserDataRef, Value,
};

use crate::{Execution, Extension};

/// `claviron.orbit.orbital`, over the fleet's Orbitals table.
pub struct OrbitalExtension {
    orbitals: Arc<Orbitals>,
}

impl OrbitalExtension {
    pub fn new(orbitals: Arc<Orbitals>) -> Self {
        Self { orbitals }
    }
}

impl Extension for OrbitalExtension {
    fn name(&self) -> &'static str {
        "claviron.orbit.orbital"
    }

    fn global(&self) -> Option<&'static str> {
        Some("orbital")
    }

    fn module(
        &self,
        lua: &Lua,
        execution: &Arc<Execution>,
    ) -> mlua::Result<Table> {
        let module = lua.create_table()?;
        for kind in ["int", "float", "bool"] {
            let orbitals = Arc::clone(&self.orbitals);
            let execution = Arc::clone(execution);
            module.set(
                kind,
                lua.create_function(move |_, value: Value| {
                    Ok(LuaOrbital {
                        execution: Arc::clone(&execution),
                        shared: Shared::allocate(&orbitals, kind, value)?,
                    })
                })?,
            )?;
        }
        let orbitals = Arc::clone(&self.orbitals);
        let opening = Arc::clone(execution);
        module.set(
            "open",
            lua.create_function(move |_, id: String| {
                Ok(LuaOrbital {
                    execution: Arc::clone(&opening),
                    shared: Shared::open(&orbitals, &id)?,
                })
            })?,
        )?;
        // `claviron.orbital(value)`: the type is its first value's.
        let orbitals = Arc::clone(&self.orbitals);
        let execution = Arc::clone(execution);
        let meta = lua.create_table()?;
        meta.set(
            "__call",
            lua.create_function(move |_, (_, value): (Table, Value)| {
                let kind = match &value {
                    Value::Integer(_) => "int",
                    Value::Number(_) => "float",
                    Value::Boolean(_) => "bool",
                    Value::Nil => {
                        return Err(failure(
                            "an Orbital starts with a value; its type is the value's",
                        ));
                    }
                    other => {
                        return Err(failure(format!(
                            "an Orbital does not hold {}",
                            other.type_name()
                        )));
                    }
                };
                Ok(LuaOrbital {
                    execution: Arc::clone(&execution),
                    shared: Shared::allocate(&orbitals, kind, value)?,
                })
            })?,
        )?;
        module.set_metatable(Some(meta))?;
        Ok(module)
    }
}

/// An Orbital as a script holds it: the handle this state made or opened.
/// The id's kind and epoch are checked once, where the handle is made; every
/// operation after is the atomic one. Lua's collector drops the handle, which
/// changes nothing about the value.
struct LuaOrbital {
    execution: Arc<Execution>,
    shared: Shared,
}

impl UserData for LuaOrbital {
    fn add_methods<M: UserDataMethods<Self>>(methods: &mut M) {
        methods
            .add_method("id", |_, this, ()| Ok(this.shared.id().to_string()));
        methods.add_method("kind", |_, this, ()| Ok(this.shared.kind()));
        methods.add_method("get", |_, this, ()| Ok(this.shared.load()));
        methods.add_method("set", |_, this, value: Value| {
            this.shared.store(value)
        });
        methods.add_method("add", |_, this, by: Value| this.shared.add(by));
        // Parks the coroutine, not a thread of the host's: a blocking-pool
        // thread waits on the value until it is no longer `current`, or until
        // the execution is told to stop, which sets the word the wait also
        // watches and then notifies the value. Nothing here measures time.
        methods.add_async_method(
            "wait",
            |_, this: UserDataRef<LuaOrbital>, current: Value| {
                let execution = Arc::clone(&this.execution);
                let shared = this.shared.clone();
                let current = shared.scalar(current);
                async move {
                    let current = current?;
                    let wake = shared.clone();
                    let _parked = execution.park(move || wake.notify());
                    let waiting = Arc::clone(&execution);
                    let outcome = tokio::task::spawn_blocking(move || {
                        shared.wait_until(current, waiting.interrupted())
                    })
                    .await
                    .map_err(|error| {
                        failure(format!("wait interrupted: {error}"))
                    })??;
                    outcome.map(Scalar::value).ok_or_else(|| {
                        failure("wait ended: this script is stopping")
                    })
                }
            },
        );
        // Comparisons and `tostring` read the value. Arithmetic is left out:
        // `orbital + 1` would read like an update and not be one.
        methods.add_meta_method(MetaMethod::ToString, |_, this, ()| {
            Ok(match this.shared.load() {
                Value::Integer(value) => value.to_string(),
                Value::Number(value) => value.to_string(),
                Value::Boolean(value) => value.to_string(),
                _ => this.shared.id().to_string(),
            })
        });
        // Lua calls `__eq` only between two userdata, so `==` compares two
        // Orbitals' values; against a plain value it is `false`, as it is for
        // any userdata — `orbital:get() == 3` is the spelling there.
        methods.add_meta_method(
            MetaMethod::Eq,
            |_, this, other: UserDataRef<LuaOrbital>| {
                Ok(this.shared.load() == other.shared.load())
            },
        );
        // `n > 3` is `3 < n` to Lua, so either side may be the Orbital.
        methods.add_meta_function(
            MetaMethod::Lt,
            |_, (left, right): (Value, Value)| {
                Ok(number(left)? < number(right)?)
            },
        );
        methods.add_meta_function(
            MetaMethod::Le,
            |_, (left, right): (Value, Value)| {
                Ok(number(left)? <= number(right)?)
            },
        );
    }
}

/// A side of a comparison as a number: an Orbital's value, or the plain value.
fn number(value: Value) -> mlua::Result<f64> {
    let value = match value {
        Value::UserData(orbital) => {
            orbital.borrow::<LuaOrbital>()?.shared.load()
        }
        value => value,
    };
    match value {
        Value::Integer(value) => Ok(value as f64),
        Value::Number(value) => Ok(value),
        _ => Err(failure("only an int or a float Orbital compares")),
    }
}

fn failure(error: impl std::fmt::Display) -> mlua::Error {
    mlua::Error::runtime(format!("Orbital: {error}"))
}

/// A value of one of the three types, outside any Lua state: what a wait
/// carries to the blocking pool and back.
#[derive(Clone, Copy)]
enum Scalar {
    Int(i64),
    Float(f64),
    Bool(bool),
}

impl Scalar {
    fn value(self) -> Value {
        match self {
            Self::Int(value) => Value::Integer(value),
            Self::Float(value) => Value::Number(value),
            Self::Bool(value) => Value::Boolean(value),
        }
    }
}

/// The typed handle. Lua integers are signed 64-bit, so there is no `u64`
/// form here.
#[derive(Clone)]
enum Shared {
    Int(Orbital<i64>),
    Float(Orbital<f64>),
    Bool(Orbital<bool>),
}

impl Shared {
    fn allocate(
        orbitals: &Orbitals,
        kind: &str,
        value: Value,
    ) -> mlua::Result<Self> {
        match (kind, value) {
            ("int", Value::Integer(value)) => {
                orbitals.allocate(value).map(Self::Int)
            }
            ("float", Value::Number(value)) => {
                orbitals.allocate(value).map(Self::Float)
            }
            ("float", Value::Integer(value)) => {
                orbitals.allocate(value as f64).map(Self::Float)
            }
            ("bool", Value::Boolean(value)) => {
                orbitals.allocate(value).map(Self::Bool)
            }
            (kind, value) => {
                return Err(failure(format!(
                    "a {kind} Orbital does not take {}",
                    value.type_name()
                )));
            }
        }
        .map_err(failure)
    }

    /// The id says which type it names, so this is one decode and one open.
    fn open(
        orbitals: &Orbitals,
        id: &str,
    ) -> mlua::Result<Self> {
        let id: OrbitalId = id.parse().map_err(failure)?;
        match id.kind() {
            Kind::I64 => orbitals.open(id).map(Self::Int),
            Kind::F64 => orbitals.open(id).map(Self::Float),
            Kind::Bool => orbitals.open(id).map(Self::Bool),
            Kind::U64 => {
                return Err(failure(format!(
                    "{id} is unsigned; a Lua integer is signed 64-bit"
                )));
            }
        }
        .map_err(failure)
    }

    fn kind(&self) -> &'static str {
        match self {
            Self::Int(_) => "int",
            Self::Float(_) => "float",
            Self::Bool(_) => "bool",
        }
    }

    fn id(&self) -> OrbitalId {
        match self {
            Self::Int(orbital) => orbital.id(),
            Self::Float(orbital) => orbital.id(),
            Self::Bool(orbital) => orbital.id(),
        }
    }

    fn load(&self) -> Value {
        match self {
            Self::Int(orbital) => Value::Integer(orbital.load()),
            Self::Float(orbital) => Value::Number(orbital.load()),
            Self::Bool(orbital) => Value::Boolean(orbital.load()),
        }
    }

    /// A Lua value as this Orbital's type; an integer is taken as a float
    /// where a float is held, and nothing else is converted.
    fn scalar(
        &self,
        value: Value,
    ) -> mlua::Result<Scalar> {
        match (self, value) {
            (Self::Int(_), Value::Integer(value)) => Ok(Scalar::Int(value)),
            (Self::Float(_), Value::Number(value)) => Ok(Scalar::Float(value)),
            (Self::Float(_), Value::Integer(value)) => {
                Ok(Scalar::Float(value as f64))
            }
            (Self::Bool(_), Value::Boolean(value)) => Ok(Scalar::Bool(value)),
            (orbital, value) => Err(failure(format!(
                "a {} Orbital does not take {}",
                orbital.kind(),
                value.type_name()
            ))),
        }
    }

    fn store(
        &self,
        value: Value,
    ) -> mlua::Result<()> {
        match (self, self.scalar(value)?) {
            (Self::Int(orbital), Scalar::Int(value)) => orbital.store(value),
            (Self::Float(orbital), Scalar::Float(value)) => {
                orbital.store(value)
            }
            (Self::Bool(orbital), Scalar::Bool(value)) => orbital.store(value),
            // `scalar` gives this Orbital's own type.
            _ => {}
        }
        Ok(())
    }

    /// Atomic on the value; the value after comes back. An int wraps.
    fn add(
        &self,
        by: Value,
    ) -> mlua::Result<Value> {
        match (self, by) {
            (Self::Int(orbital), Value::Integer(by)) => {
                Ok(Value::Integer(orbital.fetch_add(by).wrapping_add(by)))
            }
            (Self::Float(orbital), Value::Number(by)) => {
                Ok(Value::Number(orbital.fetch_add(by) + by))
            }
            (Self::Float(orbital), Value::Integer(by)) => {
                let by = by as f64;
                Ok(Value::Number(orbital.fetch_add(by) + by))
            }
            (orbital, by) => Err(failure(format!(
                "a {} Orbital does not add {}",
                orbital.kind(),
                by.type_name()
            ))),
        }
    }

    /// Park until the value is no longer `current`: `Some` is what it is
    /// then, `None` is the interrupt.
    fn wait_until(
        &self,
        current: Scalar,
        interrupt: &AtomicBool,
    ) -> mlua::Result<Option<Scalar>> {
        match (self, current) {
            (Self::Int(orbital), Scalar::Int(current)) => orbital
                .wait_until(current, interrupt)
                .map(|value| value.map(Scalar::Int)),
            (Self::Float(orbital), Scalar::Float(current)) => orbital
                .wait_until(current, interrupt)
                .map(|value| value.map(Scalar::Float)),
            (Self::Bool(orbital), Scalar::Bool(current)) => orbital
                .wait_until(current, interrupt)
                .map(|value| value.map(Scalar::Bool)),
            (orbital, _) => {
                return Err(failure(format!(
                    "a {} Orbital waits on its own type",
                    orbital.kind()
                )));
            }
        }
        .map_err(failure)
    }

    fn notify(&self) {
        match self {
            Self::Int(orbital) => orbital.notify(),
            Self::Float(orbital) => orbital.notify(),
            Self::Bool(orbital) => orbital.notify(),
        }
    }
}

#[cfg(test)]
#[path = "../tests/orbit.rs"]
mod tests;
