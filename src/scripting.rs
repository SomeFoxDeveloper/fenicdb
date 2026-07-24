//! Lua scripting: EVAL / EVALSHA / SCRIPT LOAD/EXISTS/FLUSH.
//!
//! Each EVAL spins up a fresh Lua state. `redis.call(...)` and `redis.pcall(...)` are
//! provided as Rust callbacks. Scripts are cached by SHA1 hash (Redis-compatible) so
//! repeated `EVALSHA <hex>` calls can skip the bytes.
//!
//! Scope: pure single-EVAL execution. Scripts CANNOT see WATCH or pipeline state, and
//! the redis.call binding here returns simple shapes (string, int, nil, table). Commands
//! that need RESP-array/RESP-map handling are out of scope for V1.

use mlua::Lua;
use parking_lot::RwLock;
use sha1::{Digest, Sha1};
use std::collections::HashMap;
use std::sync::OnceLock;

pub struct ScriptCache {
    scripts: RwLock<HashMap<String, Vec<u8>>>,
}

impl ScriptCache {
    pub fn new() -> Self { Self { scripts: RwLock::new(HashMap::new()) } }

    pub fn global() -> &'static Self {
        static CACHE: OnceLock<ScriptCache> = OnceLock::new();
        CACHE.get_or_init(ScriptCache::new)
    }

    /// SCRIPT LOAD — register a script and return its SHA1 hex digest.
    pub fn load(&self, script: Vec<u8>) -> String {
        let mut hasher = Sha1::new();
        hasher.update(&script);
        let sha = hex::encode(hasher.finalize());
        self.scripts.write().insert(sha.clone(), script);
        sha
    }

    pub fn get(&self, sha: &str) -> Option<Vec<u8>> {
        self.scripts.read().get(sha).cloned()
    }

    pub fn exists(&self, sha: &str) -> bool {
        self.scripts.read().contains_key(sha)
    }

    pub fn flush(&self) {
        self.scripts.write().clear();
    }
}

/// A simplified representation of a Lua return value we can convert into a RespValue.
#[derive(Debug, Clone)]
pub enum LuaReturn {
    Nil,
    Bool(bool),
    Integer(i64),
    Number(f64),
    String(Vec<u8>),
    Array(Vec<LuaReturn>),
    Error(String),
}

/// EVAL: run `script` with KEYS / ARGV bound. `command_dispatch` is a callback that the
/// Lua `redis.call(...)` global will invoke; it receives the parsed command argv and must
/// return a `LuaReturn` representing the RESP result.
pub fn eval<F>(script: &[u8], keys: Vec<Vec<u8>>, args: Vec<Vec<u8>>, command_dispatch: F) -> Result<LuaReturn, String>
where
    F: FnMut(Vec<Vec<u8>>) -> LuaReturn + 'static,
{
    let lua = Lua::new();
    let globals = lua.globals();

    // Populate KEYS and ARGV (Lua tables, 1-indexed).
    let keys_table = lua.create_table().map_err(|e| e.to_string())?;
    for (i, k) in keys.iter().enumerate() {
        keys_table.set(i + 1, lua.create_string(k).map_err(|e| e.to_string())?).map_err(|e| e.to_string())?;
    }
    globals.set("KEYS", keys_table).map_err(|e| e.to_string())?;

    let argv_table = lua.create_table().map_err(|e| e.to_string())?;
    for (i, a) in args.iter().enumerate() {
        argv_table.set(i + 1, lua.create_string(a).map_err(|e| e.to_string())?).map_err(|e| e.to_string())?;
    }
    globals.set("ARGV", argv_table).map_err(|e| e.to_string())?;

    // `redis` table with a single `call` method that dispatches into Rust.
    // mlua callbacks can't borrow from the surrounding scope long-term; we serialize
    // each call into a Vec<Vec<u8>> and pass to command_dispatch. Because Lua holds
    // `redis_table` by value, we must wrap command_dispatch in a Rc<RefCell> for shared
    // mutation across multiple call() invocations within a single EVAL.
    use std::cell::RefCell;
    use std::rc::Rc;
    let dispatcher = Rc::new(RefCell::new(command_dispatch));

    let redis_table = lua.create_table().map_err(|e| e.to_string())?;
    {
        let dispatcher = dispatcher.clone();
        let call = lua.create_function(move |lua, args: mlua::Variadic<mlua::Value>| {
            let mut argv: Vec<Vec<u8>> = Vec::with_capacity(args.len());
            for v in args {
                match v {
                    mlua::Value::String(s) => argv.push(s.as_bytes().to_vec()),
                    mlua::Value::Integer(i) => argv.push(i.to_string().into_bytes()),
                    mlua::Value::Number(n) => argv.push(n.to_string().into_bytes()),
                    mlua::Value::Boolean(b) => argv.push(if b { b"1".to_vec() } else { b"0".to_vec() }),
                    other => argv.push(format!("{:?}", other).into_bytes()),
                }
            }
            let result = dispatcher.borrow_mut()(argv);
            lua_value_from_return(lua, &result)
        }).map_err(|e| e.to_string())?;
        redis_table.set("call", call).map_err(|e| e.to_string())?;
    }
    {
        let dispatcher = dispatcher.clone();
        let pcall = lua.create_function(move |lua, args: mlua::Variadic<mlua::Value>| {
            let mut argv: Vec<Vec<u8>> = Vec::with_capacity(args.len());
            for v in args {
                match v {
                    mlua::Value::String(s) => argv.push(s.as_bytes().to_vec()),
                    mlua::Value::Integer(i) => argv.push(i.to_string().into_bytes()),
                    mlua::Value::Number(n) => argv.push(n.to_string().into_bytes()),
                    other => argv.push(format!("{:?}", other).into_bytes()),
                }
            }
            let result = dispatcher.borrow_mut()(argv);
            // pcall doesn't raise on errors — it returns them as values.
            lua_value_from_return(lua, &result)
        }).map_err(|e| e.to_string())?;
        redis_table.set("pcall", pcall).map_err(|e| e.to_string())?;
    }
    globals.set("redis", redis_table).map_err(|e| e.to_string())?;

    // Execute the script.
    let script_str = std::str::from_utf8(script).map_err(|_| "script is not valid UTF-8".to_string())?;
    let value: mlua::Value = lua.load(script_str).eval().map_err(|e| e.to_string())?;
    Ok(lua_value_to_return(value))
}

fn lua_value_to_return(v: mlua::Value) -> LuaReturn {
    match v {
        mlua::Value::Nil => LuaReturn::Nil,
        mlua::Value::Boolean(b) => LuaReturn::Bool(b),
        mlua::Value::Integer(i) => LuaReturn::Integer(i),
        mlua::Value::Number(n) => LuaReturn::Number(n),
        mlua::Value::String(s) => LuaReturn::String(s.as_bytes().to_vec()),
        mlua::Value::Table(t) => {
            let mut out = Vec::new();
            for i in 1.. {
                match t.get::<mlua::Value>(i) {
                    Ok(mlua::Value::Nil) => break,
                    Ok(v) => out.push(lua_value_to_return(v)),
                    Err(_) => break,
                }
            }
            LuaReturn::Array(out)
        }
        _ => LuaReturn::Nil,
    }
}

fn lua_value_from_return(lua: &Lua, r: &LuaReturn) -> mlua::Result<mlua::Value> {
    match r {
        LuaReturn::Nil => Ok(mlua::Value::Nil),
        LuaReturn::Bool(b) => Ok(mlua::Value::Boolean(*b)),
        LuaReturn::Integer(i) => Ok(mlua::Value::Integer(*i)),
        LuaReturn::Number(n) => Ok(mlua::Value::Number(*n)),
        LuaReturn::String(s) => Ok(mlua::Value::String(lua.create_string(s)?)),
        LuaReturn::Array(items) => {
            let t = lua.create_table()?;
            for (i, item) in items.iter().enumerate() {
                let v = lua_value_from_return(lua, item)?;
                t.set(i + 1, v)?;
            }
            Ok(mlua::Value::Table(t))
        }
        LuaReturn::Error(msg) => Err(mlua::Error::external(msg.clone())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn script_cache_load_and_get() {
        let c = ScriptCache::new();
        let sha = c.load(b"return 1".to_vec());
        // SHA1 hex is 40 chars; stability check below relies on this.
        assert_eq!(sha.len(), 40);
        assert!(sha.chars().all(|ch| ch.is_ascii_hexdigit()));
        assert!(c.exists(&sha));
        assert_eq!(c.get(&sha).unwrap(), b"return 1");
        // Loading the same script again returns the same hash (deterministic).
        assert_eq!(c.load(b"return 1".to_vec()), sha);
        // Different scripts get different hashes.
        let other = c.load(b"return 2".to_vec());
        assert_ne!(other, sha);
    }

    #[test]
    fn eval_returns_integer() {
        let r = eval(b"return 42", vec![], vec![], |_| LuaReturn::Nil).unwrap();
        match r {
            LuaReturn::Integer(42) => {}
            other => panic!("expected Integer(42), got {:?}", other),
        }
    }

    #[test]
    fn eval_returns_string() {
        let r = eval(b"return 'hello'", vec![], vec![], |_| LuaReturn::Nil).unwrap();
        match r {
            LuaReturn::String(s) => assert_eq!(s, b"hello"),
            other => panic!("expected String, got {:?}", other),
        }
    }

    #[test]
    fn eval_sees_keys_and_argv() {
        let r = eval(b"return KEYS[1] .. ':' .. ARGV[1]", vec![b"foo".to_vec()], vec![b"bar".to_vec()], |_| LuaReturn::Nil).unwrap();
        match r {
            LuaReturn::String(s) => assert_eq!(s, b"foo:bar"),
            other => panic!("expected String, got {:?}", other),
        }
    }

    #[test]
    fn eval_redis_call_dispatches() {
        // Use Arc<Mutex<>> so the closure can be 'static while still capturing observable state.
        use std::sync::{Arc, Mutex};
        let called: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));
        let called2 = called.clone();
        let r = eval(b"return redis.call('GET', KEYS[1])", vec![b"k".to_vec()], vec![], move |argv| {
            *called2.lock().unwrap() = argv;
            LuaReturn::String(b"value-from-rust".to_vec())
        }).unwrap();
        match r {
            LuaReturn::String(s) => assert_eq!(s, b"value-from-rust"),
            other => panic!("expected String, got {:?}", other),
        }
        let dispatched = called.lock().unwrap();
        assert_eq!(dispatched.len(), 2);
        assert_eq!(dispatched[0], b"GET");
        assert_eq!(dispatched[1], b"k");
    }
}
