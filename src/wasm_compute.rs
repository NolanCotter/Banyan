use crate::{Error, Result};
use std::cell::RefCell;
use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use wasmi::{
    Caller, Config, Engine, Extern, Linker, Module, Store, StoreLimits, StoreLimitsBuilder,
};

pub(crate) const DEFAULT_FUEL: u64 = 5_000_000;
pub(crate) const DEFAULT_MAX_MEMORY: usize = 64 * 1024 * 1024;
pub(crate) const DEFAULT_MAX_OUTPUT: usize = 64 * 1024 * 1024;
/// Longest guest-supplied path the host will copy out of guest memory.
/// Paths are short metadata; the bound keeps a hostile guest from forcing a
/// multi-gigabyte host allocation before the memory read can reject it.
const MAX_GUEST_PATH_BYTES: usize = 64 * 1024;
const MAX_MODULE_BYTES: usize = 64 * 1024 * 1024;

/// Process-global engine (fuel-metered) shared by all executions, plus a
/// bounded compiled-module cache keyed by module content hash. Compiled
/// modules are engine-bound, so the engine must outlive every store built
/// from it — the global engine guarantees that.
static ENGINE: OnceLock<Engine> = OnceLock::new();
static MODULE_CACHE: OnceLock<Mutex<HashMap<[u8; 32], Module>>> = OnceLock::new();

fn module_cache() -> &'static Mutex<HashMap<[u8; 32], Module>> {
    MODULE_CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}
const MAX_CACHED_MODULES: usize = 64;
pub(crate) static MODULE_CACHE_HITS: AtomicU64 = AtomicU64::new(0);
pub(crate) static MODULE_CACHE_MISSES: AtomicU64 = AtomicU64::new(0);

fn shared_engine() -> &'static Engine {
    ENGINE.get_or_init(|| {
        let mut config = Config::default();
        config.consume_fuel(true);
        Engine::new(&config)
    })
}

fn cached_module(engine: &Engine, module_bytes: &[u8]) -> Result<Module> {
    let key = *blake3::hash(module_bytes).as_bytes();
    {
        let cache = module_cache().lock().expect("module cache poisoned");
        if let Some(module) = cache.get(&key) {
            MODULE_CACHE_HITS.fetch_add(1, Ordering::Relaxed);
            return Ok(module.clone());
        }
    }
    MODULE_CACHE_MISSES.fetch_add(1, Ordering::Relaxed);
    let module = Module::new(engine, module_bytes)
        .map_err(|error| Error::Compute(format!("invalid module: {error}")))?;
    {
        let mut cache = module_cache().lock().expect("module cache poisoned");
        if cache.len() >= MAX_CACHED_MODULES {
            if let Some(oldest) = cache.keys().next().copied() {
                cache.remove(&oldest);
            }
        }
        cache.insert(key, module.clone());
    }
    Ok(module)
}

struct HostState {
    limits: StoreLimits,
}

/// Capability context for guest-initiated file reads (`banyan.read_file`).
///
/// The reader is a trampoline over an opaque caller-supplied context
/// pointer. The context value must outlive the synchronous
/// `execute_wasm_transform` call that installs it (the DAG executor keeps
/// its reader state on the stack for exactly that call), which makes this
/// sound without forcing `'static` closures through the store.
pub(crate) type ChunkReaderFn = fn(*mut (), &str) -> Result<Vec<u8>>;
pub(crate) type ChunkWriterFn = fn(*mut (), &str, &[u8]) -> Result<()>;

pub(crate) struct EffectsContext {
    pub allowed_paths: BTreeSet<String>,
    pub max_file_bytes: usize,
    pub max_reads: usize,
    reads_done: usize,
    reader: ChunkReaderFn,
    reader_ctx: *mut (),
    write_allowed_paths: BTreeSet<String>,
    max_write_bytes: usize,
    writes_done_bytes: usize,
    writer: Option<ChunkWriterFn>,
    writer_ctx: *mut (),
    tx: Option<u64>,
}

impl EffectsContext {
    pub(crate) fn new(
        allowed_paths: BTreeSet<String>,
        max_file_bytes: u64,
        max_reads: usize,
        reader: ChunkReaderFn,
        reader_ctx: *mut (),
    ) -> Self {
        Self {
            allowed_paths,
            max_file_bytes: usize::try_from(max_file_bytes).unwrap_or(usize::MAX),
            max_reads,
            reads_done: 0,
            reader,
            reader_ctx,
            write_allowed_paths: BTreeSet::new(),
            max_write_bytes: 0,
            writes_done_bytes: 0,
            writer: None,
            writer_ctx: std::ptr::null_mut(),
            tx: None,
        }
    }

    pub(crate) fn with_writer(
        mut self,
        write_allowed_paths: BTreeSet<String>,
        max_write_bytes: u64,
        writer: ChunkWriterFn,
        writer_ctx: *mut (),
    ) -> Self {
        self.write_allowed_paths = write_allowed_paths;
        self.max_write_bytes = usize::try_from(max_write_bytes).unwrap_or(usize::MAX);
        self.writer = Some(writer);
        self.writer_ctx = writer_ctx;
        self
    }

    pub(crate) fn with_tx(mut self, tx: u64) -> Self {
        self.tx = Some(tx);
        self
    }
}

thread_local! {
    static ACTIVE_EFFECTS: RefCell<Option<EffectsContext>> = const { RefCell::new(None) };
}

struct EffectsGuard(Option<EffectsContext>);

impl Drop for EffectsGuard {
    fn drop(&mut self) {
        let previous = self.0.take();
        ACTIVE_EFFECTS.with(|cell| {
            *cell.borrow_mut() = previous;
        });
    }
}

fn install_effects(context: EffectsContext) -> EffectsGuard {
    let previous = ACTIVE_EFFECTS.with(|cell| cell.borrow_mut().replace(context));
    EffectsGuard(previous)
}

/// Host implementation of `banyan.write_file(path_ptr, path_len, data_ptr,
/// data_len) -> 0 | -1 (denied) | -2 (exceeds cumulative write budget)`.
fn write_file_host(
    caller: Caller<'_, HostState>,
    path_ptr: i32,
    path_len: i32,
    data_ptr: i32,
    data_len: i32,
) -> i32 {
    let Some(Extern::Memory(memory)) = caller.get_export("memory") else {
        return -1;
    };
    if path_ptr < 0 || path_len < 0 || data_ptr < 0 || data_len < 0 {
        return -1;
    }
    if path_len as usize > MAX_GUEST_PATH_BYTES {
        return -1;
    }
    let mut path_bytes = vec![0u8; path_len as usize];
    if memory
        .read(&caller, path_ptr as usize, &mut path_bytes)
        .is_err()
    {
        return -1;
    }
    let Ok(path) = std::str::from_utf8(&path_bytes) else {
        return -1;
    };
    ACTIVE_EFFECTS.with(|cell| {
        let mut guard = cell.borrow_mut();
        let Some(context) = guard.as_mut() else {
            return -1;
        };
        let Some(writer) = context.writer else {
            return -1;
        };
        if !context.write_allowed_paths.contains(path) {
            return -1;
        }
        if data_len as usize
            > context
                .max_write_bytes
                .saturating_sub(context.writes_done_bytes)
        {
            return -2;
        }
        let mut data = vec![0u8; data_len as usize];
        if memory.read(&caller, data_ptr as usize, &mut data).is_err() {
            return -1;
        }
        let writer_ctx = context.writer_ctx;
        match writer(writer_ctx, path, &data) {
            Ok(()) => {
                context.writes_done_bytes += data.len();
                0
            }
            Err(_) => -1,
        }
    })
}

/// Host implementation of `banyan.read_file(path_ptr, path_len, out_ptr,
/// out_cap) -> bytes_written | -1 (denied/not found) | -2 (too large for
/// the caller's buffer or the configured per-file cap)`.
fn read_file_host(
    caller: Caller<'_, HostState>,
    path_ptr: i32,
    path_len: i32,
    out_ptr: i32,
    out_cap: i32,
) -> i32 {
    let Some(Extern::Memory(memory)) = caller.get_export("memory") else {
        return -1;
    };
    if path_ptr < 0 || path_len < 0 || out_ptr < 0 || out_cap < 0 {
        return -1;
    }
    if path_len as usize > MAX_GUEST_PATH_BYTES {
        return -1;
    }
    let mut path_bytes = vec![0u8; path_len as usize];
    if memory
        .read(&caller, path_ptr as usize, &mut path_bytes)
        .is_err()
    {
        return -1;
    }
    let Ok(path) = std::str::from_utf8(&path_bytes) else {
        return -1;
    };
    ACTIVE_EFFECTS.with(|cell| {
        let mut guard = cell.borrow_mut();
        let Some(context) = guard.as_mut() else {
            return -1;
        };
        if !context.allowed_paths.contains(path) || context.reads_done >= context.max_reads {
            return -1;
        }
        context.reads_done += 1;
        let reader = context.reader;
        let reader_ctx = context.reader_ctx;
        match reader(reader_ctx, path) {
            Ok(bytes) => {
                if bytes.len() > context.max_file_bytes || bytes.len() > out_cap as usize {
                    return -2;
                }
                match memory.write(caller, out_ptr as usize, &bytes) {
                    Ok(()) => bytes.len() as i32,
                    Err(_) => -1,
                }
            }
            Err(_) => -1,
        }
    })
}

/// Host implementation of `banyan.tx() -> i64`: the journal transaction
/// id captured by the caller when the execution was set up. Only supplied
/// when the caller opted in via `EffectsContext::with_tx`.
fn tx_host() -> i64 {
    ACTIVE_EFFECTS.with(|cell| {
        cell.borrow()
            .as_ref()
            .and_then(|context| context.tx)
            .map(|tx| tx as i64)
            .unwrap_or(0)
    })
}

/// Execute one deterministic WebAssembly transform.
///
/// Guest ABI v0:
/// - export linear memory as `memory`
/// - export `alloc(len: i32) -> i32`; the host writes input at the returned pointer
/// - export `transform(ptr: i32, len: i32) -> i64`
/// - the return value packs the output pointer in the high 32 bits and output length in
///   the low 32 bits
///
/// Without `effects`, no imports are supplied, so guest code cannot perform
/// I/O, read clocks, or access host randomness. With `effects`, the single
/// import `banyan.read_file` is supplied (path-allowlisted, size- and
/// count-bounded reads through the caller's logical view). Execution is
/// metered by fuel and memory growth is limited either way.
pub(crate) fn execute_wasm_transform(
    module_bytes: &[u8],
    input: &[u8],
    fuel: Option<u64>,
    max_memory: Option<u64>,
    max_output: Option<u64>,
    effects: Option<EffectsContext>,
) -> Result<Vec<u8>> {
    let has_effects = effects.is_some();
    let _effects_guard = effects.map(install_effects);
    if module_bytes.len() > MAX_MODULE_BYTES {
        return Err(Error::Compute(format!(
            "module is {} bytes; maximum is {MAX_MODULE_BYTES}",
            module_bytes.len()
        )));
    }
    if input.len() > i32::MAX as usize {
        return Err(Error::Compute(
            "input exceeds 32-bit guest ABI length".into(),
        ));
    }
    let fuel = fuel.unwrap_or(DEFAULT_FUEL);
    let max_memory = max_memory
        .unwrap_or(DEFAULT_MAX_MEMORY as u64)
        .min(usize::MAX as u64) as usize;
    let max_output = max_output
        .unwrap_or(DEFAULT_MAX_OUTPUT as u64)
        .min(usize::MAX as u64) as usize;

    let engine = shared_engine();
    let module = cached_module(engine, module_bytes)?;
    let limits = StoreLimitsBuilder::new()
        .instances(1)
        .memories(1)
        .tables(1)
        // Table elements are materialized at instantiation without
        // charging fuel, so an unbounded table is host RSS outside both
        // the memory limit and the fuel meter. One function table with a
        // small bound is all the guest ABI needs.
        .table_elements(1_024)
        .memory_size(max_memory)
        .trap_on_grow_failure(true)
        .build();
    let mut store = Store::new(engine, HostState { limits });
    store.limiter(|state| &mut state.limits);
    store
        .set_fuel(fuel)
        .map_err(|error| Error::Compute(format!("cannot configure fuel: {error}")))?;

    let mut linker = Linker::new(engine);
    if has_effects {
        // AgentFS v0.1.x guests import the same host ABI from module
        // `agentfs`. Register both module names; the ABI, allowlists and
        // resource limits are identical either way.
        for module in ["banyan", "agentfs"] {
            linker
                .func_wrap(module, "read_file", read_file_host)
                .map_err(|error| {
                    Error::Compute(format!("cannot register host effects: {error}"))
                })?;
        }
        let has_writer = ACTIVE_EFFECTS.with(|cell| {
            cell.borrow()
                .as_ref()
                .is_some_and(|context| context.writer.is_some())
        });
        if has_writer {
            for module in ["banyan", "agentfs"] {
                linker
                    .func_wrap(module, "write_file", write_file_host)
                    .map_err(|error| {
                        Error::Compute(format!("cannot register host effects: {error}"))
                    })?;
            }
        }
        let has_tx = ACTIVE_EFFECTS.with(|cell| {
            cell.borrow()
                .as_ref()
                .is_some_and(|context| context.tx.is_some())
        });
        if has_tx {
            for module in ["banyan", "agentfs"] {
                linker.func_wrap(module, "tx", tx_host).map_err(|error| {
                    Error::Compute(format!("cannot register host effects: {error}"))
                })?;
            }
        }
    }
    let instance = linker
        .instantiate_and_start(&mut store, &module)
        .map_err(|error| Error::Compute(format!("instantiation failed: {error}")))?;
    let memory = instance
        .get_memory(&store, "memory")
        .ok_or_else(|| Error::Compute("module does not export `memory`".into()))?;
    let alloc = instance
        .get_typed_func::<i32, i32>(&store, "alloc")
        .map_err(|error| Error::Compute(format!("invalid `alloc` export: {error}")))?;
    let transform = instance
        .get_typed_func::<(i32, i32), i64>(&store, "transform")
        .map_err(|error| Error::Compute(format!("invalid `transform` export: {error}")))?;

    let input_ptr = alloc
        .call(&mut store, input.len() as i32)
        .map_err(|error| Error::Compute(format!("guest alloc failed: {error}")))?
        as u32 as usize;
    memory
        .write(&mut store, input_ptr, input)
        .map_err(|error| Error::Compute(format!("input write outside guest memory: {error}")))?;
    let packed = transform
        .call(&mut store, (input_ptr as u32 as i32, input.len() as i32))
        .map_err(|error| Error::Compute(format!("guest transform trapped: {error}")))?
        as u64;
    let output_ptr = (packed >> 32) as usize;
    let output_len = (packed & 0xffff_ffff) as usize;
    if output_len > max_output {
        return Err(Error::Compute(format!(
            "guest output is {output_len} bytes; maximum is {max_output}"
        )));
    }
    let memory_len = memory.data_size(&store);
    if output_ptr > memory_len || output_len > memory_len - output_ptr {
        return Err(Error::Compute(
            "guest returned an output range outside linear memory".into(),
        ));
    }
    let mut output = vec![0u8; output_len];
    memory
        .read(&store, output_ptr, &mut output)
        .map_err(|error| Error::Compute(format!("output read failed: {error}")))?;
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn guest_table_and_path_lengths_are_bounded() {
        // A huge function table is materialized at instantiation without
        // charging fuel; the store limit must refuse it instead of
        // letting the guest force hundreds of MiB of host RSS.
        let huge_table = br#"(module
  (table 100000000 funcref)
  (memory (export "memory") 1)
  (func (export "alloc") (param i32) (result i32) (i32.const 0))
  (func (export "transform") (param i32 i32) (result i64) (i64.const 0)))
"#;
        let error = execute_wasm_transform(huge_table, b"", None, None, None, None).unwrap_err();
        let message = error.to_string();
        assert!(
            message.contains("table") || message.contains("limit"),
            "unexpected error: {message}"
        );
        // A normal small module still runs under the same limit.
        let small = br#"(module
  (memory (export "memory") 1)
  (func (export "alloc") (param i32) (result i32) (i32.const 0))
  (func (export "transform") (param i32 i32) (result i64) (i64.const 0)))
"#;
        execute_wasm_transform(small, b"", None, None, None, None).unwrap();
    }

    #[test]
    fn compiled_modules_are_cached_by_content() {
        let module = br#"(module (; module-cache-test-unique ;)
  (memory (export "memory") 1)
  (func (export "alloc") (param i32) (result i32) (i32.const 1024))
  (func (export "transform") (param $ptr i32) (param $len i32) (result i64)
    (i32.store8
      (local.get $ptr)
      (i32.xor (i32.load8_u (local.get $ptr)) (i32.const 1)))
    (i64.or
      (i64.shl (i64.extend_i32_u (local.get $ptr)) (i64.const 32))
      (i64.extend_i32_u (local.get $len)))))
"#;
        let hits_before = MODULE_CACHE_HITS.load(Ordering::Relaxed);
        let first = execute_wasm_transform(module, b"a", None, None, None, None).unwrap();
        let second = execute_wasm_transform(module, b"a", None, None, None, None).unwrap();
        assert_eq!(first, second);
        assert_eq!(first, vec![b'a' ^ 1]);
        let hits_after = MODULE_CACHE_HITS.load(Ordering::Relaxed);
        assert!(
            hits_after > hits_before,
            "second execution must hit the compiled-module cache"
        );
    }
}
