use crate::{Error, Result};
use wasmi::{Config, Engine, Linker, Module, Store, StoreLimits, StoreLimitsBuilder};

pub(crate) const DEFAULT_FUEL: u64 = 5_000_000;
pub(crate) const DEFAULT_MAX_MEMORY: usize = 64 * 1024 * 1024;
pub(crate) const DEFAULT_MAX_OUTPUT: usize = 64 * 1024 * 1024;
const MAX_MODULE_BYTES: usize = 64 * 1024 * 1024;

struct HostState {
    limits: StoreLimits,
}

/// Execute one deterministic, importless WebAssembly transform.
///
/// Guest ABI v0:
/// - export linear memory as `memory`
/// - export `alloc(len: i32) -> i32`; the host writes input at the returned pointer
/// - export `transform(ptr: i32, len: i32) -> i64`
/// - the return value packs the output pointer in the high 32 bits and output length in
///   the low 32 bits
///
/// No imports are supplied, so guest code cannot perform I/O, read clocks, or access
/// host randomness. Execution is metered by fuel and memory growth is limited.
pub(crate) fn execute_wasm_transform(
    module_bytes: &[u8],
    input: &[u8],
    fuel: Option<u64>,
    max_memory: Option<u64>,
    max_output: Option<u64>,
) -> Result<Vec<u8>> {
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

    let mut config = Config::default();
    config.consume_fuel(true);
    let engine = Engine::new(&config);
    let module = Module::new(&engine, module_bytes)
        .map_err(|error| Error::Compute(format!("invalid module: {error}")))?;
    let limits = StoreLimitsBuilder::new()
        .instances(1)
        .memories(1)
        .tables(1)
        .memory_size(max_memory)
        .trap_on_grow_failure(true)
        .build();
    let mut store = Store::new(&engine, HostState { limits });
    store.limiter(|state| &mut state.limits);
    store
        .set_fuel(fuel)
        .map_err(|error| Error::Compute(format!("cannot configure fuel: {error}")))?;

    let linker = Linker::new(&engine);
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
