//! Registered host windows.
//!
//! The Linux `nixl` feature creates one NIXL agent, registers a single DRAM
//! slab, and hands each worker a slice of it. Without that feature, or when
//! nixl-sys built its dlopen stub because the prefix was missing, `open`
//! fails before any S3 request.

use std::fmt;

/// One worker's reusable window inside the registered slab.
pub struct Window {
    addr: u64,
    ptr: *mut u8,
    cap: usize,
}

// Each window is moved to exactly one worker and is not shared.
// The slab allocation outlives the workers; see `Engine`.
unsafe impl Send for Window {}

impl Window {
    pub fn addr(&self) -> u64 {
        self.addr
    }

    pub fn capacity(&self) -> usize {
        self.cap
    }

    /// First `len` bytes. `len` must be at most the capacity.
    pub fn bytes_mut(&mut self, len: usize) -> &mut [u8] {
        assert!(len <= self.cap);
        unsafe { std::slice::from_raw_parts_mut(self.ptr, len) }
    }
}

/// Strings and windows the benchmark tasks can own. The agent stays on the
/// thread that called `open`, inside `Engine`, until the tasks have finished.
pub struct RuntimeParts {
    pub agent_name: String,
    pub metadata_b64: String,
    pub windows: Vec<Window>,
}

pub struct Engine {
    agent_name: String,
    metadata_b64: String,
    windows: Vec<Window>,
    #[cfg(all(feature = "nixl", target_os = "linux"))]
    _keep: native::Keep,
}

impl Engine {
    pub fn runtime(&mut self) -> RuntimeParts {
        RuntimeParts {
            agent_name: self.agent_name.clone(),
            metadata_b64: self.metadata_b64.clone(),
            windows: std::mem::take(&mut self.windows),
        }
    }
}

#[derive(Debug)]
pub enum OpenError {
    /// Compiled without NIXL, or nixl-sys resolved to its runtime stub.
    Stub,
    Init(String),
}

impl fmt::Display for OpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stub => write!(
                f,
                "NIXL is not linked (stub build). Refusing to send RDMA traffic. \
                 On Linux, install NIXL {ver} under NIXL_PREFIX (default \
                 {prefix}) and UCX under /opt/ucx, then run scripts/build.sh \
                 --release. That sets NIXL_NO_STUBS_FALLBACK=1 so a missing \
                 library fails the build instead of producing this binary. \
                 --transport http does not use NIXL and can run this binary as-is.",
                ver = crate::NIXL_LIBRARY_VERSION,
                prefix = env!("S3WRK_NIXL_PREFIX"),
            ),
            Self::Init(message) => write!(
                f,
                "NIXL/UCX initialization failed ({message}). No requests were sent."
            ),
        }
    }
}

impl std::error::Error for OpenError {}

/// Deterministic object bytes. RDMA paints each registered window once.
/// HTTP fills one buffer and reuses it for every PUT.
pub fn paint_payload(buf: &mut [u8]) {
    let mut state = 0x6a09_e667_f3bc_c909u64;
    for chunk in buf.chunks_mut(8) {
        state = state
            .wrapping_mul(0x9e37_79b9_7f4a_7c15)
            .wrapping_add(0xbf58_476d_1ce4_e5b9);
        let bytes = state.to_le_bytes();
        chunk.copy_from_slice(&bytes[..chunk.len()]);
    }
}

pub fn open(concurrency: usize, window: u64) -> Result<Engine, OpenError> {
    #[cfg(all(feature = "nixl", target_os = "linux"))]
    {
        native::open(concurrency, window)
    }
    #[cfg(not(all(feature = "nixl", target_os = "linux")))]
    {
        let _ = (concurrency, window);
        Err(OpenError::Stub)
    }
}

#[cfg(all(feature = "nixl", target_os = "linux"))]
mod native {
    use super::{Engine, OpenError, Window};
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    use nixl_sys::{
        Agent, AgentConfig, Backend, MemType, MemoryRegion, NixlDescriptor, OptArgs, Params,
        RegistrationHandle, ThreadSync,
    };
    use std::alloc::{alloc_zeroed, dealloc, Layout};

    pub struct Keep {
        // Dropped first, while the agent and the slab are still alive.
        _registration: RegistrationHandle,
        _backend: Backend,
        _agent: Agent,
        slab: Slab,
    }

    impl Drop for Keep {
        fn drop(&mut self) {
            // Registration is dropped with the fields below, before the slab.
            // Touch the pointer so the allocation is obviously still owned here.
            let _ = self.slab.ptr;
        }
    }

    struct Slab {
        ptr: *mut u8,
        layout: Layout,
    }

    impl Drop for Slab {
        fn drop(&mut self) {
            unsafe { dealloc(self.ptr, self.layout) }
        }
    }

    // The descriptor is only borrowed for the register call on this thread.
    struct Region {
        ptr: *mut u8,
        len: usize,
    }

    unsafe impl Send for Region {}
    unsafe impl Sync for Region {}

    impl std::fmt::Debug for Region {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("Region")
                .field("addr", &(self.ptr as usize))
                .field("len", &self.len)
                .finish()
        }
    }

    impl MemoryRegion for Region {
        unsafe fn as_ptr(&self) -> *const u8 {
            self.ptr
        }

        fn size(&self) -> usize {
            self.len
        }
    }

    impl NixlDescriptor for Region {
        fn mem_type(&self) -> MemType {
            MemType::Dram
        }

        fn device_id(&self) -> u64 {
            0
        }
    }

    pub fn open(concurrency: usize, window: u64) -> Result<Engine, OpenError> {
        if nixl_sys::is_stub() {
            return Err(OpenError::Stub);
        }
        if concurrency == 0 || window == 0 {
            return Err(OpenError::Init(
                "concurrency and window size must be positive".into(),
            ));
        }
        let window =
            usize::try_from(window).map_err(|_| OpenError::Init("window too large".into()))?;
        let total = concurrency
            .checked_mul(window)
            .ok_or_else(|| OpenError::Init("registered slab overflows".into()))?;

        let agent = create_agent().map_err(|err| OpenError::Init(err.to_string()))?;
        let params = Params::from(std::iter::empty::<(&str, &str)>())
            .map_err(|err| OpenError::Init(format!("UCX params: {err}")))?;
        let backend = agent
            .create_backend("UCX", &params)
            .map_err(|err| OpenError::Init(format!("UCX backend: {err}")))?;
        let mut opt = OptArgs::new().map_err(|err| OpenError::Init(format!("opt args: {err}")))?;
        opt.add_backend(&backend)
            .map_err(|err| OpenError::Init(format!("opt args backend: {err}")))?;

        let layout = Layout::from_size_align(total, 4096)
            .map_err(|err| OpenError::Init(format!("slab layout: {err}")))?;
        let ptr = unsafe { alloc_zeroed(layout) };
        if ptr.is_null() {
            return Err(OpenError::Init(format!(
                "could not allocate {total} bytes of host memory"
            )));
        }
        let slab = Slab { ptr, layout };
        let region = Region { ptr, len: total };
        let registration = agent
            .register_memory(&region, Some(&opt))
            .map_err(|err| OpenError::Init(format!("register DRAM: {err}")))?;
        let metadata = agent
            .get_local_md()
            .map_err(|err| OpenError::Init(format!("get_local_md: {err}")))?;
        if metadata.is_empty() {
            return Err(OpenError::Init("NIXL agent metadata is empty".into()));
        }

        let mut windows = Vec::with_capacity(concurrency);
        for index in 0..concurrency {
            let offset = index * window;
            let win_ptr = unsafe { ptr.add(offset) };
            let slice = unsafe { std::slice::from_raw_parts_mut(win_ptr, window) };
            super::paint_payload(slice);
            windows.push(Window {
                addr: win_ptr as u64,
                ptr: win_ptr,
                cap: window,
            });
        }

        let agent_name = agent.name();
        Ok(Engine {
            agent_name,
            metadata_b64: STANDARD.encode(metadata),
            windows,
            _keep: Keep {
                _registration: registration,
                _backend: backend,
                _agent: agent,
                slab,
            },
        })
    }

    fn create_agent() -> Result<Agent, nixl_sys::NixlError> {
        // The server finishes the UCX handshake only while this process
        // progresses its worker. Agent::new enables that thread; the
        // configured path has to ask for it. A non-zero poll delay keeps the
        // thread from spinning on the worker lock.
        let name = agent_name();
        let mut config = AgentConfig {
            enable_prog_thread: true,
            enable_listen_thread: false,
            thread_sync: ThreadSync::Rw,
            num_workers: 1,
            pthr_delay_us: 1_000,
            ..AgentConfig::default()
        };
        match Agent::new_configured(&name, &config) {
            Ok(agent) => Ok(agent),
            Err(_) => {
                config.thread_sync = ThreadSync::Strict;
                Agent::new_configured(&name, &config).or_else(|_| Agent::new(&name))
            }
        }
    }

    fn agent_name() -> String {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos() as u64)
            .unwrap_or(0);
        let mixed = nanos ^ (std::process::id() as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        // Printable ASCII, well under the 128-byte agent-name limit.
        format!("s3wrk-{}-{mixed:016x}", std::process::id())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stub_build_fails_before_it_could_send() {
        if cfg!(all(feature = "nixl", target_os = "linux")) {
            // A developer machine with the feature may have a real library
            // or a stub. Do not require hardware in the default test run.
            return;
        }
        let err = match open(2, 1024 * 1024) {
            Err(err) => err,
            Ok(_) => panic!("stub build returned an engine"),
        };
        let text = err.to_string();
        assert!(text.contains("stub"), "{text}");
        assert!(text.contains("No") || text.contains("Refusing"), "{text}");
    }

    #[test]
    fn payload_paint_is_deterministic() {
        let mut first = vec![0u8; 24];
        let mut second = vec![0u8; 24];
        paint_payload(&mut first);
        paint_payload(&mut second);
        assert_eq!(first, second);
        assert_ne!(first, vec![0u8; 24]);
        assert_eq!(&first[..8], &second[..8]);
    }
}
