//! Registered host windows.
//!
//! The Linux `nixl` feature creates one NIXL agent, registers a single DRAM
//! slab, and hands each worker a slice of it. Without that feature, or when
//! nixl-sys built its dlopen stub because the prefix was missing, `open`
//! fails before any S3 request.

use std::fmt;

/// Configuration for the NIXL/UCX agent on Linux.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NixlConfig {
    /// Number of UCX workers created by the NIXL agent.
    pub num_workers: usize,
    /// Progress thread poll delay in microseconds (0 = lowest latency).
    pub pthr_delay_us: u32,
}

impl Default for NixlConfig {
    fn default() -> Self {
        Self {
            num_workers: 1,
            pthr_delay_us: 0,
        }
    }
}

/// One worker's reusable window. NIXL windows sit in a registered DRAM slab.
/// cuObject windows are SDK-managed host mappings.
pub struct Window {
    cap: usize,
    inner: WindowInner,
}

#[allow(dead_code)]
enum WindowInner {
    Nixl {
        addr: u64,
        ptr: *mut u8,
        // Keep the registered slab and NIXL registration alive for as long as
        // any Window exists, even if `Engine` is dropped early.
        #[cfg(all(feature = "nixl", target_os = "linux"))]
        _keep: std::sync::Arc<native::Keep>,
        #[cfg(all(test, not(all(feature = "nixl", target_os = "linux"))))]
        _backing: Box<[u8]>,
    },
    CuObject(crate::cuobject::HostWindow),
}

// Each window is moved to exactly one worker and is not shared.
unsafe impl Send for Window {}

impl Window {
    #[cfg(all(test, not(all(feature = "nixl", target_os = "linux"))))]
    pub(crate) fn fake_nixl(cap: usize) -> Self {
        let mut backing = vec![0; cap].into_boxed_slice();
        let ptr = backing.as_mut_ptr();
        Self {
            cap,
            inner: WindowInner::Nixl {
                addr: ptr as u64,
                ptr,
                _backing: backing,
            },
        }
    }

    pub fn addr(&self) -> u64 {
        match &self.inner {
            WindowInner::Nixl { addr, .. } => *addr,
            WindowInner::CuObject(_) => 0,
        }
    }

    pub fn capacity(&self) -> usize {
        self.cap
    }

    pub fn is_cuobject(&self) -> bool {
        matches!(self.inner, WindowInner::CuObject(_))
    }

    /// First `len` bytes. `len` must be at most the capacity.
    pub fn bytes_mut(&mut self, len: usize) -> &mut [u8] {
        assert!(len <= self.cap);
        match &mut self.inner {
            WindowInner::Nixl { ptr, .. } => unsafe { std::slice::from_raw_parts_mut(*ptr, len) },
            WindowInner::CuObject(window) => {
                window.bytes_mut(len).unwrap_or_else(|err| panic!("{err}"))
            }
        }
    }

    pub fn acquire_cuobject_token(&mut self, put: bool, len: usize) -> Result<String, String> {
        match &mut self.inner {
            WindowInner::CuObject(window) => window.acquire_token(put, len),
            WindowInner::Nixl { .. } => Err("NIXL window cannot mint a cuObject token".into()),
        }
    }

    pub fn release_cuobject_token(&mut self) -> Result<(), String> {
        match &mut self.inner {
            WindowInner::CuObject(window) => window.release_token(),
            WindowInner::Nixl { .. } => Ok(()),
        }
    }

    pub fn cuobject_has_token(&self) -> bool {
        match &self.inner {
            WindowInner::CuObject(window) => window.has_token(),
            WindowInner::Nixl { .. } => false,
        }
    }

    pub fn quarantine_cuobject(self) {
        if self.is_cuobject() {
            self.quarantine();
        }
    }

    /// Keep the SDK client or NIXL slab registration alive until process exit.
    pub(crate) fn quarantine(self) {
        match self.inner {
            WindowInner::CuObject(window) => crate::cuobject::quarantine(window),
            #[cfg(all(feature = "nixl", target_os = "linux"))]
            WindowInner::Nixl { _keep, .. } => std::mem::forget(_keep),
            #[cfg(not(all(feature = "nixl", target_os = "linux")))]
            WindowInner::Nixl { .. } => {}
        }
    }

    pub(crate) fn from_cuobject(window: crate::cuobject::HostWindow) -> Self {
        Self {
            cap: window.capacity(),
            inner: WindowInner::CuObject(window),
        }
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
    _keep: std::sync::Arc<native::Keep>,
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
///
/// The sequence is incompressible. `--compressibility` and `--dedupable`
/// start from this fill so the default payload bytes do not change.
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

/// Width of the block `--dedupable=false` stamps. Storage that deduplicates
/// on 4 KiB boundaries cannot collapse two objects once each block carries
/// its own index and offset.
pub const PAYLOAD_BLOCK: usize = 4096;

/// How object bytes are produced.
///
/// The default (`dedupable`, no compressibility, verify off) is
/// [`paint_payload`] once per buffer. That buffer is shared by every object
/// and is never rewritten on the request path. Any other mode is applied
/// before the timed section of a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PayloadSpec {
    pub dedupable: bool,
    /// `None` keeps the historical fill. `Some(0)` is that same fill.
    /// `Some(percent)` zeros that fraction of each 4 KiB block.
    pub compressibility: Option<u8>,
    pub verify: bool,
}

impl Default for PayloadSpec {
    fn default() -> Self {
        Self {
            dedupable: true,
            compressibility: None,
            verify: false,
        }
    }
}

impl PayloadSpec {
    /// True when every object is the bytes [`paint_payload`] wrote at startup.
    /// RDMA windows are already that pattern; do not fill them again.
    pub fn matches_startup_paint(self) -> bool {
        self.compressibility.unwrap_or(0) == 0
    }

    /// True when two objects must not share one buffer. The stamp runs before
    /// the request timer. HTTP then copies the buffer into the body `Bytes`,
    /// because a shared refcounted buffer cannot hold per-object bytes.
    pub fn needs_per_object(self) -> bool {
        self.verify || !self.dedupable
    }
}

/// Fill `buf` with the template every object starts from.
pub fn fill_template(buf: &mut [u8], spec: PayloadSpec) {
    paint_payload(buf);
    if let Some(percent) = spec.compressibility {
        apply_compressibility(buf, percent);
    }
}

/// Zero the leading `percent` of each 4 KiB block. The rest stays the
/// incompressible paint, so 0% is a no-op and 100% is a zero object.
pub fn apply_compressibility(buf: &mut [u8], percent: u8) {
    let percent = u32::from(percent.min(100));
    if percent == 0 {
        return;
    }
    for block in buf.chunks_mut(PAYLOAD_BLOCK) {
        let zero_len = (block.len() as u64 * u64::from(percent) / 100) as usize;
        block[..zero_len].fill(0);
    }
}

/// Write the object index and the block offset into the first 16 bytes of
/// each 4 KiB block. Bytes outside those headers are left alone, so a window
/// that already holds the template is not rewritten.
pub fn stamp_block_headers(buf: &mut [u8], object_index: u64) {
    let mut offset = 0usize;
    while offset < buf.len() {
        let block_len = (buf.len() - offset).min(PAYLOAD_BLOCK);
        let header = block_len.min(16);
        let mut raw = [0u8; 16];
        raw[..8].copy_from_slice(&object_index.to_le_bytes());
        raw[8..16].copy_from_slice(&(offset as u64).to_le_bytes());
        buf[offset..offset + header].copy_from_slice(&raw[..header]);
        offset += block_len;
    }
}

/// Mix the object index into every word so a GET can recompute the object.
///
/// `buf` must already be the template, with block headers applied when the
/// object is not dedupable. The mix is xor, so it is undone by a second
/// application; callers copy the template first instead of stamping twice.
pub fn stamp_verify(buf: &mut [u8], object_index: u64) {
    let mut offset = 0usize;
    while offset + 8 <= buf.len() {
        let mut word = u64::from_le_bytes(buf[offset..offset + 8].try_into().unwrap());
        word ^= verify_mix(object_index, offset as u64);
        buf[offset..offset + 8].copy_from_slice(&word.to_le_bytes());
        offset += 8;
    }
    if offset < buf.len() {
        let mixed = verify_mix(object_index, offset as u64).to_le_bytes();
        for (i, byte) in buf[offset..].iter_mut().enumerate() {
            *byte ^= mixed[i];
        }
    }
}

/// Pattern that cannot be a painted object. A GET that never writes the
/// window leaves this behind, and [`contents_match`] rejects it.
pub fn poison_payload(buf: &mut [u8]) {
    buf.fill(0xA5);
}

/// Build the bytes a PUT will send into `dst`.
///
/// `--verify` copies the template and rewrites the object, because the check
/// has to be a pure function of the key. `--dedupable=false` without verify
/// only restores and rewrites the 16-byte block headers. `dst` must already
/// hold the template in that case (true after startup paint, and again after
/// the previous object's headers are restored).
pub fn prepare_object_bytes(dst: &mut [u8], template: &[u8], spec: PayloadSpec, object_index: u64) {
    assert_eq!(dst.len(), template.len());
    if spec.verify {
        dst.copy_from_slice(template);
        if !spec.dedupable {
            stamp_block_headers(dst, object_index);
        }
        stamp_verify(dst, object_index);
        return;
    }
    if !spec.dedupable {
        restore_block_headers(dst, template);
        stamp_block_headers(dst, object_index);
    }
}

/// `got` is the object a GET produced. The expected bytes are the same
/// function [`prepare_object_bytes`] applies, recomputed without a second buffer.
pub fn contents_match(got: &[u8], template: &[u8], spec: PayloadSpec, object_index: u64) -> bool {
    if got.len() != template.len() {
        return false;
    }
    let mut offset = 0usize;
    while offset < got.len() {
        let end = (offset + 8).min(got.len());
        for index in offset..end {
            if got[index] != expected_byte(template, spec, object_index, index) {
                return false;
            }
        }
        offset = end;
    }
    true
}

fn restore_block_headers(dst: &mut [u8], template: &[u8]) {
    let mut offset = 0usize;
    while offset < dst.len() {
        let header = (dst.len() - offset).min(PAYLOAD_BLOCK).min(16);
        let end = offset + header;
        dst[offset..end].copy_from_slice(&template[offset..end]);
        offset += PAYLOAD_BLOCK;
    }
}

fn expected_byte(template: &[u8], spec: PayloadSpec, object_index: u64, index: usize) -> u8 {
    let mut byte = template[index];
    if !spec.dedupable {
        let within = index % PAYLOAD_BLOCK;
        if within < 16 {
            let block_off = (index - within) as u64;
            let mut raw = [0u8; 16];
            raw[..8].copy_from_slice(&object_index.to_le_bytes());
            raw[8..16].copy_from_slice(&block_off.to_le_bytes());
            byte = raw[within];
        }
    }
    if spec.verify {
        let word_off = index & !7;
        let mixed = verify_mix(object_index, word_off as u64).to_le_bytes();
        byte ^= mixed[index - word_off];
    }
    byte
}

/// Non-zero for every index and offset, so an unwritten template or a
/// poisoned window cannot compare equal.
fn verify_mix(object_index: u64, offset: u64) -> u64 {
    let mixed = object_index
        .wrapping_mul(0x9e37_79b9_7f4a_7c15)
        .wrapping_add(offset ^ 0x6a09_e667_f3bc_c909)
        .rotate_left(17)
        ^ 0xbf58_476d_1ce4_e5b9;
    if mixed == 0 {
        1
    } else {
        mixed
    }
}

pub fn open(concurrency: usize, window: u64, config: NixlConfig) -> Result<Engine, OpenError> {
    #[cfg(all(feature = "nixl", target_os = "linux"))]
    {
        native::open(concurrency, window, config)
    }
    #[cfg(not(all(feature = "nixl", target_os = "linux")))]
    {
        let _ = (concurrency, window, config);
        Err(OpenError::Stub)
    }
}

/// Register one host window per worker with the NVIDIA cuObject client SDK.
pub fn open_cuobject(
    concurrency: usize,
    window: u64,
) -> Result<Engine, crate::cuobject::OpenError> {
    let host = crate::cuobject::open(concurrency, window)?;
    Ok(engine_from_cuobject(host))
}

/// Test-only cuObject windows that do not load the NVIDIA SDK.
#[cfg(test)]
pub fn open_fake_cuobject(
    concurrency: usize,
    window: u64,
) -> Result<Engine, crate::cuobject::OpenError> {
    let host = crate::cuobject::open_fake(concurrency, window)?;
    Ok(engine_from_cuobject(host))
}

fn engine_from_cuobject(host: Vec<crate::cuobject::HostWindow>) -> Engine {
    Engine {
        agent_name: String::new(),
        metadata_b64: String::new(),
        windows: host.into_iter().map(Window::from_cuobject).collect(),
    }
}

#[cfg(all(feature = "nixl", target_os = "linux"))]
mod native {
    use super::{Engine, NixlConfig, OpenError, Window};
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    use nixl_sys::{
        Agent, AgentConfig, Backend, MemType, MemoryRegion, NixlDescriptor, OptArgs, Params,
        RegistrationHandle, ThreadSync,
    };
    use std::alloc::{alloc, dealloc, Layout};
    use std::sync::Arc;

    const HUGE_PAGE_SIZE: usize = 2 * 1024 * 1024;

    pub struct Keep {
        // Dropped first, while the agent and the slab are still alive.
        _registration: RegistrationHandle,
        _backend: Backend,
        _agent: Agent,
        slab: Slab,
    }

    // `Keep` is only shared via `Arc` to guarantee drop ordering (registration
    // before slab deallocation); no fields are accessed concurrently through `&Keep`.
    unsafe impl Send for Keep {}
    unsafe impl Sync for Keep {}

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

    pub fn open(concurrency: usize, window: u64, config: NixlConfig) -> Result<Engine, OpenError> {
        if nixl_sys::is_stub() {
            return Err(OpenError::Stub);
        }
        if concurrency == 0 || window == 0 {
            return Err(OpenError::Init(
                "concurrency and window size must be positive".into(),
            ));
        }
        if config.num_workers == 0 {
            return Err(OpenError::Init("nixl_workers must be positive".into()));
        }
        let window =
            usize::try_from(window).map_err(|_| OpenError::Init("window too large".into()))?;
        let total = concurrency
            .checked_mul(window)
            .ok_or_else(|| OpenError::Init("registered slab overflows".into()))?;

        let agent = create_agent(config).map_err(|err| OpenError::Init(err.to_string()))?;
        let params = Params::from(std::iter::empty::<(&str, &str)>())
            .map_err(|err| OpenError::Init(format!("UCX params: {err}")))?;
        let backend = agent
            .create_backend("UCX", &params)
            .map_err(|err| OpenError::Init(format!("UCX backend: {err}")))?;
        let mut opt = OptArgs::new().map_err(|err| OpenError::Init(format!("opt args: {err}")))?;
        opt.add_backend(&backend)
            .map_err(|err| OpenError::Init(format!("opt args backend: {err}")))?;

        // Align to 2 MiB when large enough so Transparent Huge Pages can back
        // the registered MR and reduce NIC MTT/TLB cache misses.
        let align = if total >= HUGE_PAGE_SIZE {
            HUGE_PAGE_SIZE
        } else {
            4096
        };
        let layout = Layout::from_size_align(total, align)
            .map_err(|err| OpenError::Init(format!("slab layout: {err}")))?;
        // Avoid redundant zero-fill: every window is painted before registration.
        let ptr = unsafe { alloc(layout) };
        if ptr.is_null() {
            return Err(OpenError::Init(format!(
                "could not allocate {total} bytes of host memory"
            )));
        }
        if total >= HUGE_PAGE_SIZE {
            // Best-effort THP hint; ignore failure when THP is disabled.
            unsafe {
                let _ = libc::madvise(ptr as *mut libc::c_void, total, libc::MADV_HUGEPAGE);
            }
        }
        let slab = Slab { ptr, layout };
        for index in 0..concurrency {
            let offset = index * window;
            let win_ptr = unsafe { ptr.add(offset) };
            let slice = unsafe { std::slice::from_raw_parts_mut(win_ptr, window) };
            super::paint_payload(slice);
        }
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

        let agent_name = agent.name();
        let keep = Arc::new(Keep {
            _registration: registration,
            _backend: backend,
            _agent: agent,
            slab,
        });
        let mut windows = Vec::with_capacity(concurrency);
        for index in 0..concurrency {
            let offset = index * window;
            let win_ptr = unsafe { ptr.add(offset) };
            windows.push(Window {
                cap: window,
                inner: super::WindowInner::Nixl {
                    addr: win_ptr as u64,
                    ptr: win_ptr,
                    _keep: Arc::clone(&keep),
                },
            });
        }

        Ok(Engine {
            agent_name,
            metadata_b64: STANDARD.encode(metadata),
            windows,
            _keep: keep,
        })
    }

    fn create_agent(nixl: NixlConfig) -> Result<Agent, nixl_sys::NixlError> {
        // The server finishes the UCX handshake only while this process
        // progresses its worker. Agent::new enables that thread; the
        // configured path has to ask for it.
        let name = agent_name();
        let num_workers = u32::try_from(nixl.num_workers).unwrap_or(u32::MAX);
        let mut config = AgentConfig {
            enable_prog_thread: true,
            enable_listen_thread: false,
            thread_sync: ThreadSync::Rw,
            num_workers,
            pthr_delay_us: nixl.pthr_delay_us,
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
        let err = match open(2, 1024 * 1024, NixlConfig::default()) {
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

    #[test]
    fn nixl_config_defaults_to_low_latency_single_worker() {
        let cfg = NixlConfig::default();
        assert_eq!(cfg.num_workers, 1);
        assert_eq!(cfg.pthr_delay_us, 0);
    }

    #[test]
    fn default_template_is_the_historical_paint() {
        let spec = PayloadSpec::default();
        assert!(spec.matches_startup_paint());
        assert!(!spec.needs_per_object());
        let mut painted = vec![0u8; 64];
        let mut filled = vec![0u8; 64];
        paint_payload(&mut painted);
        fill_template(&mut filled, spec);
        assert_eq!(painted, filled);
        fill_template(
            &mut filled,
            PayloadSpec {
                compressibility: Some(0),
                ..spec
            },
        );
        assert_eq!(painted, filled);
    }

    #[test]
    fn compressibility_zeros_a_prefix_of_each_block_once() {
        let mut all = vec![1u8; PAYLOAD_BLOCK * 2];
        apply_compressibility(&mut all, 100);
        assert!(all.iter().all(|byte| *byte == 0));

        let mut painted = vec![0u8; PAYLOAD_BLOCK * 2];
        paint_payload(&mut painted);
        let mut half = painted.clone();
        apply_compressibility(&mut half, 50);
        let zero_len = PAYLOAD_BLOCK / 2;
        assert!(half[..zero_len].iter().all(|byte| *byte == 0));
        assert_eq!(
            &half[zero_len..PAYLOAD_BLOCK],
            &painted[zero_len..PAYLOAD_BLOCK]
        );
        assert!(half[PAYLOAD_BLOCK..PAYLOAD_BLOCK + zero_len]
            .iter()
            .all(|byte| *byte == 0));
        assert_eq!(
            &half[PAYLOAD_BLOCK + zero_len..],
            &painted[PAYLOAD_BLOCK + zero_len..]
        );
        // 0% does not touch the paint.
        let mut untouched = painted.clone();
        apply_compressibility(&mut untouched, 0);
        assert_eq!(untouched, painted);
    }

    #[test]
    fn dedup_stamp_touches_only_block_headers() {
        let mut template = vec![0u8; PAYLOAD_BLOCK + 32];
        paint_payload(&mut template);
        let mut first = template.clone();
        let mut second = template.clone();
        stamp_block_headers(&mut first, 1);
        stamp_block_headers(&mut second, 2);
        assert_ne!(&first[..8], &second[..8]);
        assert_eq!(&first[..8], &1u64.to_le_bytes());
        assert_eq!(&first[8..16], &0u64.to_le_bytes());
        assert_eq!(&second[8..16], &0u64.to_le_bytes());
        assert_eq!(&first[16..PAYLOAD_BLOCK], &template[16..PAYLOAD_BLOCK]);
        assert_eq!(&second[16..PAYLOAD_BLOCK], &template[16..PAYLOAD_BLOCK]);
        // The next block carries its own offset and leaves the tail alone.
        assert_eq!(
            &first[PAYLOAD_BLOCK..PAYLOAD_BLOCK + 8],
            &1u64.to_le_bytes()
        );
        assert_eq!(
            &first[PAYLOAD_BLOCK + 8..PAYLOAD_BLOCK + 16],
            &(PAYLOAD_BLOCK as u64).to_le_bytes()
        );
        assert_eq!(
            &first[PAYLOAD_BLOCK + 16..],
            &template[PAYLOAD_BLOCK + 16..]
        );

        let spec = PayloadSpec {
            dedupable: false,
            compressibility: None,
            verify: false,
        };
        let mut again = first.clone();
        prepare_object_bytes(&mut again, &template, spec, 7);
        let mut expect = template.clone();
        stamp_block_headers(&mut expect, 7);
        assert_eq!(again, expect);
    }

    #[test]
    fn verify_stamp_rejects_poison_and_a_wrong_key() {
        let spec = PayloadSpec {
            dedupable: true,
            compressibility: Some(25),
            verify: true,
        };
        let mut template = vec![0u8; 100];
        fill_template(&mut template, spec);
        let mut object = template.clone();
        prepare_object_bytes(&mut object, &template, spec, 9);
        assert!(contents_match(&object, &template, spec, 9));
        assert!(!contents_match(&template, &template, spec, 9));
        assert!(!contents_match(&object, &template, spec, 10));
        object[40] ^= 0x01;
        assert!(!contents_match(&object, &template, spec, 9));

        let mut poisoned = template.clone();
        poison_payload(&mut poisoned);
        assert!(poisoned.iter().all(|byte| *byte == 0xA5));
        assert!(!contents_match(&poisoned, &template, spec, 9));

        // Non-dedupable verify still round-trips, and two keys differ.
        let unique = PayloadSpec {
            dedupable: false,
            ..spec
        };
        let mut left = template.clone();
        let mut right = template.clone();
        prepare_object_bytes(&mut left, &template, unique, 1);
        prepare_object_bytes(&mut right, &template, unique, 2);
        assert_ne!(left, right);
        assert!(contents_match(&left, &template, unique, 1));
        assert!(contents_match(&right, &template, unique, 2));
        assert!(!contents_match(&left, &template, unique, 2));
    }
}
