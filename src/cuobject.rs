//! NVIDIA cuObject host-memory windows.
//!
//! The Linux `cuobject` feature opens `libcuobjclient`, maps host DRAM with
//! mmap, and registers each window with `cuMemObjGetDescriptor`. Tokens come
//! from `cuMemObjGetRDMAToken` and travel as `x-amz-rdma-token`. No GPU is
//! required. Without the feature, `open` fails before any S3 request.

use std::fmt;

/// One registered host window. Tokens stay with the window until the transfer
/// is confirmed complete or DMA is proven never to have started.
pub struct HostWindow {
    ptr: *mut u8,
    cap: usize,
    inner: Inner,
}

enum Inner {
    #[cfg(all(feature = "cuobject", target_os = "linux"))]
    Native(native::NativeWindow),
    #[cfg(test)]
    Fake(fake::FakeWindow),
}

unsafe impl Send for HostWindow {}

impl HostWindow {
    pub fn capacity(&self) -> usize {
        self.cap
    }

    pub fn bytes_mut(&mut self, len: usize) -> Result<&mut [u8], String> {
        if self.has_token() {
            return Err("cuObject window still exposed".into());
        }
        if len > self.cap {
            return Err("cuObject window is smaller than the object".into());
        }
        Ok(unsafe { std::slice::from_raw_parts_mut(self.ptr, len) })
    }

    pub fn acquire_token(&mut self, put: bool, len: usize) -> Result<String, String> {
        match &mut self.inner {
            #[cfg(all(feature = "cuobject", target_os = "linux"))]
            Inner::Native(window) => window.acquire_token(put, len),
            #[cfg(test)]
            Inner::Fake(window) => window.acquire_token(put, len),
            #[cfg(not(any(all(feature = "cuobject", target_os = "linux"), test)))]
            _ => {
                let _ = (put, len);
                Err("cuObject is not linked".into())
            }
        }
    }

    pub fn release_token(&mut self) -> Result<(), String> {
        match &mut self.inner {
            #[cfg(all(feature = "cuobject", target_os = "linux"))]
            Inner::Native(window) => window.release_token(),
            #[cfg(test)]
            Inner::Fake(window) => window.release_token(),
            #[cfg(not(any(all(feature = "cuobject", target_os = "linux"), test)))]
            _ => Err("cuObject is not linked".into()),
        }
    }

    pub fn has_token(&self) -> bool {
        match &self.inner {
            #[cfg(all(feature = "cuobject", target_os = "linux"))]
            Inner::Native(window) => window.has_token(),
            #[cfg(test)]
            Inner::Fake(window) => window.has_token(),
            #[cfg(not(any(all(feature = "cuobject", target_os = "linux"), test)))]
            _ => false,
        }
    }
}

/// Keep an uncertain window and its token until the process exits.
pub fn quarantine(window: HostWindow) {
    QUARANTINE
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .push(window);
}

static QUARANTINE: std::sync::Mutex<Vec<HostWindow>> = std::sync::Mutex::new(Vec::new());

#[derive(Debug)]
pub enum OpenError {
    Stub,
    Init(String),
}

impl fmt::Display for OpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stub => write!(
                f,
                "cuObject is not linked (stub build). Refusing to send RDMA traffic. \
                 On Linux, install the NVIDIA cuObject client SDK (libcuobjclient, \
                 not libcuobjserver), cuFile, libibverbs headers, and CUDA headers, \
                 set CUOBJCLIENT_ROOT and CUDA_HOME, then run \
                 scripts/build-cuobject.sh --release. CUDA headers do not mean a \
                 GPU is required; this path registers host memory. --transport http \
                 does not use cuObject and can run this binary as-is."
            ),
            Self::Init(message) => write!(
                f,
                "cuObject initialization failed ({message}). No requests were sent."
            ),
        }
    }
}

impl std::error::Error for OpenError {}

pub fn open(concurrency: usize, window: u64) -> Result<Vec<HostWindow>, OpenError> {
    #[cfg(all(feature = "cuobject", target_os = "linux"))]
    {
        native::open(concurrency, window)
    }
    #[cfg(not(all(feature = "cuobject", target_os = "linux")))]
    {
        let _ = (concurrency, window);
        Err(OpenError::Stub)
    }
}

/// Test-only host windows that mint a deterministic token without the SDK.
#[cfg(test)]
pub fn open_fake(concurrency: usize, window: u64) -> Result<Vec<HostWindow>, OpenError> {
    fake::open(concurrency, window)
}

/// Whether a finished exchange may release the token and reuse the window.
///
/// Confirmed RDMA receipts prove the transfer completed. A request that never
/// left the client proves DMA never started. Timeouts, missing receipts, and
/// any other uncertain result keep the token and the registered window.
pub fn token_may_release(request_sent: bool, confirmed_receipt: bool) -> bool {
    !request_sent || confirmed_receipt
}

#[cfg(all(feature = "cuobject", target_os = "linux"))]
mod native {
    use super::{HostWindow, Inner, OpenError};
    use std::ffi::CStr;
    use std::os::raw::{c_char, c_int};
    use std::sync::Arc;

    #[repr(C)]
    struct ClientOpaque {
        _private: [u8; 0],
    }
    #[repr(C)]
    struct WindowOpaque {
        _private: [u8; 0],
    }

    extern "C" {
        fn s3wrk_cuobj_client_open(
            out: *mut *mut ClientOpaque,
            err: *mut c_char,
            err_len: usize,
        ) -> c_int;
        fn s3wrk_cuobj_client_close(client: *mut ClientOpaque);
        fn s3wrk_cuobj_register(
            client: *mut ClientOpaque,
            size: usize,
            out: *mut *mut WindowOpaque,
            err: *mut c_char,
            err_len: usize,
        ) -> c_int;
        fn s3wrk_cuobj_window_close(window: *mut WindowOpaque);
        fn s3wrk_cuobj_data(window: *mut WindowOpaque, len: *mut usize) -> *mut u8;
        fn s3wrk_cuobj_acquire(
            window: *mut WindowOpaque,
            length: usize,
            for_get: c_int,
            token: *mut *const c_char,
            token_len: *mut usize,
            err: *mut c_char,
            err_len: usize,
        ) -> c_int;
        fn s3wrk_cuobj_has_token(window: *mut WindowOpaque) -> c_int;
        fn s3wrk_cuobj_release(
            window: *mut WindowOpaque,
            err: *mut c_char,
            err_len: usize,
        ) -> c_int;
    }

    struct Client {
        raw: *mut ClientOpaque,
    }

    unsafe impl Send for Client {}
    unsafe impl Sync for Client {}

    impl Drop for Client {
        fn drop(&mut self) {
            if !self.raw.is_null() {
                unsafe { s3wrk_cuobj_client_close(self.raw) };
                self.raw = std::ptr::null_mut();
            }
        }
    }

    pub struct NativeWindow {
        raw: *mut WindowOpaque,
        client: Arc<Client>,
        released_failed: bool,
    }

    unsafe impl Send for NativeWindow {}

    impl NativeWindow {
        pub(super) fn acquire_token(&mut self, put: bool, len: usize) -> Result<String, String> {
            let mut err = [0 as c_char; 512];
            let mut token: *const c_char = std::ptr::null();
            let mut token_len = 0usize;
            let rc = unsafe {
                s3wrk_cuobj_acquire(
                    self.raw,
                    len,
                    if put { 0 } else { 1 },
                    &mut token,
                    &mut token_len,
                    err.as_mut_ptr(),
                    err.len(),
                )
            };
            if rc != 0 {
                return Err(err_text(&err));
            }
            if token.is_null() || token_len == 0 {
                return Err("cuObject returned an empty token".into());
            }
            let bytes = unsafe { std::slice::from_raw_parts(token as *const u8, token_len) };
            String::from_utf8(bytes.to_vec()).map_err(|_| "cuObject token is not UTF-8".into())
        }

        pub(super) fn release_token(&mut self) -> Result<(), String> {
            let mut err = [0 as c_char; 512];
            let rc = unsafe { s3wrk_cuobj_release(self.raw, err.as_mut_ptr(), err.len()) };
            if rc != 0 {
                self.released_failed = true;
                return Err(err_text(&err));
            }
            Ok(())
        }

        pub(super) fn has_token(&self) -> bool {
            // The SDK may consume the token pointer even on a failed release.
            self.released_failed || unsafe { s3wrk_cuobj_has_token(self.raw) != 0 }
        }
    }

    impl Drop for NativeWindow {
        fn drop(&mut self) {
            if self.raw.is_null() {
                return;
            }
            let keep = self.has_token();
            unsafe { s3wrk_cuobj_window_close(self.raw) };
            self.raw = std::ptr::null_mut();
            if keep {
                // Native close leaked the mapping. Keep the client alive too.
                std::mem::forget(Arc::clone(&self.client));
            }
        }
    }

    pub fn open(concurrency: usize, window: u64) -> Result<Vec<HostWindow>, OpenError> {
        if concurrency == 0 || window == 0 {
            return Err(OpenError::Init(
                "concurrency and window size must be positive".into(),
            ));
        }
        let window =
            usize::try_from(window).map_err(|_| OpenError::Init("window too large".into()))?;
        let mut err = [0 as c_char; 512];
        let mut raw = std::ptr::null_mut();
        let rc = unsafe { s3wrk_cuobj_client_open(&mut raw, err.as_mut_ptr(), err.len()) };
        if rc != 0 || raw.is_null() {
            return Err(OpenError::Init(err_text(&err)));
        }
        let client = Arc::new(Client { raw });
        let mut windows = Vec::with_capacity(concurrency);
        for _ in 0..concurrency {
            let mut raw_window = std::ptr::null_mut();
            let rc = unsafe {
                s3wrk_cuobj_register(
                    client.raw,
                    window,
                    &mut raw_window,
                    err.as_mut_ptr(),
                    err.len(),
                )
            };
            if rc != 0 || raw_window.is_null() {
                return Err(OpenError::Init(err_text(&err)));
            }
            let mut len = 0usize;
            let ptr = unsafe { s3wrk_cuobj_data(raw_window, &mut len) };
            if ptr.is_null() || len < window {
                unsafe { s3wrk_cuobj_window_close(raw_window) };
                return Err(OpenError::Init(
                    "cuObject registration returned an empty host window".into(),
                ));
            }
            let slice = unsafe { std::slice::from_raw_parts_mut(ptr, window) };
            crate::engine::paint_payload(slice);
            windows.push(HostWindow {
                ptr,
                cap: window,
                inner: Inner::Native(NativeWindow {
                    raw: raw_window,
                    client: Arc::clone(&client),
                    released_failed: false,
                }),
            });
        }
        // Keep the client Arc in every window. Dropping this local clone is fine.
        drop(client);
        Ok(windows)
    }

    fn err_text(err: &[c_char]) -> String {
        unsafe { CStr::from_ptr(err.as_ptr()) }
            .to_string_lossy()
            .into_owned()
    }
}

#[cfg(test)]
mod fake {
    use super::{HostWindow, Inner, OpenError};

    pub struct FakeWindow {
        buf: Vec<u8>,
        token: Option<String>,
        seq: u64,
    }

    impl FakeWindow {
        pub(super) fn acquire_token(&mut self, put: bool, len: usize) -> Result<String, String> {
            if self.token.is_some() {
                return Err("invalid cuObject token request".into());
            }
            if len == 0 || len > self.buf.len() {
                return Err("invalid cuObject token request".into());
            }
            self.seq += 1;
            let token = format!(
                "s3wrk-fake:{}:{}:{}",
                len,
                if put { "put" } else { "get" },
                self.seq
            );
            self.token = Some(token.clone());
            Ok(token)
        }

        pub(super) fn release_token(&mut self) -> Result<(), String> {
            self.token = None;
            Ok(())
        }

        pub(super) fn has_token(&self) -> bool {
            self.token.is_some()
        }
    }

    pub fn open(concurrency: usize, window: u64) -> Result<Vec<HostWindow>, OpenError> {
        if concurrency == 0 || window == 0 {
            return Err(OpenError::Init(
                "concurrency and window size must be positive".into(),
            ));
        }
        let window =
            usize::try_from(window).map_err(|_| OpenError::Init("window too large".into()))?;
        let mut windows = Vec::with_capacity(concurrency);
        for _ in 0..concurrency {
            let mut buf = vec![0u8; window];
            crate::engine::paint_payload(&mut buf);
            let ptr = buf.as_mut_ptr();
            windows.push(HostWindow {
                ptr,
                cap: window,
                inner: Inner::Fake(FakeWindow {
                    buf,
                    token: None,
                    seq: 0,
                }),
            });
        }
        Ok(windows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stub_build_refuses_cuobject_before_it_could_send() {
        if cfg!(all(feature = "cuobject", target_os = "linux")) {
            return;
        }
        let err = match open(2, 1024 * 1024) {
            Err(err) => err,
            Ok(_) => panic!("stub build returned cuObject windows"),
        };
        let text = err.to_string();
        assert!(text.contains("stub"), "{text}");
        assert!(text.contains("libcuobjclient"), "{text}");
        assert!(text.contains("host memory"), "{text}");
        assert!(
            text.contains("Refusing") || text.contains("No requests"),
            "{text}"
        );
    }

    #[test]
    fn token_release_requires_a_receipt_or_an_unsent_request() {
        assert!(token_may_release(false, false));
        assert!(token_may_release(true, true));
        assert!(!token_may_release(true, false));
    }

    #[test]
    fn fake_windows_mint_and_release_tokens() {
        let mut windows = open_fake(1, 4096).unwrap();
        let window = &mut windows[0];
        window.bytes_mut(16).unwrap()[0] = 7;
        let token = window.acquire_token(true, 16).unwrap();
        assert!(token.starts_with("s3wrk-fake:16:put:"), "{token}");
        assert!(window.has_token());
        assert!(window.bytes_mut(16).is_err());
        window.release_token().unwrap();
        assert!(!window.has_token());
        let get = window.acquire_token(false, 16).unwrap();
        assert!(get.contains(":get:"), "{get}");
        window.release_token().unwrap();
    }
}
