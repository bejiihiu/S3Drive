// read-only in-memory winfsp spike.
//
// fixture tree (upper-case, case-insensitive lookup):
//   \                       (root dir)
//   \HELLO.TXT              "hello from the winfsp bridge spike\n..."
//   \DOCS\                  (dir)
//   \DOCS\README.TXT       "# spike readme\n..."
//
// what this proves and does not prove:
// - AsyncFileSystemContext::spawn_task -> separate multi_thread tokio runtime
//   serves read/read_directory through the async vtable (STATUS_PENDING path)
// - mandatory sync callbacks (get_security_by_name/open/close) never touch
//   block_on: get_security_by_name hops to the runtime over a bounded
//   mpsc + oneshot and the dispatcher thread parks on the reply channel
// - open() is served from the static table directly (no hop) to show both
//   shapes side by side; a real adapter would route open/create through the
//   same bridge channel before touching storage
//
// run:
//   winfsp-bridge-spike.exe Z:            mount, park forever (ctrl+c kills)
//   winfsp-bridge-spike.exe Z: --selftest mount, list+read via std::fs, unmount

#![deny(unsafe_op_in_unsafe_fn)]

use std::ffi::{OsStr, c_void};
use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::{Notify, mpsc, oneshot};
use widestring::U16CStr;
use windows::Win32::Foundation::{
    HLOCAL, LocalFree, STATUS_ACCESS_DENIED, STATUS_BUFFER_OVERFLOW, STATUS_END_OF_FILE,
    STATUS_NOT_A_DIRECTORY, STATUS_OBJECT_NAME_NOT_FOUND, STATUS_OBJECT_PATH_NOT_FOUND,
};
use windows::Win32::Security::Authorization::{
    ConvertStringSecurityDescriptorToSecurityDescriptorW, SDDL_REVISION_1,
};
use windows::Win32::Security::{GetSecurityDescriptorLength, PSECURITY_DESCRIPTOR};
use windows::core::PCWSTR;
use winfsp::FspError;
use winfsp::filesystem::{
    AsyncFileSystemContext, DirInfo, DirMarker, FileInfo, FileSecurity, FileSystemContext,
    OpenFileInfo, VolumeInfo, WideNameInfo,
};
use winfsp::host::{DebugMode, FileSystemHost, FileSystemParams, FineGuard, VolumeParams};

const FILE_ATTRIBUTE_DIRECTORY: u32 = 0x10;
const FILE_ATTRIBUTE_ARCHIVE: u32 = 0x20;

const FIXED_FILETIME: u64 = 132_223_104_000_000_000; // 2020-01-01, fixture times
const SECTOR_SIZE: u64 = 512;

// ntstatus constants straight from the windows crate, no hand-typed hex
fn nt(status: windows::Win32::Foundation::NTSTATUS) -> FspError {
    FspError::NTSTATUS(status.0)
}

fn align_up(size: u64) -> u64 {
    size.div_ceil(SECTOR_SIZE) * SECTOR_SIZE
}

// one fixture node. stored paths are upper-case, no leading backslash, root = ""
struct Node {
    path: &'static str,
    is_dir: bool,
    data: &'static [u8],
}

static NODES: &[Node] = &[
    Node {
        path: "",
        is_dir: true,
        data: b"",
    },
    Node {
        path: "HELLO.TXT",
        is_dir: false,
        data: b"hello from the winfsp bridge spike\nsecond line, still read-only\n",
    },
    Node {
        path: "DOCS",
        is_dir: true,
        data: b"",
    },
    Node {
        path: "DOCS\\README.TXT",
        is_dir: false,
        data: b"# spike readme\nread-only volume: create/write are denied\n",
    },
];

fn norm_path(raw: &str) -> String {
    raw.trim_start_matches('\\')
        .replace('/', "\\")
        .trim_end_matches('\\')
        .to_ascii_uppercase()
}

fn find_node(norm: &str) -> Option<usize> {
    NODES.iter().position(|n| n.path == norm)
}

fn parent_of(norm: &str) -> Option<&str> {
    norm.rfind('\\').map(|i| &norm[..i])
}

fn base_name(norm: &str) -> &str {
    norm.rsplit('\\').next().unwrap_or(norm)
}

fn node_info(idx: usize) -> FileInfo {
    let node = &NODES[idx];
    let size = if node.is_dir { 0 } else { node.data.len() as u64 };
    FileInfo {
        file_attributes: if node.is_dir {
            FILE_ATTRIBUTE_DIRECTORY
        } else {
            FILE_ATTRIBUTE_ARCHIVE
        },
        reparse_tag: 0,
        allocation_size: align_up(size),
        file_size: size,
        creation_time: FIXED_FILETIME,
        last_access_time: FIXED_FILETIME,
        last_write_time: FIXED_FILETIME,
        change_time: FIXED_FILETIME,
        index_number: idx as u64 + 1,
        hard_links: 0,
        ea_size: 0,
    }
}

// sddl -> self-relative descriptor bytes, once at startup on the main thread.
// same default string the upstream memfs example ships for its root.
fn default_security_descriptor() -> Vec<u8> {
    let sddl = "O:BAG:BAD:P(A;;FA;;;SY)(A;;FA;;;BA)(A;;FA;;;WD)";
    let wide: Vec<u16> = sddl.encode_utf16().chain(std::iter::once(0)).collect();
    let mut descriptor = PSECURITY_DESCRIPTOR::default();
    let mut size = 0u32;
    unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            PCWSTR(wide.as_ptr()),
            SDDL_REVISION_1,
            &mut descriptor,
            Some(&mut size),
        )
        .expect("sddl conversion must work for the spike fixture");
    }
    assert!(!descriptor.0.is_null(), "sddl conversion returned null");
    let len = unsafe { GetSecurityDescriptorLength(descriptor) } as usize;
    let bytes = unsafe { std::slice::from_raw_parts(descriptor.0 as *const u8, len) }.to_vec();
    unsafe {
        let _ = LocalFree(Some(HLOCAL(descriptor.0)));
    }
    bytes
}

// --- the tokio bridge -------------------------------------------------------

struct Bridge {
    handle: tokio::runtime::Handle,
    tx: mpsc::Sender<(String, oneshot::Sender<Option<usize>>)>,
    shutdown: Arc<Notify>,
    closed: AtomicBool,
}

impl Bridge {
    fn spawn(runtime: &tokio::runtime::Runtime) -> Arc<Self> {
        let (tx, mut rx) = mpsc::channel::<(String, oneshot::Sender<Option<usize>>)>(64);
        let shutdown = Arc::new(Notify::new());
        let bridge = Arc::new(Self {
            handle: runtime.handle().clone(),
            tx,
            shutdown: shutdown.clone(),
            closed: AtomicBool::new(false),
        });
        let task_shutdown = shutdown.clone();
        bridge.handle.spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = task_shutdown.notified() => break,
                    req = rx.recv() => match req {
                        Some((name, reply)) => {
                            let id = find_node(&name);
                            let _ = reply.send(id);
                        }
                        None => break,
                    },
                }
            }
        });
        bridge
    }

    fn shutdown(&self) {
        self.closed.store(true, Ordering::Release);
        self.shutdown.notify_waiters();
    }

    // sync side: park this (dispatcher) thread on the channels, never block_on.
    // callers must not be on a tokio worker thread, dispatcher threads are not.
    fn lookup(&self, norm: &str) -> Option<usize> {
        if self.closed.load(Ordering::Acquire) {
            return find_node(norm);
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        if self.tx.blocking_send((norm.to_owned(), reply_tx)).is_err() {
            return find_node(norm);
        }
        match reply_rx.blocking_recv() {
            Ok(id) => {
                // first hit proves the hop really happened (not the fallback)
                static HOP_LOGGED: AtomicBool = AtomicBool::new(false);
                if !HOP_LOGGED.swap(true, Ordering::Relaxed) {
                    eprintln!(
                        "[spike] bridge hop: dispatcher -> tokio worker -> reply, name={norm}"
                    );
                }
                id
            }
            Err(_) => find_node(norm),
        }
    }
}

// --- filesystem context -----------------------------------------------------

struct SpikeContext {
    bridge: Arc<Bridge>,
    // kept alive for the host lifetime; dropping it drops the runtime
    _runtime: tokio::runtime::Runtime,
    security: Vec<u8>,
}

#[derive(Clone, Copy)]
struct SpikeHandle(usize);

// buffer alignment gets sampled exactly once, see B3 notes in the spike doc
static ALIGN_LOGGED: AtomicBool = AtomicBool::new(false);
fn log_buffer_alignment(buffer: &[u8]) {
    if !ALIGN_LOGGED.swap(true, Ordering::Relaxed) {
        eprintln!(
            "[spike] read/write buffer ptr={:#x} align16={} len={}",
            buffer.as_ptr() as usize,
            (buffer.as_ptr() as usize) % 16 == 0,
            buffer.len()
        );
    }
}

impl SpikeContext {
    fn node_idx(&self, ctx: &SpikeHandle) -> usize {
        ctx.0
    }
}

impl FileSystemContext for SpikeContext {
    type FileContext = SpikeHandle;

    fn get_security_by_name(
        &self,
        file_name: &U16CStr,
        security_descriptor: Option<&mut [c_void]>,
        reparse_point_resolver: impl FnOnce(&U16CStr) -> Option<FileSecurity>,
    ) -> winfsp::Result<FileSecurity> {
        let norm = norm_path(&String::from_utf16_lossy(file_name.as_slice()));
        // the one mandatory callback that hops to tokio in this spike
        let idx = match self.bridge.lookup(&norm) {
            Some(id) => id,
            None => {
                if let Some(sec) = reparse_point_resolver(file_name) {
                    return Ok(sec);
                }
                return Err(match parent_of(&norm) {
                    Some(parent) if find_node(parent).is_none() => {
                        nt(STATUS_OBJECT_PATH_NOT_FOUND)
                    }
                    _ => nt(STATUS_OBJECT_NAME_NOT_FOUND),
                });
            }
        };
        let attributes = node_info(idx).file_attributes;
        let size = self.security.len() as u64;
        if let Some(buffer) = security_descriptor {
            if (buffer.len() as u64) >= size {
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        self.security.as_ptr(),
                        buffer.as_mut_ptr() as *mut u8,
                        self.security.len(),
                    );
                }
            }
        }
        Ok(FileSecurity {
            reparse: false,
            sz_security_descriptor: size,
            attributes,
        })
    }

    fn open(
        &self,
        file_name: &U16CStr,
        _create_options: u32,
        _granted_access: u32,
        file_info: &mut OpenFileInfo,
    ) -> winfsp::Result<Self::FileContext> {
        // deliberately no bridge hop here: static table, sync lookup only.
        // the bridge path is proven in get_security_by_name above.
        let norm = norm_path(&String::from_utf16_lossy(file_name.as_slice()));
        let idx = find_node(&norm).ok_or_else(|| match parent_of(&norm) {
            Some(parent) if find_node(parent).is_none() => nt(STATUS_OBJECT_PATH_NOT_FOUND),
            _ => nt(STATUS_OBJECT_NAME_NOT_FOUND),
        })?;
        *file_info.as_mut() = node_info(idx);
        let mut normalized: Vec<u16> = "\\".encode_utf16().collect();
        normalized.extend(NODES[idx].path.encode_utf16());
        if idx == 0 {
            normalized = "\\".encode_utf16().collect();
        }
        file_info.set_normalized_name(&normalized, Some(b'\\' as u16));
        Ok(SpikeHandle(idx))
    }

    fn close(&self, _context: Self::FileContext) {}

    fn create(
        &self,
        _file_name: &U16CStr,
        _create_options: u32,
        _granted_access: u32,
        _file_attributes: u32,
        _security_descriptor: Option<&[c_void]>,
        _allocation_size: u64,
        _extra_buffer: Option<&[u8]>,
        _extra_buffer_is_reparse_point: bool,
        _file_info: &mut OpenFileInfo,
    ) -> winfsp::Result<Self::FileContext> {
        Err(nt(STATUS_ACCESS_DENIED))
    }

    fn write(
        &self,
        _context: &Self::FileContext,
        _buffer: &[u8],
        _offset: u64,
        _write_to_eof: bool,
        _constrained_io: bool,
        _file_info: &mut FileInfo,
    ) -> winfsp::Result<u32> {
        Err(nt(STATUS_ACCESS_DENIED))
    }

    fn get_file_info(
        &self,
        context: &Self::FileContext,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        *file_info = node_info(self.node_idx(context));
        Ok(())
    }

    fn flush(
        &self,
        context: Option<&Self::FileContext>,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        if let Some(ctx) = context {
            *file_info = node_info(self.node_idx(ctx));
        }
        Ok(())
    }

    fn get_security(
        &self,
        _context: &Self::FileContext,
        security_descriptor: Option<&mut [c_void]>,
    ) -> winfsp::Result<u64> {
        let size = self.security.len() as u64;
        if let Some(buffer) = security_descriptor {
            if (buffer.len() as u64) < size {
                return Err(nt(STATUS_BUFFER_OVERFLOW));
            }
            unsafe {
                std::ptr::copy_nonoverlapping(
                    self.security.as_ptr(),
                    buffer.as_mut_ptr() as *mut u8,
                    self.security.len(),
                );
            }
        }
        Ok(size)
    }

    fn read(
        &self,
        context: &Self::FileContext,
        buffer: &mut [u8],
        offset: u64,
    ) -> winfsp::Result<u32> {
        let node = &NODES[self.node_idx(context)];
        if node.is_dir {
            return Err(nt(STATUS_NOT_A_DIRECTORY));
        }
        if offset >= node.data.len() as u64 {
            return Err(nt(STATUS_END_OF_FILE));
        }
        let end = (offset + buffer.len() as u64).min(node.data.len() as u64);
        let len = (end - offset) as usize;
        buffer[..len].copy_from_slice(&node.data[offset as usize..offset as usize + len]);
        Ok(len as u32)
    }

    fn read_directory(
        &self,
        context: &Self::FileContext,
        _pattern: Option<&U16CStr>,
        marker: DirMarker<'_>,
        buffer: &mut [u8],
    ) -> winfsp::Result<u32> {
        let dir_idx = self.node_idx(context);
        let dir_path = NODES[dir_idx].path;
        assert!(NODES[dir_idx].is_dir, "read_directory on a file");

        // full ordered sequence for this dir, dots first (not for root)
        let mut entries: Vec<(Vec<u16>, FileInfo)> = Vec::new();
        if !dir_path.is_empty() {
            entries.push((".".encode_utf16().collect(), node_info(dir_idx)));
            let parent_idx = find_node(parent_of(dir_path).unwrap_or("")).unwrap_or(0);
            entries.push(("..".encode_utf16().collect(), node_info(parent_idx)));
        }
        for (i, node) in NODES.iter().enumerate() {
            if i == dir_idx || node.path.is_empty() {
                continue;
            }
            if parent_of(node.path).unwrap_or("") == dir_path {
                entries.push((
                    base_name(node.path).encode_utf16().collect(),
                    node_info(i),
                ));
            }
        }

        let start = match marker.inner_as_cstr() {
            None => 0,
            Some(m) => {
                let m = String::from_utf16_lossy(m.as_slice()).to_ascii_uppercase();
                entries
                    .iter()
                    .position(|(name, _)| {
                        String::from_utf16_lossy(name).to_ascii_uppercase() == m
                    })
                    .map(|p| p + 1)
                    .unwrap_or(0)
            }
        };

        let mut cursor = 0u32;
        let mut dir_info: DirInfo<255> = DirInfo::new();
        for (name, info) in entries.iter().skip(start) {
            dir_info.reset();
            *dir_info.file_info_mut() = info.clone();
            dir_info.set_name_raw(name.as_slice())?;
            if !dir_info.append_to_buffer(buffer, &mut cursor) {
                return Ok(cursor);
            }
        }
        DirInfo::<255>::finalize_buffer(buffer, &mut cursor);
        Ok(cursor)
    }

    fn get_dir_info_by_name(
        &self,
        context: &Self::FileContext,
        file_name: &U16CStr,
        out_dir_info: &mut DirInfo,
    ) -> winfsp::Result<()> {
        let dir_path = NODES[self.node_idx(context)].path;
        let leaf = norm_path(&String::from_utf16_lossy(file_name.as_slice()));
        let full = if dir_path.is_empty() {
            leaf
        } else {
            format!("{dir_path}\\{leaf}")
        };
        let idx = find_node(&full).ok_or_else(|| nt(STATUS_OBJECT_NAME_NOT_FOUND))?;
        out_dir_info.reset();
        *out_dir_info.file_info_mut() = node_info(idx);
        let name: Vec<u16> = base_name(NODES[idx].path).encode_utf16().collect();
        out_dir_info.set_name_raw(name.as_slice())?;
        Ok(())
    }

    fn get_volume_info(&self, out_volume_info: &mut VolumeInfo) -> winfsp::Result<()> {
        out_volume_info.total_size = 1 << 30;
        out_volume_info.free_size = (1 << 30) - 4096;
        out_volume_info.set_volume_label(OsStr::new("SPIKE"));
        Ok(())
    }
}

impl AsyncFileSystemContext for SpikeContext {
    fn spawn_task(&self, future: impl Future<Output = ()> + Send + 'static) {
        // separate runtime, dispatcher thread returns STATUS_PENDING at once
        let _ = self.bridge.handle.spawn(future);
    }

    async fn read_async(
        &self,
        context: &Self::FileContext,
        buffer: &mut [u8],
        offset: u64,
    ) -> winfsp::Result<u32> {
        tokio::task::yield_now().await;
        static TASK_LOGGED: AtomicBool = AtomicBool::new(false);
        if !TASK_LOGGED.swap(true, Ordering::Relaxed) {
            eprintln!(
                "[spike] read_async running on thread {:?}, spawned via spawn_task",
                std::thread::current().id()
            );
        }
        log_buffer_alignment(buffer);
        FileSystemContext::read(self, context, buffer, offset)
    }

    async fn read_directory_async(
        &self,
        context: &Self::FileContext,
        pattern: Option<&U16CStr>,
        marker: DirMarker<'_>,
        buffer: &mut [u8],
    ) -> winfsp::Result<u32> {
        tokio::task::yield_now().await;
        FileSystemContext::read_directory(self, context, pattern, marker, buffer)
    }
}

fn build_host() -> anyhow::Result<(
    FileSystemHost<SpikeContext, FineGuard>,
    Arc<Bridge>,
)> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .map_err(|e| anyhow::anyhow!("tokio runtime build failed: {e}"))?;
    let bridge = Bridge::spawn(&runtime);
    let context = SpikeContext {
        bridge: bridge.clone(),
        _runtime: runtime,
        security: default_security_descriptor(),
    };

    let mut volume_params = VolumeParams::new();
    volume_params
        .sector_size(512)
        .sectors_per_allocation_unit(1)
        .volume_creation_time(FIXED_FILETIME)
        .volume_serial_number(0x5350_4B45)
        .file_info_timeout(1000)
        .case_sensitive_search(false)
        .case_preserved_names(true)
        .unicode_on_disk(true)
        .persistent_acls(true)
        .reparse_points(false)
        .named_streams(false)
        .extended_attributes(false)
        .device_control(false)
        .read_only_volume(true)
        .pass_query_directory_filename(true)
        .filesystem_name("SPIKEFS");

    let params = FileSystemParams {
        use_dir_info_by_name: true,
        volume_params,
        debug_mode: DebugMode::none(),
    };
    let host = FileSystemHost::<SpikeContext, FineGuard>::new_with_options_async(params, context)?;
    Ok((host, bridge))
}

fn selftest(root: &Path) -> anyhow::Result<()> {
    println!("[selftest] listing {root:?}");
    for entry in std::fs::read_dir(root)? {
        let entry = entry?;
        let md = entry.metadata()?;
        println!(
            "[selftest]  {} dir={} len={}",
            entry.file_name().to_string_lossy(),
            md.is_dir(),
            md.len()
        );
    }
    let hello = std::fs::read_to_string(root.join("HELLO.TXT"))?;
    println!("[selftest] HELLO.TXT read {} bytes: {hello:?}", hello.len());
    anyhow::ensure!(
        hello.starts_with("hello from the winfsp bridge spike"),
        "unexpected HELLO.TXT content"
    );
    let nested = std::fs::read_to_string(root.join("DOCS").join("README.TXT"))?;
    println!("[selftest] DOCS\\README.TXT read {} bytes", nested.len());
    anyhow::ensure!(nested.contains("spike readme"), "unexpected readme");

    match std::fs::write(root.join("HELLO.TXT"), b"nope") {
        Ok(()) => anyhow::bail!("write unexpectedly succeeded on a read-only volume"),
        Err(e) => println!("[selftest] write correctly denied: {e}"),
    }
    match std::fs::write(root.join("NEW.TXT"), b"nope") {
        Ok(()) => anyhow::bail!("create unexpectedly succeeded on a read-only volume"),
        Err(e) => println!("[selftest] create correctly denied: {e}"),
    }
    println!("[selftest] PASS");
    Ok(())
}

fn main() -> anyhow::Result<()> {
    let _fsp_init = winfsp::winfsp_init_or_die();

    let mut args = std::env::args().skip(1);
    let drive = args.next().unwrap_or_else(|| "Z:".to_owned());
    let selftest_mode = args.any(|a| a == "--selftest");
    let root = Path::new(&drive);

    let (mut host, bridge) = build_host()?;
    host.mount(drive.as_str())?;
    println!("[spike] mounted at {drive}");
    host.start()?;
    println!("[spike] dispatcher started");

    let result = if selftest_mode {
        std::thread::sleep(std::time::Duration::from_millis(250));
        selftest(root)
    } else {
        println!("[spike] parked, ctrl+c to kill");
        loop {
            std::thread::park();
        }
    };

    host.unmount();
    host.stop();
    bridge.shutdown();
    println!("[spike] unmounted and stopped");
    result
}
