//! Linux receive probes. These borrow Ethernet frames from the backend;
//! they do not participate in Raft or emit datagrams.

#[cfg(feature = "af-xdp")]
use std::ffi::CStr;
#[cfg(feature = "dpdk")]
use std::ffi::CString;
use std::ffi::{c_char, c_int, c_void};
use std::io;
use std::ptr::{self, NonNull};

const BATCH: usize = 32;

#[repr(C)]
#[derive(Clone, Copy)]
struct Packet {
    data: *const u8,
    len: usize,
}

type Receive = unsafe extern "C" fn(*mut c_void, *mut Packet) -> c_int;
type Close = unsafe extern "C" fn(*mut c_void);

#[cfg(feature = "af-xdp")]
unsafe extern "C" {
    fn skiff_xdp_open(
        interface: *const c_char,
        queue: u32,
        map: *const c_char,
        zero_copy: c_int,
        context: *mut *mut c_void,
    ) -> c_int;
    fn skiff_xdp_receive(context: *mut c_void, packets: *mut Packet) -> c_int;
    fn skiff_xdp_close(context: *mut c_void);
}

#[cfg(feature = "dpdk")]
unsafe extern "C" {
    fn skiff_dpdk_open(argc: c_int, argv: *mut *mut c_char, context: *mut *mut c_void) -> c_int;
    fn skiff_dpdk_receive(context: *mut c_void, packets: *mut Packet) -> c_int;
    fn skiff_dpdk_close(context: *mut c_void);
}

#[cfg(feature = "dpdk")]
struct DpdkArgs {
    _strings: Vec<Vec<u8>>,
    pointers: Vec<*mut c_char>,
}

/// A single queue with one Rust owner. Borrowed packets cannot outlive the
/// receiver or overlap another receive that recycles their storage.
pub struct Receiver {
    context: NonNull<c_void>,
    receive: Receive,
    close: Close,
    packets: [Packet; BATCH],
    failed: bool,
    #[cfg(feature = "dpdk")]
    dpdk_args: Option<DpdkArgs>,
}

impl Receiver {
    fn from_open(
        status: c_int,
        context: *mut c_void,
        receive: Receive,
        close: Close,
    ) -> io::Result<Self> {
        if status < 0 {
            return Err(io::Error::from_raw_os_error(-status));
        }
        let context =
            NonNull::new(context).ok_or_else(|| io::Error::other("missing RX context"))?;
        Ok(Self {
            context,
            receive,
            close,
            packets: [Packet {
                data: ptr::null(),
                len: 0,
            }; BATCH],
            failed: false,
            #[cfg(feature = "dpdk")]
            dpdk_args: None,
        })
    }

    /// Opens one RX queue using a pinned `XSKMAP` from an existing XDP program.
    /// Requests and verifies either copy mode or zero-copy explicitly.
    ///
    /// # Errors
    ///
    /// Returns an error if the interface, queue, mode, permissions, or map slot
    /// cannot be used.
    #[cfg(feature = "af-xdp")]
    pub fn af_xdp(interface: &CStr, queue: u32, map: &CStr, zero_copy: bool) -> io::Result<Self> {
        let mut context = ptr::null_mut();
        // SAFETY: The C shim reads the two NUL-terminated strings during open
        // and writes an owned context on success.
        let status = unsafe {
            skiff_xdp_open(
                interface.as_ptr(),
                queue,
                map.as_ptr(),
                c_int::from(zero_copy),
                &raw mut context,
            )
        };
        Self::from_open(status, context, skiff_xdp_receive, skiff_xdp_close)
    }

    /// Initializes DPDK once per process. EAL must expose exactly one explicitly
    /// selected port. Arguments include the program name as `argv[0]`.
    ///
    /// # Errors
    ///
    /// Returns an error if EAL initialization or the selected port fails.
    #[cfg(feature = "dpdk")]
    pub fn dpdk(argv: &[CString]) -> io::Result<Self> {
        let argument_count = c_int::try_from(argv.len()).map_err(io::Error::other)?;
        let explicit_port = argv.iter().skip(1).any(|arg| {
            let arg = arg.as_bytes();
            arg == b"--no-pci" || arg == b"-a" || arg == b"--allow" || arg.starts_with(b"--allow=")
        });
        if !explicit_port {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "select a DPDK port with --no-pci and --vdev, or allowlist a PCI port with -a",
            ));
        }
        let mut strings: Vec<_> = argv
            .iter()
            .map(|arg| arg.as_bytes_with_nul().to_vec())
            .collect();
        let mut pointers: Vec<_> = strings
            .iter_mut()
            .map(|arg| arg.as_mut_ptr().cast())
            .collect();
        pointers.push(ptr::null_mut());
        let mut arguments = DpdkArgs {
            _strings: strings,
            pointers,
        };
        let mut context = ptr::null_mut();
        // SAFETY: This is a mutable, null-terminated argv, with argc entries
        // pointing into owned NUL-terminated storage kept through EAL cleanup.
        let status = unsafe {
            skiff_dpdk_open(
                argument_count,
                arguments.pointers.as_mut_ptr(),
                &raw mut context,
            )
        };
        let mut receiver = Self::from_open(status, context, skiff_dpdk_receive, skiff_dpdk_close)?;
        receiver.dpdk_args = Some(arguments);
        Ok(receiver)
    }

    /// Polls one batch. Each item is a borrowed, complete Ethernet frame.
    ///
    /// # Errors
    ///
    /// Returns a backend receive error. A failed receiver should be dropped.
    pub fn receive(&mut self) -> io::Result<impl ExactSizeIterator<Item = &[u8]> + '_> {
        if self.failed {
            return Err(io::Error::new(io::ErrorKind::BrokenPipe, "RX probe failed"));
        }
        // SAFETY: The context is live and both shims write at most BATCH views.
        // Taking &mut self prevents the previous packet borrows from surviving
        // the native call that recycles their buffers.
        let count = unsafe { (self.receive)(self.context.as_ptr(), self.packets.as_mut_ptr()) };
        if count < 0 {
            self.failed = true;
            return Err(io::Error::from_raw_os_error(-count));
        }
        let packets = usize::try_from(count)
            .ok()
            .and_then(|count| self.packets.get(..count))
            .ok_or_else(|| io::Error::other("invalid RX batch length"))?;
        Ok(packets.iter().map(|packet| {
            // SAFETY: Each populated view points at initialized bytes in a
            // buffer held by the shim until the next &mut self call or close.
            unsafe { std::slice::from_raw_parts(packet.data, packet.len) }
        }))
    }
}

impl Drop for Receiver {
    fn drop(&mut self) {
        // SAFETY: The context was transferred by open and is closed exactly
        // once. No receive borrows can outlive self.
        unsafe { (self.close)(self.context.as_ptr()) };
        #[cfg(feature = "dpdk")]
        drop(self.dpdk_args.take());
    }
}
