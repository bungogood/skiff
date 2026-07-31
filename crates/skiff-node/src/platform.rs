#[cfg(target_os = "linux")]
pub(crate) use skiff_transport::linux::{
    RecvBatch, SendBatch, monotonic_ns, set_cpu_affinity, sleep_until,
};

#[cfg(not(target_os = "linux"))]
pub(crate) use skiff_transport::portable::{
    RecvBatch, SendBatch, monotonic_ns, set_cpu_affinity, sleep_until,
};
