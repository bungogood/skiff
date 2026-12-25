fn main() {
    // These features build Linux-only lab probes. Portable builds do not need
    // either library.
    #[cfg(any(feature = "af-xdp", feature = "dpdk"))]
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("linux") {
        #[cfg(feature = "af-xdp")]
        compile("af_xdp", &["libxdp", "libbpf"]);
        #[cfg(feature = "dpdk")]
        compile("dpdk", &["libdpdk"]);
    }
}

#[cfg(any(feature = "af-xdp", feature = "dpdk"))]
fn compile(name: &str, packages: &[&str]) {
    let source = format!("examples/bypass/{name}.c");
    println!("cargo:rerun-if-changed={source}");
    println!("cargo:rerun-if-changed=examples/bypass/probe.h");
    let mut build = cc::Build::new();
    build.file(source);
    if name == "dpdk" && std::env::var("CARGO_CFG_TARGET_ARCH").as_deref() == Ok("x86_64") {
        // DPDK's inline x86 helpers use SIMD intrinsics. The pkg-config crate
        // exposes include paths and defines, but drops the SDK's ISA flags.
        build.flag("-msse4.2");
    }
    for package in packages {
        let lib = pkg_config::Config::new()
            .cargo_metadata(false)
            .probe(package)
            .unwrap_or_else(|error| panic!("{name} requires {package}: {error}"));
        build.includes(lib.include_paths);
        for (key, value) in &lib.defines {
            build.define(key, value.as_deref());
        }
    }
    build.compile(&format!("skiff_probe_{name}"));
    for package in packages {
        pkg_config::probe_library(package).expect("dependency already found");
    }
}
