fn main() {
    bindman_utils::reexport_dep_root("GRIBJUMP_SYS");
    // Rpaths for this crate's own test binaries; consumers emit their own.
    bindman_utils::emit_rpaths();
    // System-mode transitive lib dirs re-published by gribjump-sys.
    for (key, dir) in std::env::vars() {
        if key.starts_with("DEP_GRIBJUMP_SYS_SYSTEM_") && key.ends_with("_LIB") {
            println!("cargo:rustc-link-arg=-Wl,-rpath,{dir}");
        }
    }
}
