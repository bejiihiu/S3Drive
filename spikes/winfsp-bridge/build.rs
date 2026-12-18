fn main() {
    // same one-liner the upstream memfs example uses, required by the crate README
    #[cfg(windows)]
    winfsp::build::winfsp_link_delayload();
}
