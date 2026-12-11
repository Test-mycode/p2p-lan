fn main() {
    #[cfg(windows)]
    {
        println!("cargo:rerun-if-changed=p2p-lan.manifest");
        let mut res = winresource::WindowsResource::new();
        res.set_manifest_file("p2p-lan.manifest");
        res.set("ProductName", "P2P LAN CLI");
        res.set("FileDescription", "P2P LAN CLI");
        res.compile().expect("compile Windows manifest");
    }
}
