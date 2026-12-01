fn main() {
    #[cfg(windows)]
    {
        println!("cargo:rerun-if-changed=p2p-lan-gui.manifest");
        let mut res = winresource::WindowsResource::new();
        res.set_manifest_file("p2p-lan-gui.manifest");
        res.set("ProductName", "P2P LAN GUI");
        res.set("FileDescription", "P2P LAN GUI");
        res.compile().expect("compile Windows manifest");
    }
}
