//! A directory of its own for each test, with disk images in it.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use outlive_lab::disk::Disk;
use outlive_lab::nbd::{Export, listen};

pub struct Place(PathBuf);

impl Place {
    /// In `/tmp`: a socket's path has 104 bytes on a Mac, and the directory
    /// for temporary files alone takes half of them.
    pub fn new(name: &str) -> Self {
        let path = PathBuf::from(format!("/tmp/outlive-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    pub fn join(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    #[allow(dead_code)]
    pub fn path(&self) -> &Path {
        &self.0
    }

    /// Serves a new disk of `mib` MiB and gives where.
    #[allow(dead_code)]
    pub fn serve(&self, name: &str, mib: u64) -> (Arc<Export>, String) {
        let image = self.join(&format!("{name}.img"));
        std::fs::File::create(&image)
            .unwrap()
            .set_len(mib << 20)
            .unwrap();
        let export = Arc::new(Export::new(Disk::open(name, &image, 256 << 20).unwrap()));
        let address = format!("unix:{}", self.join(&format!("{name}.nbd")).display());
        listen(&address, Arc::new(vec![export.clone()])).unwrap();
        (export, address)
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
