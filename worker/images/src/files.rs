use std::fs::{self, Permissions};
use std::io::{self, Read, Seek, SeekFrom};
use std::os::unix::fs::PermissionsExt;
use std::path::{Component, Path, PathBuf};

use tar::{Archive, EntryType};

use crate::{Credentials, ImageDigest, ImageName, ImageSays, Reach, Said, go};

const OWNER_MAY_WRITE: u32 = 0o700;
/// The mode of a directory that the archive names only as a part of a path.
const ON_THE_WAY: u32 = 0o755;

#[derive(Debug, thiserror::Error)]
pub enum UnpackError {
    #[error("no such image: {image}: {reason}")]
    NoSuchImage { image: ImageName, reason: String },
    #[error("the image's files could not be put in {into}")]
    Unwritten {
        into: String,
        #[source]
        error: io::Error,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unpacked {
    pub says: ImageSays,
    pub entries: u64,
}

/// Fetches the manifest `digest` from the repository of `image` and puts its
/// files, every layer applied, into the directory `into`, which it makes when
/// it is not there. Only directories, regular files, symlinks and hard links
/// are made; nothing is made outside `into`, and no file keeps a setuid or
/// setgid bit or its owner.
pub fn unpack(
    image: &ImageName,
    digest: &ImageDigest,
    credentials: Option<&Credentials>,
    reach: &Reach,
    into: &Path,
) -> Result<Unpacked, UnpackError> {
    unpack_for(
        image,
        digest,
        credentials,
        reach,
        crate::Architecture::of_this_host(),
        into,
    )
}

/// As [`unpack`], for `architecture`.
pub fn unpack_for(
    image: &ImageName,
    digest: &ImageDigest,
    credentials: Option<&Credentials>,
    reach: &Reach,
    architecture: crate::Architecture,
    into: &Path,
) -> Result<Unpacked, UnpackError> {
    let unwritten = |error| UnpackError::Unwritten {
        into: into.display().to_string(),
        error,
    };
    fs::create_dir_all(into).map_err(unwritten)?;
    let mut tar = tempfile::tempfile_in(into).map_err(unwritten)?;
    let text = match go::files(
        image.as_str(),
        digest.as_str(),
        credentials,
        &reach.told(),
        architecture,
        &mut tar,
    ) {
        go::Outcome::Done { text, .. } => text,
        go::Outcome::Unusable(reason) => {
            return Err(UnpackError::NoSuchImage {
                image: image.clone(),
                reason,
            });
        }
        go::Outcome::Refused(error) => return Err(unwritten(error)),
    };
    let said: Said = serde_json::from_str(&text).map_err(|error| UnpackError::NoSuchImage {
        image: image.clone(),
        reason: error.to_string(),
    })?;
    tar.seek(SeekFrom::Start(0)).map_err(unwritten)?;
    let entries = unpack_tar(tar, into).map_err(unwritten)?;
    Ok(Unpacked {
        says: said.of(image.clone()),
        entries,
    })
}

/// Puts the entries of the tar archive `tar` into `into`, as [`unpack`] says.
pub fn unpack_tar(tar: impl Read, into: &Path) -> io::Result<u64> {
    let mut archive = Archive::new(tar);
    archive.set_preserve_permissions(false);
    archive.set_preserve_ownerships(false);
    archive.set_unpack_xattrs(false);
    archive.set_overwrite(true);
    let mut entries = 0;
    for entry in archive.entries()? {
        let mut entry = entry?;
        let kind = entry.header().entry_type();
        match kind {
            EntryType::Regular
            | EntryType::Continuous
            | EntryType::Directory
            | EntryType::Symlink
            | EntryType::Link => {}
            _ => continue,
        }
        let path = entry.path()?.into_owned();
        let on_the_way = missing_above(into, &path);
        if !entry.unpack_in(into)? {
            continue;
        }
        for directory in on_the_way {
            fs::set_permissions(&directory, Permissions::from_mode(ON_THE_WAY))?;
        }
        entries += 1;
        if kind == EntryType::Directory {
            let made = into.join(&path);
            let mode = fs::symlink_metadata(&made)?.permissions().mode();
            fs::set_permissions(&made, Permissions::from_mode(mode | OWNER_MAY_WRITE))?;
        }
    }
    Ok(entries)
}

/// The directories above `path` that `into` does not have yet. Unpacking
/// `path` makes them, and no entry may ever say their mode: it is given them
/// then, so that an image's files are the same whatever mask this program
/// runs under.
fn missing_above(into: &Path, path: &Path) -> Vec<PathBuf> {
    let inside: PathBuf = path
        .components()
        .filter(|part| matches!(part, Component::Normal(_)))
        .collect();
    inside
        .ancestors()
        .skip(1)
        .map(|above| into.join(above))
        .take_while(|above| fs::symlink_metadata(above).is_err())
        .collect()
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::MetadataExt;

    use tar::{Builder, Header};

    use super::*;

    fn entry(kind: EntryType, path: &str, mode: u32, bytes: &[u8]) -> (Header, Vec<u8>) {
        let mut header = Header::new_gnu();
        header.set_entry_type(kind);
        header.set_path(path).unwrap();
        header.set_mode(mode);
        header.set_size(bytes.len() as u64);
        header.set_cksum();
        (header, bytes.to_vec())
    }

    fn link(kind: EntryType, path: &str, target: &str) -> (Header, Vec<u8>) {
        let mut header = Header::new_gnu();
        header.set_entry_type(kind);
        header.set_path(path).unwrap();
        header.set_link_name(target).unwrap();
        header.set_mode(0o777);
        header.set_size(0);
        header.set_cksum();
        (header, Vec::new())
    }

    fn archive(entries: Vec<(Header, Vec<u8>)>) -> Vec<u8> {
        let mut builder = Builder::new(Vec::new());
        for (header, bytes) in entries {
            builder.append(&header, bytes.as_slice()).unwrap();
        }
        builder.into_inner().unwrap()
    }

    fn raw(path: &str) -> (Header, Vec<u8>) {
        let mut header = Header::new_old();
        header.as_mut_bytes()[..path.len()].copy_from_slice(path.as_bytes());
        header.set_entry_type(EntryType::Regular);
        header.set_mode(0o644);
        header.set_size(4);
        header.set_cksum();
        (header, b"evil".to_vec())
    }

    #[test]
    fn files_directories_and_links_are_made_with_their_modes_but_never_setuid() {
        let into = tempfile::tempdir().unwrap();
        let tar = archive(vec![
            entry(EntryType::Directory, "bin", 0o555, b""),
            entry(EntryType::Regular, "bin/service", 0o4755, b"#!/bin/sh\n"),
            entry(EntryType::Regular, "etc/config", 0o644, b"config"),
            link(EntryType::Symlink, "bin/alias", "service"),
            link(EntryType::Link, "etc/same", "etc/config"),
        ]);
        let entries = unpack_tar(tar.as_slice(), into.path()).unwrap();
        assert_eq!(entries, 5);
        let program = fs::metadata(into.path().join("bin/service")).unwrap();
        assert_eq!(program.mode() & 0o7777, 0o755);
        assert_eq!(
            fs::read_link(into.path().join("bin/alias")).unwrap(),
            Path::new("service")
        );
        assert_eq!(
            fs::read_to_string(into.path().join("etc/same")).unwrap(),
            "config"
        );
        let directory = fs::metadata(into.path().join("bin")).unwrap();
        assert_eq!(directory.mode() & 0o777, 0o755);
    }

    /// Runs this test again in a process of its own whose mask leaves others
    /// nothing, as the worker's does, and says whether this is that process:
    /// a mask is the whole process's, other tests' too.
    fn under_a_mask_that_leaves_others_nothing(test: &str) -> bool {
        if std::env::var_os("VIRTAX_TEST_MASKED").is_some() {
            return true;
        }
        let status = std::process::Command::new("sh")
            .args(["-c", "umask 077 && exec \"$0\" \"$@\""])
            .arg(std::env::current_exe().expect("this test binary"))
            .args([test, "--exact", "--test-threads=1"])
            .env("VIRTAX_TEST_MASKED", "1")
            .status()
            .expect("the test in a process of its own");
        assert!(status.success(), "{test} failed under a mask of 077");
        false
    }

    /// Under a mask that leaves others nothing, what the archive names has
    /// the mode it says, and a directory it names only on the way to a file
    /// may be entered by all, until an entry of its own says otherwise.
    #[test]
    fn the_mask_of_the_program_changes_no_mode_of_an_image_s_files() {
        if !under_a_mask_that_leaves_others_nothing(
            "files::tests::the_mask_of_the_program_changes_no_mode_of_an_image_s_files",
        ) {
            return;
        }
        let into = tempfile::tempdir().unwrap();
        let tar = archive(vec![
            entry(
                EntryType::Regular,
                "opt/echo/bin/service",
                0o755,
                b"#!/bin/sh\n",
            ),
            entry(EntryType::Directory, "opt/echo/kept", 0o750, b""),
            entry(EntryType::Regular, "late/file", 0o644, b"late"),
            entry(EntryType::Directory, "late", 0o711, b""),
        ]);
        assert_eq!(unpack_tar(tar.as_slice(), into.path()).unwrap(), 4);
        for (path, mode) in [
            ("opt", 0o755),
            ("opt/echo", 0o755),
            ("opt/echo/bin", 0o755),
            ("opt/echo/bin/service", 0o755),
            ("opt/echo/kept", 0o750),
            ("late", 0o711),
            ("late/file", 0o644),
        ] {
            let found = fs::metadata(into.path().join(path)).unwrap().mode() & 0o7777;
            assert_eq!(found, mode, "{path}: {found:o}");
        }
    }

    #[test]
    fn devices_and_fifos_are_left_out() {
        let into = tempfile::tempdir().unwrap();
        let tar = archive(vec![
            entry(EntryType::Char, "dev/null", 0o666, b""),
            entry(EntryType::Block, "dev/sda", 0o660, b""),
            entry(EntryType::Fifo, "run/pipe", 0o600, b""),
            entry(EntryType::Regular, "kept", 0o644, b"kept"),
        ]);
        assert_eq!(unpack_tar(tar.as_slice(), into.path()).unwrap(), 1);
        assert!(!into.path().join("dev/null").exists());
        assert!(!into.path().join("run/pipe").exists());
    }

    #[test]
    fn nothing_is_written_outside_the_directory() {
        let outside = tempfile::tempdir().unwrap();
        let into = tempfile::tempdir().unwrap();
        let escape = format!(
            "../{}/escaped",
            outside.path().file_name().unwrap().to_str().unwrap()
        );
        let climbing = archive(vec![raw(&escape)]);
        let _ = unpack_tar(climbing.as_slice(), into.path());
        assert!(!outside.path().join("escaped").exists());

        let through = archive(vec![
            link(EntryType::Symlink, "away", outside.path().to_str().unwrap()),
            entry(EntryType::Regular, "away/escaped", 0o644, b"evil"),
        ]);
        let _ = unpack_tar(through.as_slice(), into.path());
        assert!(!outside.path().join("escaped").exists());
    }
}
