//! The stream of JSON-RPC requests.

use std::fs::File;
use std::io;

/// Takes over standard input and leaves an empty one behind.
///
/// An AWS profile can name a program that supplies the credentials
/// (`credential_process`). It inherits this process's standard input and could
/// read requests meant for the plugin, connection strings included.
pub fn take_stdin() -> io::Result<File> {
    let requests = imp::clone_stdin()?;
    imp::replace_stdin(imp::open_null()?)?;
    Ok(requests)
}

#[cfg(unix)]
mod imp {
    use std::fs::File;
    use std::io;
    use std::os::fd::{AsFd, AsRawFd};

    pub fn clone_stdin() -> io::Result<File> {
        Ok(io::stdin().as_fd().try_clone_to_owned()?.into())
    }

    pub fn open_null() -> io::Result<File> {
        File::open("/dev/null")
    }

    pub fn replace_stdin(file: File) -> io::Result<()> {
        // SAFETY: both descriptors are open, and dup2 keeps no reference to them.
        match unsafe { libc::dup2(file.as_raw_fd(), libc::STDIN_FILENO) } {
            -1 => Err(io::Error::last_os_error()),
            _ => Ok(()),
        }
    }
}

#[cfg(windows)]
mod imp {
    use std::fs::File;
    use std::io;
    use std::os::windows::io::{AsHandle, IntoRawHandle};
    use windows_sys::Win32::System::Console::{SetStdHandle, STD_INPUT_HANDLE};

    pub fn clone_stdin() -> io::Result<File> {
        Ok(io::stdin().as_handle().try_clone_to_owned()?.into())
    }

    pub fn open_null() -> io::Result<File> {
        File::open("NUL")
    }

    pub fn replace_stdin(file: File) -> io::Result<()> {
        // SAFETY: the handle is valid and stays open for the whole process.
        match unsafe { SetStdHandle(STD_INPUT_HANDLE, file.into_raw_handle()) } {
            0 => Err(io::Error::last_os_error()),
            _ => Ok(()),
        }
    }
}
