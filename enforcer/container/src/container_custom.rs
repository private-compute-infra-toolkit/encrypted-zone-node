// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use anyhow::Context;
use container::{
    Container, ContainerMemoryStats, ContainerOptions, ContainerRoot, ContainerRunStatus,
    StateResetEngine, StateResetSession,
};
use nix::errno::Errno;
use nix::mount::{self, MntFlags, MsFlags};
use nix::sched::{self, CloneFlags};
use nix::sys::prctl;
use nix::sys::signal::{self, Signal};
use nix::sys::statvfs;
use nix::sys::wait::{waitpid, WaitPidFlag, WaitStatus};
use nix::unistd::{self, ForkResult, Pid};
use std::ffi::NulError;
use std::fs::OpenOptions;
use std::io::{pipe, PipeWriter, Write};
use std::os::fd::OwnedFd;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Once};
use std::time::Duration;
use std::{ffi::CString, fs};
use tempfile::TempDir;
use tokio::io::AsyncReadExt;
use tokio::net::unix::pipe::Receiver as AsyncPipeReceiver;

pub mod seccomp;

const OLD_ROOT: &str = "old_root";
const ROOTFS: &str = "rootfs";
const FSR_STATE_DIR: &str = "_ez_fsr_state";

const UNPRIVILEGED_UID: u32 = 1000;
const UNPRIVILEGED_GID: u32 = 1000;

const BYTES_PER_KIB: u64 = 1024;
const CONTAINER_START_TIMEOUT: Duration = Duration::from_secs(30);

static INIT_AS_SUBREAPER: Once = Once::new();
static FORK_LOCK: Mutex<()> = Mutex::new(());

enum Status {
    New,
    Started,
    Stopped,
}

/// A custom container runtime that implements the `Container` trait.
pub struct ContainerCustom {
    status: Status,
    root: PathBuf,
    name: String,
    pid: Option<Pid>,
    // Holds the reference to the TempDir backing root.
    // Ensure the root directory is not deleted while the container is running.
    root_dir: Arc<TempDir>,
    state_reset_engine: Option<Arc<dyn StateResetEngine>>,
    // Represents the container's state reset session.
    state_reset_session: Option<Box<dyn StateResetSession>>,
}

/// Implements a custom container runtime which implements the `Container` trait.
impl ContainerCustom {
    /// Containerizes a new process with namespaces and filesystem mount and write the PID.
    fn containerize(&self, opts: &ContainerOptions, pid_writer: PipeWriter) -> anyhow::Result<()> {
        // Set the process name. Not strictly needed and can be removed for performance reasons.
        let name = CString::new(self.name.as_str())?;
        prctl::set_name(name.as_c_str())
            .map_err(|e| anyhow::anyhow!("Failed to set process name: {}", e))?;
        // Create a new user namespace.
        self.setup_user_ns(opts.run_isolate_as_unprivileged)
            .map_err(|e| anyhow::anyhow!("Failed to set up user ns: {}", e))?;
        // Create remaining namespaces nested under the user namespace created above.
        let mut ns_flags = CloneFlags::CLONE_NEWNS
            | CloneFlags::CLONE_NEWCGROUP
            | CloneFlags::CLONE_NEWPID
            | CloneFlags::CLONE_NEWIPC
            | CloneFlags::CLONE_NEWUTS;
        if !opts.network.disable_network_namespace {
            ns_flags |= CloneFlags::CLONE_NEWNET;
        }
        sched::unshare(ns_flags)?;
        if !opts.network.disable_network_namespace && opts.network.bring_up_loopback_interface {
            // Bring up the loopback interface in the new network namespace.
            utils::bring_up_loopback_interface()
                .map_err(|e| anyhow::anyhow!("Failed to bring up loopback interface: {}", e))?;
        }
        // Do the remaining steps in a new process which will be in the new PID namespace.
        self.continue_execution_in_new_process(pid_writer)?;
        // Mount the container root filesystem as the new root.
        self.mount_and_pivot_root()?;
        // Mount the special filesystems and devices in the new root.
        self.mount_devs()?;
        self.mount_sys()?;
        self.mount_proc_fs()?;
        self.mount_tmp_fs()?;
        // Mount the requested files and dirs in the new root.
        for mount in opts.mounts.iter() {
            let res = self.mount_safe(
                &mount.source,
                &mount.destination,
                None::<&str>,
                MsFlags::MS_BIND | MsFlags::MS_REC,
                mount.apply_restrictive_flags,
            );
            if let Err(e) = res {
                // Skip failed optional mounts silently: logging is unsafe after fork().
                if !mount.optional {
                    return Err(e).context(format!(
                        "Failed to mount {} to {}",
                        mount.source.display(),
                        mount.destination.display()
                    ));
                }
            }
        }
        if self.state_reset_engine.is_some() {
            let checkpoint_dir = self.root_dir.path().join(FSR_STATE_DIR);
            let state_mount_dest = PathBuf::from("/").join(FSR_STATE_DIR);
            self.mount_safe(
                &checkpoint_dir,
                &state_mount_dest,
                None::<&str>,
                MsFlags::MS_BIND | MsFlags::MS_REC,
                false,
            )?;
            let dest_str = state_mount_dest
                .to_str()
                .ok_or(anyhow::anyhow!("Failed to convert dest path to string"))?;
            self.remount_readonly(dest_str)?;
        }
        // Unmount the old root.
        mount::umount2(
            PathBuf::from("/")
                .join(OLD_ROOT)
                .to_str()
                .ok_or(anyhow::anyhow!("Failed to convert old root path to string"))?,
            MntFlags::MNT_DETACH,
        )
        .map_err(|e| anyhow::anyhow!("Failed to unmount old root: {}", e))?;
        self.remount_root_readonly()?;
        Ok(())
    }

    fn run(&self, opts: &ContainerOptions) -> anyhow::Result<()> {
        let bin_path_c = CString::new(opts.binary_filename.clone())?;
        let cmd_args: Result<Vec<CString>, NulError> =
            opts.command_line_arguments.clone().into_iter().map(CString::new).collect();
        let mut cmd_args = cmd_args?;
        cmd_args.insert(0, bin_path_c.clone());
        let env: Result<Vec<CString>, NulError> =
            opts.env.iter().map(|s| CString::new(s.as_str())).collect();
        let env = env?;

        seccomp::set_profile(&opts.seccomp_profile)?;

        unistd::execve(bin_path_c.as_c_str(), &cmd_args, &env).map_err(|e| {
            anyhow::anyhow!("Failed to execute binary {}: {}", opts.binary_filename, e)
        })?;
        Ok(())
    }

    fn setup_user_ns(&self, run_isolate_as_unprivileged: bool) -> anyhow::Result<()> {
        let (uid_map, gid_map) = if run_isolate_as_unprivileged {
            (
                format!("{} {} 1", UNPRIVILEGED_UID, users::get_current_uid()),
                format!("{} {} 1", UNPRIVILEGED_GID, users::get_current_gid()),
            )
        } else {
            (
                format!("0 {} 1", users::get_current_uid()),
                format!("0 {} 1", users::get_current_gid()),
            )
        };

        // Create new user namespace with unshare.
        sched::unshare(CloneFlags::CLONE_NEWUSER)
            .map_err(|e| anyhow::anyhow!("Failed to unshare new user namespace: {}", e))?;

        // We need to disable setgroups to prevent the process from modifying its group
        // membership and bypassing security (e.g. possibly removing denylisted groups).
        // This is also required for unprivileged users to be able to write to gid_map.
        std::fs::write("/proc/self/setgroups", "deny")
            .map_err(|e| anyhow::anyhow!("Failed to write to /proc/self/setgroups: {}", e))?;

        // Maps user / groups from the container to the host.
        std::fs::write("/proc/self/uid_map", uid_map)
            .map_err(|e| anyhow::anyhow!("Failed to write to /proc/self/uid_map: {}", e))?;
        std::fs::write("/proc/self/gid_map", gid_map)
            .map_err(|e| anyhow::anyhow!("Failed to write to /proc/self/gid_map: {}", e))?;

        Ok(())
    }

    // Forks a new child process and continues execution in the child.
    fn continue_execution_in_new_process(&self, mut pid_writer: PipeWriter) -> anyhow::Result<()> {
        match unsafe { unistd::fork() } {
            Ok(ForkResult::Parent { child }) => {
                // Send the child PID to the original parent process for tracking.
                let pid = child.as_raw().to_ne_bytes();
                pid_writer
                    .write_all(&pid)
                    .map_err(|e| anyhow::anyhow!("Failed to write child PID to pipe: {}", e))?;
                drop(pid_writer);
                exit_forked_child(0);
            }
            Ok(ForkResult::Child) => Ok(()),
            Err(e) => Err(anyhow::anyhow!("Failed to fork child: {}", e)),
        }
    }

    fn mount_and_pivot_root(&self) -> anyhow::Result<()> {
        // In the scope of the new mount namespace, set the fs as private.
        // This prevents future propagations of mount events to / from the outer namespace.
        mount::mount(
            None::<&str>,
            "/",
            None::<&str>,
            MsFlags::MS_REC | MsFlags::MS_PRIVATE,
            None::<&str>,
        )?;
        // Create a path to place the old root after pivot_root.
        let old_root = self.root.join(OLD_ROOT);
        let root = self.root.to_str().ok_or(anyhow::anyhow!(
            "Failed to convert root path to string: {}",
            self.root.display()
        ))?;
        let old_root = old_root.to_str().ok_or(anyhow::anyhow!(
            "Failed to convert old root path to string: {}",
            old_root.display()
        ))?;
        fs::create_dir_all(old_root)
            .map_err(|e| anyhow::anyhow!("Failed to create old root directory: {}", e))?;
        // Changes the root directory of the container into a mount point -- needed for pivot_root.
        mount::mount(
            Some(root),
            root,
            None::<&str>,
            MsFlags::MS_BIND | MsFlags::MS_REC,
            None::<&str>,
        )
        .map_err(|e| anyhow::anyhow!("Failed to remount root filesystem: {}", e))?;
        // Change the root filesystem to the container rootfs. The old root will be moved to /old_root.
        unistd::pivot_root(root, old_root)
            .map_err(|e| anyhow::anyhow!("Failed to pivot root filesystem: {}", e))?;
        // Change the current working directory to the new root.
        unistd::chdir("/")
            .map_err(|e| anyhow::anyhow!("Failed to change directory to new root: {}", e))?;
        Ok(())
    }

    /// Mounts device files in the new root filesystem from the old root.
    fn mount_devs(&self) -> anyhow::Result<()> {
        let devs =
            ["/dev/random", "/dev/urandom", "/dev/null", "/dev/zero", "/dev/full", "/dev/tty"];

        for dev in devs {
            self.mount_safe(
                &PathBuf::from(dev),
                &PathBuf::from(dev),
                None::<&str>,
                MsFlags::MS_BIND,
                false,
            )
            .map_err(|e| anyhow::anyhow!("Failed to mount device {}: {}", dev, e))?;
        }
        Ok(())
    }

    /// Mounts the /sys filesystem from the old root into the new root.
    /// This is intended to be called after pivot_root.
    /// TODO(b/433073722): only mount the minimum required info
    fn mount_sys(&self) -> anyhow::Result<()> {
        const SYS_PATH: &str = "/sys";
        self.mount_safe(
            &PathBuf::from(SYS_PATH),
            &PathBuf::from(SYS_PATH),
            None::<&str>,
            MsFlags::MS_BIND | MsFlags::MS_REC,
            false,
        )
        .map_err(|e| anyhow::anyhow!("Failed to bind mount /sys: {}", e))?;
        Ok(())
    }

    // Mounts the proc filesystem in the container.
    fn mount_proc_fs(&self) -> anyhow::Result<()> {
        const PROC: &str = "/proc";
        std::fs::create_dir_all(PROC)
            .map_err(|e| anyhow::anyhow!("Failed to create {} directory: {}", PROC, e))?;
        mount::mount(None::<&str>, PROC, Some("proc"), MsFlags::empty(), None::<&str>)
            .map_err(|e| anyhow::anyhow!("Failed to mount proc filesystem at {}: {}", PROC, e))?;
        Ok(())
    }

    // Mounts a tmpfs at /tmp in the container.
    fn mount_tmp_fs(&self) -> anyhow::Result<()> {
        const TMP: &str = "/tmp";
        const TMPFS: &str = "tmpfs";
        std::fs::create_dir_all(TMP)
            .map_err(|e| anyhow::anyhow!("Failed to create {} directory: {}", TMP, e))?;
        mount::mount(
            Some(TMPFS),
            TMP,
            Some(TMPFS),
            MsFlags::MS_NOEXEC | MsFlags::MS_NOSUID | MsFlags::MS_NODEV,
            Some("size=64M,mode=1777"),
        )
        .map_err(|e| anyhow::anyhow!("Failed to mount tmpfs filesystem at {}: {}", TMP, e))?;
        Ok(())
    }

    fn remount_readonly(&self, path: &str) -> anyhow::Result<()> {
        // Remount the filesystem as readonly. Preserve existing flags
        // (nosuid, nodev, noexec) to avoid EPERM.
        let stats = statvfs::statvfs(path)
            .map_err(|e| anyhow::anyhow!("Failed to statvfs {}: {}", path, e))?;
        let current_flags = stats.flags();
        let mut remount_flags = MsFlags::MS_REMOUNT | MsFlags::MS_BIND | MsFlags::MS_RDONLY;
        let flags_map = [
            (statvfs::FsFlags::ST_NOSUID, MsFlags::MS_NOSUID),
            (statvfs::FsFlags::ST_NODEV, MsFlags::MS_NODEV),
            (statvfs::FsFlags::ST_NOEXEC, MsFlags::MS_NOEXEC),
        ];
        for (fs_flag, ms_flag) in flags_map {
            if current_flags.contains(fs_flag) {
                remount_flags |= ms_flag;
            }
        }
        mount::mount(None::<&str>, path, None::<&str>, remount_flags, None::<&str>)
            .map_err(|e| anyhow::anyhow!("Failed to remount {} as readonly: {}", path, e))?;
        Ok(())
    }

    fn remount_root_readonly(&self) -> anyhow::Result<()> {
        self.remount_readonly("/")
    }

    fn mount_safe(
        &self,
        src: &Path,
        dest: &Path,
        fstype: Option<&str>,
        flags: MsFlags,
        apply_restrictive_flags: bool,
    ) -> anyhow::Result<()> {
        let src = self.path_from_old_root(src)?;
        let is_dir = src.is_dir();

        // Walk the destination path component-by-component to safely create the directory
        // structure. We avoid `fs::create_dir_all` because it follows symlinks by default.
        // By checking each component with `fs::symlink_metadata`, we prevent attackers from
        // using intermediate symlinks to traverse back to the host filesystem (e.g., escaping
        // through the /old_root mount).
        let mut current = PathBuf::from("/");
        let mut components = dest.components().skip(1).peekable();

        while let Some(comp) = components.next() {
            current.push(comp);
            let is_last = components.peek().is_none();

            // Reject any symlinks encountered during path resolution to prevent TOCTOU
            // and path traversal vulnerabilities.
            match fs::symlink_metadata(&current) {
                Ok(meta) if meta.is_symlink() => {
                    anyhow::bail!("Symlink detected in mount destination at {}", current.display());
                }
                Ok(_) => continue, // Path exists and is not a symlink
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    if is_last && !is_dir {
                        use std::os::unix::fs::OpenOptionsExt;
                        OpenOptions::new()
                            .write(true)
                            .create(true)
                            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                            .open(&current)
                            .with_context(|| {
                                format!("Failed to create dest file {}", current.display())
                            })?;
                    } else {
                        match fs::create_dir(&current) {
                            Ok(()) => {}
                            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                                let meta = fs::symlink_metadata(&current).with_context(|| {
                                    format!("Failed to read metadata for {}", current.display())
                                })?;
                                if meta.is_symlink() || !meta.is_dir() {
                                    anyhow::bail!(
                                        "Symlink or non-directory detected in mount destination at {}",
                                        current.display()
                                    );
                                }
                            }
                            Err(err) => {
                                return Err(err).with_context(|| {
                                    format!("Failed to create dest directory {}", current.display())
                                });
                            }
                        }
                    }
                }
                Err(e) => anyhow::bail!("Failed to read metadata for {}: {}", current.display(), e),
            }
        }
        let src = src.to_str().ok_or(anyhow::anyhow!("Failed to convert src path to string"))?;
        let dest = dest.to_str().ok_or(anyhow::anyhow!("Failed to convert dest path to string"))?;
        mount::mount(Some(src), dest, fstype, flags, None::<&str>)?;
        if apply_restrictive_flags {
            let mut remount_flags = MsFlags::MS_REMOUNT
                | MsFlags::MS_BIND
                | MsFlags::MS_REC
                | MsFlags::MS_NOEXEC
                | MsFlags::MS_NOSUID
                | MsFlags::MS_NODEV;
            // A user namespace cannot clear a locked read-only flag inherited from the source.
            if statvfs::statvfs(dest)?.flags().contains(statvfs::FsFlags::ST_RDONLY) {
                remount_flags |= MsFlags::MS_RDONLY;
            }
            mount::mount(None::<&str>, dest, None::<&str>, remount_flags, None::<&str>)?;
        }
        Ok(())
    }

    fn path_from_old_root(&self, path: &Path) -> anyhow::Result<PathBuf> {
        // Remove the leading separator if it exists.
        let path = path.to_str().ok_or(anyhow::anyhow!("Failed to convert path to string"))?;
        let separator = std::path::MAIN_SEPARATOR.to_string();
        let path = match path.strip_prefix(&separator) {
            Some(stripped) => PathBuf::from(stripped),
            None => PathBuf::from(path),
        };
        Ok(PathBuf::from("/").join(OLD_ROOT).join(path))
    }

    fn get_user_namespace_path(&self) -> anyhow::Result<String> {
        Ok(format!("/proc/{}/ns/user", self.pid.ok_or(anyhow::anyhow!("PID is not set"))?.as_raw()))
    }

    fn get_mount_namespace_path(&self) -> anyhow::Result<String> {
        Ok(format!("/proc/{}/ns/mnt", self.pid.ok_or(anyhow::anyhow!("PID is not set"))?.as_raw()))
    }
}

#[tonic::async_trait]
impl Container for ContainerCustom {
    fn new(
        root: ContainerRoot,
        state_reset_engine: Option<Arc<dyn StateResetEngine>>,
    ) -> anyhow::Result<Self> {
        // Set the current process as a subreaper once.
        // This will allow all descendent processes to be reparented to this
        // process if their parent process dies. This is necessary because
        // waitpid can only be called on child processes and the containerized
        // process (which must be reaped) is a grandchild of this process.
        INIT_AS_SUBREAPER.call_once(|| {
            if let Err(e) = prctl::set_child_subreaper(true) {
                panic!(
                    "Failed to set as child subreaper: {}.
                    The Enforcer must be able to set this to reap Isolates it creates.
                    Is the Enforcer being run with sufficient permissions?",
                    e
                );
            }
        });

        let dir = match root {
            ContainerRoot::TarImagePath(path) => {
                Arc::new(utils::unpack_file_system(path.as_str())?)
            }
            ContainerRoot::ReadOnlyRoot(dir) => dir,
        };
        Ok(Self {
            status: Status::New,
            root: dir.path().join(ROOTFS),
            root_dir: dir,
            name: String::new(),
            pid: None,
            state_reset_engine,
            state_reset_session: None,
        })
    }

    async fn start(&mut self, opts: &ContainerOptions) -> anyhow::Result<()> {
        self.name = opts.name.clone();
        match self.status {
            Status::New => {
                if self.state_reset_engine.is_some() {
                    let checkpoint_dir = self.root_dir.path().join(FSR_STATE_DIR);
                    fs::create_dir_all(&checkpoint_dir)?;
                }
                let (child_pid, mut async_pid_reader, mut async_status_reader) = {
                    // Serialize pipe creation + fork + write-end drop so concurrent
                    // ContainerCustom::start calls do not leak open pipe write FDs into
                    // sibling child processes (which would prevent EOF on status_reader).
                    let fork_guard = FORK_LOCK.lock().unwrap_or_else(|e| e.into_inner());
                    let (pid_reader, pid_writer) = pipe()?;
                    let (status_reader, status_writer) = pipe()?;
                    match unsafe { unistd::fork() } {
                        Ok(ForkResult::Child) => {
                            drop(pid_reader);
                            drop(status_reader);
                            let mut status_writer = status_writer;
                            // TODO(b/588823279): Move allocations (e.g. `e.to_string()`, `format!`,
                            // `CString`) before `fork()`; they rely on glibc malloc being fork-safe.
                            // Mark all inherited descriptors >= 3 as close-on-exec so no
                            // non-CLOEXEC host file descriptor leaks into the exec'd Isolate
                            // binary, while keeping pid_writer, status_writer, and coverage
                            // profile descriptors open until execve.
                            if let Err(e) = close_range(
                                3,
                                libc::c_uint::MAX,
                                libc::CLOSE_RANGE_CLOEXEC as libc::c_int,
                            ) {
                                let _ = status_writer.write_all(e.to_string().as_bytes());
                                exit_forked_child(1);
                            }
                            if let Err(e) = self.containerize(opts, pid_writer) {
                                let _ = status_writer.write_all(e.to_string().as_bytes());
                                exit_forked_child(1);
                            }
                            if let Err(e) = self.run(opts) {
                                let _ = status_writer.write_all(e.to_string().as_bytes());
                                exit_forked_child(1);
                            }
                            unreachable!();
                        }
                        Ok(ForkResult::Parent { child }) => {
                            drop(pid_writer);
                            drop(status_writer);
                            drop(fork_guard);
                            (
                                child,
                                AsyncPipeReceiver::from_owned_fd(OwnedFd::from(pid_reader))?,
                                AsyncPipeReceiver::from_owned_fd(OwnedFd::from(status_reader))?,
                            )
                        }
                        Err(e) => return Err(anyhow::anyhow!("Containerize fork failed: {}", e)),
                    }
                };
                let read_pipes_res = tokio::time::timeout(CONTAINER_START_TIMEOUT, async {
                    // TODO(b/434355837).
                    // Read the grandchild PID from the pipe. This is necessary since the child
                    // process from the fork here will also fork after it creates the new
                    // namespaces.
                    let mut buffer = [0; 4];
                    let pid_read_res = async_pid_reader.read_exact(&mut buffer).await;
                    let mut status_buf = String::new();
                    async_status_reader.read_to_string(&mut status_buf).await?;
                    if !status_buf.is_empty() {
                        return Err(anyhow::anyhow!("Child process failed: {}", status_buf));
                    }
                    pid_read_res.context("Failed to read from pipe")?;
                    Ok(Pid::from_raw(i32::from_ne_bytes(buffer)))
                })
                .await;
                match read_pipes_res {
                    Ok(Ok(pid)) => {
                        self.pid = Some(pid);
                        self.status = Status::Started;
                        return Ok(());
                    }
                    Ok(Err(e)) => return Err(e),
                    Err(_) => {
                        let _ = signal::kill(child_pid, Signal::SIGKILL);
                        return Err(anyhow::anyhow!(
                            "Timed out waiting for container child setup pipes"
                        ));
                    }
                }
            }
            _ => Err(anyhow::anyhow!("Can only start a new container")),
        }
    }

    async fn stop(&mut self) -> anyhow::Result<()> {
        match self.status {
            Status::Started => {
                signal::kill(self.pid.ok_or(anyhow::anyhow!("PID missing"))?, Signal::SIGKILL)?;
                self.status = Status::Stopped;
                Ok(())
            }
            _ => Err(anyhow::anyhow!("Can only stop a started container")),
        }
    }

    async fn delete(&mut self) -> anyhow::Result<()> {
        match self.status {
            // No-op. The tmp directory will be cleaned up automatically on drop.
            Status::Stopped => Ok(()),
            _ => return Err(anyhow::anyhow!("Can only delete a stopped container")),
        }
    }

    fn mount(&mut self, source: &str, destination: &str) -> anyhow::Result<()> {
        match self.status {
            Status::Started => {
                let is_directory = Path::new(source).is_dir();
                utils::create_mount_destinaton(self.root.clone(), destination, is_directory)?;
                utils::move_mount_to_namespace(
                    source,
                    destination,
                    self.get_user_namespace_path()?.as_str(),
                    self.get_mount_namespace_path()?.as_str(),
                    false,
                )
                .context("Error moving mount to container namespace")?;
                Ok(())
            }
            _ => Err(anyhow::anyhow!("Can only mount file in a started container")),
        }
    }

    fn mount_readonly(&mut self, source: &str, destination: &str) -> anyhow::Result<()> {
        match self.status {
            Status::Started => {
                let is_directory = Path::new(source).is_dir();
                utils::create_mount_destinaton(self.root.clone(), destination, is_directory)?;
                utils::move_mount_to_namespace(
                    source,
                    destination,
                    self.get_user_namespace_path()?.as_str(),
                    self.get_mount_namespace_path()?.as_str(),
                    true,
                )
                .context("Error moving mount to container namespace")?;
                Ok(())
            }
            _ => Err(anyhow::anyhow!("Can only mount file in a started container")),
        }
    }

    fn get_run_status(&self) -> anyhow::Result<ContainerRunStatus> {
        let pid = self.pid.ok_or(anyhow::anyhow!("PID missing"))?;
        // Signal 0 (None) can be used to check if a process exists.
        // This is more robust than checking if waitpid returns ECHILD
        // because multiple errors conditions map to ECHILD.
        if let Err(Errno::ESRCH) = signal::kill(pid, None) {
            // Process not found (even in a zombie state).
            return Ok(ContainerRunStatus::NotFound);
        }
        // We know the process exists at this point unless if a race killed
        // it after the last check. Confirm it's still alive (non-zombie case)
        // or determine how it was killed (zombie case).
        match waitpid(pid, Some(WaitPidFlag::WNOHANG)) {
            Ok(WaitStatus::StillAlive) => Ok(ContainerRunStatus::Running),
            Ok(WaitStatus::Exited(_, c)) => Ok(ContainerRunStatus::Exited(c)),
            Ok(WaitStatus::Signaled(_, s, _)) => Ok(ContainerRunStatus::Signaled(s as i32)),
            Ok(ws) => Err(anyhow::anyhow!("Unhandled WaitStatus: {:?}", ws)),
            Err(Errno::ECHILD) => Err(anyhow::anyhow!("Exited or not child of calling process")),
            Err(e) => Err(anyhow::anyhow!("Waitpid failed with error: {}", e)),
        }
    }

    fn get_memory_stats(&self) -> anyhow::Result<Option<ContainerMemoryStats>> {
        let pid = match self.pid {
            Some(pid) => pid,
            None => return Ok(None),
        };

        let Ok(proc) = procfs::process::Process::new(pid.as_raw()) else {
            return Ok(None);
        };

        let Ok(statm) = proc.statm() else {
            return Ok(None);
        };
        let status = proc
            .status()
            .inspect_err(|e| log::debug!("Failed to read status for pid {pid}: {e}"))
            .ok();

        let page_size = procfs::page_size();

        let rss_bytes = statm.resident.checked_mul(page_size);

        let virt_bytes = statm.size.checked_mul(page_size);

        let shared_bytes = statm.shared.checked_mul(page_size);

        let data_bytes = statm.data.checked_mul(page_size);

        let peak_rss_bytes =
            status.and_then(|s| s.vmhwm).and_then(|kb| kb.checked_mul(BYTES_PER_KIB));

        let (Some(rss_bytes), Some(virt_bytes), Some(shared_bytes), Some(data_bytes)) =
            (rss_bytes, virt_bytes, shared_bytes, data_bytes)
        else {
            return Ok(None);
        };

        Ok(Some(ContainerMemoryStats {
            rss_bytes,
            peak_rss_bytes,
            virt_bytes,
            shared_bytes,
            data_bytes,
        }))
    }

    async fn checkpoint(&mut self) -> anyhow::Result<()> {
        match self.status {
            Status::Started => {
                if self.state_reset_session.is_some() {
                    anyhow::bail!("Container has already been checkpointed");
                }
                let engine = self.state_reset_engine.clone().ok_or_else(|| {
                    anyhow::anyhow!(
                        "Fast State Reset is not configured or supported in this environment"
                    )
                })?;
                let pid = self.pid.ok_or_else(|| anyhow::anyhow!("PID missing"))?;
                let checkpoint_dir = self.root_dir.path().join(FSR_STATE_DIR);
                let root = self.root.clone();

                let session = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
                    let mut session =
                        engine.create_session(pid.as_raw(), checkpoint_dir, Some(root))?;
                    session.checkpoint()?;
                    Ok(session)
                })
                .await
                .context("Failed to join blocking task for container checkpoint")??;

                self.state_reset_session = Some(session);
                Ok(())
            }
            _ => Err(anyhow::anyhow!("Can only checkpoint a started container")),
        }
    }

    async fn reset(&mut self) -> anyhow::Result<()> {
        match self.status {
            Status::Started => {
                let session = self
                    .state_reset_session
                    .as_mut()
                    .ok_or_else(|| anyhow::anyhow!("Container has not been checkpointed"))?;
                session.reset()?;
                Ok(())
            }
            _ => Err(anyhow::anyhow!("Can only reset a started container")),
        }
    }
}

/// Ends a forked child of the multi-threaded Enforcer. `exit` runs exit handlers and thread-local
/// destructors, which can wait forever on a lock held by a thread that `fork` did not copy.
fn exit_forked_child(status: libc::c_int) -> ! {
    // SAFETY: `_exit` is async-signal-safe and only terminates the calling process.
    unsafe { libc::_exit(status) }
}

/// Marks or closes file descriptors in `[first, last]` using the `close_range(2)` syscall
/// when supported by the running kernel and seccomp filter, falling back to `/proc/self/fd`
/// enumeration otherwise.
// TODO(b/580019861): Use the `close_range(2)` syscall (`libc::close_range`) exclusively and
// remove `close_range_procfs_fallback` once all build, test, and production host kernels and
// container seccomp profiles support `close_range` with `CLOSE_RANGE_CLOEXEC` (Linux 5.11+).
pub fn close_range(
    first: libc::c_uint,
    last: libc::c_uint,
    flags: libc::c_int,
) -> anyhow::Result<()> {
    let supported_flags = (libc::CLOSE_RANGE_CLOEXEC | libc::CLOSE_RANGE_UNSHARE) as libc::c_int;
    if first > last || (flags & !supported_flags) != 0 {
        anyhow::bail!("Invalid arguments to close_range: {}", Errno::EINVAL);
    }

    // SAFETY: `libc::close_range` only modifies file descriptor table state for `[first, last]`.
    if unsafe { libc::close_range(first, last, flags) } == 0 {
        return Ok(());
    }

    match Errno::last() {
        // Fall back to user-space `/proc/self/fd` traversal if the kernel or container seccomp
        // profile does not support `close_range(2)` (`ENOSYS`/`EPERM`) or `CLOSE_RANGE_CLOEXEC`
        // (`EINVAL` on Linux 5.9-5.10, since `first <= last` and `flags` were validated above).
        Errno::ENOSYS | Errno::EPERM | Errno::EINVAL => {
            close_range_procfs_fallback(first, last, flags)
        }
        err => anyhow::bail!("close_range syscall failed: {}", err),
    }
}

/// User-space implementation of the `close_range(2)` syscall interface using `/proc/self/fd`.
///
/// Supports `flags == 0` (closes descriptors in `[first, last]`), `libc::CLOSE_RANGE_CLOEXEC`
/// (sets `FD_CLOEXEC` on descriptors in `[first, last]` without closing them immediately), and
/// `libc::CLOSE_RANGE_UNSHARE` (unshares the file descriptor table before acting).
// TODO(b/580019861): Remove this fallback once `libc::close_range` with `CLOSE_RANGE_CLOEXEC` is
// available across all environments.
pub fn close_range_procfs_fallback(
    first: libc::c_uint,
    last: libc::c_uint,
    flags: libc::c_int,
) -> anyhow::Result<()> {
    let supported_flags = (libc::CLOSE_RANGE_CLOEXEC | libc::CLOSE_RANGE_UNSHARE) as libc::c_int;
    if first > last || (flags & !supported_flags) != 0 {
        anyhow::bail!("Invalid arguments to close_range: {}", Errno::EINVAL);
    }

    if (flags & (libc::CLOSE_RANGE_UNSHARE as libc::c_int)) != 0 {
        sched::unshare(CloneFlags::CLONE_FILES)
            .map_err(|e| anyhow::anyhow!("Failed to unshare files in close_range: {}", e))?;
    }

    // Collect open FDs from `/proc/self/fd` first so the temporary `ReadDir` descriptor
    // is closed before we mutate or close descriptors in `[first, last]`.
    let mut target_fds = Vec::new();
    for entry in
        fs::read_dir("/proc/self/fd").context("Failed to read /proc/self/fd in close_range")?
    {
        let entry = entry.context("Failed to read /proc/self/fd entry in close_range")?;
        if let Some(fd) = entry.file_name().to_str().and_then(|s| s.parse::<libc::c_uint>().ok()) {
            if fd >= first && fd <= last {
                target_fds.push(fd);
            }
        }
    }

    let set_cloexec = (flags & (libc::CLOSE_RANGE_CLOEXEC as libc::c_int)) != 0;
    for fd in target_fds {
        let raw_fd = fd as libc::c_int;
        if set_cloexec {
            // SAFETY: `fcntl(F_GETFD)` reads descriptor flags without side effects.
            let fd_flags = unsafe { libc::fcntl(raw_fd, libc::F_GETFD) };
            if fd_flags < 0 {
                let err = Errno::last();
                if err == Errno::EBADF {
                    continue;
                }
                anyhow::bail!("fcntl(F_GETFD) failed on fd {}: {}", raw_fd, err);
            }
            // SAFETY: `fcntl(F_SETFD)` sets `FD_CLOEXEC` on an open file descriptor.
            if unsafe { libc::fcntl(raw_fd, libc::F_SETFD, fd_flags | libc::FD_CLOEXEC) } < 0 {
                let err = Errno::last();
                if err != Errno::EBADF {
                    anyhow::bail!("fcntl(F_SETFD) failed on fd {}: {}", raw_fd, err);
                }
            }
        } else {
            // SAFETY: `close` closes the descriptor in `[first, last]` as requested by `flags == 0`.
            if unsafe { libc::close(raw_fd) } < 0 {
                let err = Errno::last();
                if err != Errno::EBADF {
                    anyhow::bail!("close failed on fd {}: {}", raw_fd, err);
                }
            }
        }
    }

    Ok(())
}
