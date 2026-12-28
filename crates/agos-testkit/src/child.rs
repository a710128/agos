//! Child process guard that reaps/kills spawned test processes on drop.
//!
//! Spec: docs/architecture/repository.md

use std::io;
use std::process::{Child, Command, ExitStatus, Output, Stdio};

/// A spawned child process that is killed and reaped on drop.
///
/// Use [`spawn_piped`] to capture stdout/stderr via [`wait_with_output`];
/// dropping the guard while the child is still running prevents orphan test
/// processes without panicking on cleanup errors.
#[derive(Debug)]
pub struct ChildGuard {
    child: Option<Child>,
}

impl ChildGuard {
    /// Spawn `command` with the caller's stdio configuration.
    pub fn spawn(mut command: Command) -> io::Result<Self> {
        command.spawn().map(|child| Self { child: Some(child) })
    }

    /// Spawn `command` with piped stdout and stderr.
    pub fn spawn_piped(mut command: Command) -> io::Result<Self> {
        command.stdout(Stdio::piped()).stderr(Stdio::piped());
        Self::spawn(command)
    }

    /// OS process id of the guarded child.
    pub fn id(&self) -> u32 {
        self.child
            .as_ref()
            .expect("child guard still owns a child process")
            .id()
    }

    /// Mutably borrow the underlying child for advanced operations.
    pub fn child_mut(&mut self) -> &mut Child {
        self.child
            .as_mut()
            .expect("child guard still owns a child process")
    }

    /// Check whether the child has exited without blocking.
    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        self.child
            .as_mut()
            .expect("child guard still owns a child process")
            .try_wait()
    }

    /// Kill the child if it is still running.
    pub fn kill(&mut self) -> io::Result<()> {
        let Some(child) = self.child.as_mut() else {
            return Ok(());
        };
        if child.try_wait()?.is_some() {
            return Ok(());
        }
        match child.kill() {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::InvalidInput => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// Wait for the child to exit and return its status.
    pub fn wait(&mut self) -> io::Result<ExitStatus> {
        self.child
            .as_mut()
            .expect("child guard still owns a child process")
            .wait()
    }

    /// Wait for the child and collect its piped stdout/stderr.
    pub fn wait_with_output(mut self) -> io::Result<Output> {
        let child = self
            .child
            .take()
            .expect("child guard still owns a child process");
        child.wait_with_output()
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        if matches!(child.try_wait(), Ok(Some(_))) {
            return;
        }
        let _ = child.kill();
        let _ = child.wait();
    }
}
