//! A `bench serve` process, started and stopped by a test.

use std::io::{self, BufRead, BufReader, Read};
use std::process::{Child, ChildStdout, Command, ExitStatus, Stdio};

/// A `bench serve` process. Killed when dropped, so that a failing test
/// leaves nothing behind.
pub struct Node {
    pub id: u64,
    pub raft: String,
    pub client: String,
    child: Child,
    stdout: BufReader<ChildStdout>,
}

impl Node {
    /// Starts `bench` with the arguments in `line`, and reads the startup line
    /// `node ID listening: raft ADDR, client ADDR` that it prints first.
    pub fn start(line: &str) -> Node {
        let mut child = Command::new(env!("CARGO_BIN_EXE_bench"))
            .args(line.split_whitespace())
            .stdout(Stdio::piped())
            .spawn()
            .expect("start the bench binary");
        let mut stdout = BufReader::new(child.stdout.take().expect("the child's stdout is piped"));
        let mut announcement = String::new();
        stdout.read_line(&mut announcement).expect("read the startup line");
        let (id, rest) = announcement
            .trim()
            .strip_prefix("node ")
            .and_then(|rest| rest.split_once(" listening: raft "))
            .expect("the startup line names the node");
        let (raft, client) = rest.split_once(", client ").expect("the startup line names both ports");
        Node {
            id: id.parse().expect("the node id is a number"),
            raft: raft.to_string(),
            client: client.to_string(),
            child,
            stdout,
        }
    }

    /// Kills the node and waits for it to exit.
    pub fn kill(&mut self) -> io::Result<()> {
        self.child.kill()?;
        self.child.wait()?;
        Ok(())
    }

    /// Waits for the node to exit: its status, and what it printed after the
    /// startup line.
    pub fn finish(&mut self) -> (ExitStatus, String) {
        let mut rest = String::new();
        self.stdout
            .read_to_string(&mut rest)
            .expect("read the rest of the output");
        let status = self.child.wait().expect("wait for the node to exit");
        (status, rest)
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        // Best effort: a node that already exited has nothing left to kill, and
        // the test that owned it has already reported what it needed to.
        let _ = self.kill();
    }
}
