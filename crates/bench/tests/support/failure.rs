//! The error text of a command line that must fail.

use crate::command::cmd;

/// The error text of `line`, which must fail.
pub fn err(line: &str) -> String {
    cmd(line).expect_err("the command should fail").to_string()
}
