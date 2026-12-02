//! Thin wrapper around [`lumen_bench::run`].
#![deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::Write as _;
use std::process::ExitCode;

fn main() -> std::io::Result<ExitCode> {
    let args = std::env::args_os()
        .skip(1)
        .map(|arg| {
            arg.into_string()
                .map_err(|invalid| anyhow::anyhow!("invalid UTF-8 argument: {invalid:?}"))
        })
        .collect::<anyhow::Result<Vec<_>>>();
    // Every command's output ends in a newline, and stdout is line buffered,
    // so `write_all` has already pushed every byte out and there is no
    // buffered tail left for a separate flush to fail on.
    let result = args
        .and_then(|arguments| Ok(lumen_bench::run(&arguments)?))
        .and_then(|out| {
            std::io::stdout().lock().write_all(out.as_bytes())?;
            Ok(())
        });
    match result {
        Ok(()) => Ok(ExitCode::SUCCESS),
        Err(error) => {
            writeln!(std::io::stderr().lock(), "error: {error}")?;
            Ok(ExitCode::from(2))
        }
    }
}
