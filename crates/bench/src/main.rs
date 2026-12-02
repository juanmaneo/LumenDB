//! Thin wrapper around [`lumen_bench::run`].
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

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
    let result = args
        .and_then(|arguments| Ok(lumen_bench::run(&arguments)?))
        .and_then(|out| {
            let mut stdout = std::io::stdout().lock();
            stdout.write_all(out.as_bytes())?;
            stdout.flush()?;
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

#[cfg(test)]
mod tests {
    #[test]
    fn library_is_linked() {
        assert!(lumen_bench::run(&[]).unwrap().starts_with("usage"));
    }
}
