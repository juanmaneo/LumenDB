//! `cargo xtask <task>`: thin wrapper around [`xtask::run`].
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

fn execute() -> anyhow::Result<String> {
    let args = std::env::args_os()
        .skip(1)
        .map(|argument| {
            argument
                .into_string()
                .map_err(|invalid| anyhow::anyhow!("argument is not valid UTF-8: {invalid:?}"))
        })
        .collect::<anyhow::Result<Vec<String>>>()?;
    let ctx = xtask::Ctx::from_env()?;
    Ok(xtask::run(&args, &ctx)?)
}

fn main() {
    match execute() {
        Ok(out) => print!("{out}"),
        Err(error) => {
            eprintln!("xtask: {error}");
            std::process::exit(1);
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn library_is_linked() {
        assert!(xtask::USAGE.contains("dev-check"));
    }
}
