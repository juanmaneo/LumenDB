pub fn err_kind<T: std::fmt::Debug>(result: pcapfast::Result<T>) -> String {
    format!(
        "{:?}",
        result.expect_err("malformed input or failed I/O must return an error")
    )
}
