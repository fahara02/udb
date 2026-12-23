// Crate lint gates. Keep these at warn until the public surface is explicit
// enough to promote unused/dead code to deny.
#![warn(unused)]
#![warn(dead_code)]

mod cli;

/// Windows gives the main thread 1 MiB of stack, which a command that runs the
/// auth or migration services overflows (`udb auth bootstrap user`, and so
/// `udb dev up --embedded`). Every command runs on a thread with room instead;
/// the memory is only reserved, not used.
const COMMAND_STACK_BYTES: usize = 64 * 1024 * 1024;

fn main() {
    let command = std::thread::Builder::new()
        .name("udb".to_string())
        .stack_size(COMMAND_STACK_BYTES)
        .spawn(cli::run)
        .expect("start the command thread");
    if command.join().is_err() {
        // The panic message is already on stderr; keep Rust's panic exit code.
        std::process::exit(101);
    }
}
