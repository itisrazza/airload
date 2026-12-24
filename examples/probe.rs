//! Small native payload for testing Airload without a game engine.
fn main() {
    println!(
        "Hello from {}/{}!",
        std::env::consts::OS,
        std::env::consts::ARCH
    );
    for arg in std::env::args().skip(1) {
        match arg.as_str() {
            "--asset" => println!("{}", std::fs::read_to_string("asset.txt").unwrap()),
            "--wait" => {
                println!("pid={}", std::process::id());
                std::thread::sleep(std::time::Duration::from_secs(60));
            }
            "--fail" => {
                eprintln!("probe failed intentionally");
                std::process::exit(7)
            }
            _ => println!("{arg}"),
        }
    }
}
