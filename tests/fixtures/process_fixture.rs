use std::io::Read;
use std::time::Duration;

// The fixture intentionally leaves a child running so tree-kill tests can
// observe whether the supervisor cleans it up.
#[allow(clippy::zombie_processes)]
fn main() {
    let args: Vec<String> = std::env::args().collect();

    if args.iter().any(|arg| arg == "--read-stdin") {
        let mut buffer = Vec::new();
        let _ = std::io::stdin().read_to_end(&mut buffer);
        println!("stdin closed");
        return;
    }

    if args.iter().any(|arg| arg == "--print") {
        println!("hello stdout");
        eprintln!("hello stderr");
    }

    if let Some(index) = args.iter().position(|arg| arg == "--print-env")
        && let Some(name) = args.get(index + 1)
    {
        println!("env={}", std::env::var(name).unwrap_or_default());
    }

    if let Some(index) = args.iter().position(|arg| arg == "--exit") {
        let code = args
            .get(index + 1)
            .and_then(|value| value.parse::<i32>().ok())
            .unwrap_or(0);
        std::process::exit(code);
    }

    if args.iter().any(|arg| arg == "--spawn-child") {
        let exe = std::env::current_exe().expect("current exe");
        let child = std::process::Command::new(exe)
            .arg("--sleep")
            .arg("30000")
            .spawn()
            .expect("spawn child");
        println!("child={}", child.id());
        std::thread::sleep(Duration::from_secs(30));
        return;
    }

    if let Some(index) = args.iter().position(|arg| arg == "--sleep") {
        let millis = args
            .get(index + 1)
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(1_000);
        std::thread::sleep(Duration::from_millis(millis));
        return;
    }

    std::thread::sleep(Duration::from_secs(30));
}
