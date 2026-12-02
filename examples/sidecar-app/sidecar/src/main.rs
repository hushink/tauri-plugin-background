use std::io::Read;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

fn main() {
    println!(
        "background sidecar started pid={} args={:?}",
        std::process::id(),
        std::env::args().skip(1).collect::<Vec<_>>()
    );

    let stop = Arc::new(AtomicBool::new(false));
    let reader_stop = stop.clone();

    std::thread::spawn(move || {
        let mut stdin = std::io::stdin();
        let mut buffer = [0_u8; 64];
        loop {
            match stdin.read(&mut buffer) {
                Ok(0) | Err(_) => {
                    reader_stop.store(true, Ordering::SeqCst);
                    break;
                }
                Ok(_) => {}
            }
        }
    });

    let mut ticks = 0_u64;
    while !stop.load(Ordering::SeqCst) {
        ticks += 1;
        println!("sidecar tick {ticks}");
        std::thread::sleep(Duration::from_secs(1));
    }

    println!("background sidecar exiting after stdin close");
}
