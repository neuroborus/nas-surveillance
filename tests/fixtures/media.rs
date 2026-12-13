use std::{
    io::Write,
    process::{Command, Stdio},
    thread,
    time::Duration,
};

use nas_surveillance::{camera::MediaLease, config::Settings};

const EXAMPLE: &str = include_str!("../../config.example.toml");

pub fn authorized_example() -> String {
    EXAMPLE
        .replace("control = []", "control = [{ actor = 1, route = 2 }]")
        .replace("delivery_routes = []", "delivery_routes = [2]")
}

pub fn settings(changes: &[(&str, &str)]) -> Settings {
    let mut input = authorized_example()
        .replace("width = 1920", "width = 160")
        .replace("height = 1080", "height = 90")
        .replace("output_fps = 30", "output_fps = 15")
        .replace("width = 320", "width = 64")
        .replace("height = 180", "height = 36")
        .replace("min_changed_pixels = 1152", "min_changed_pixels = 40")
        .replace(
            "startup_timeout_seconds = 15",
            "startup_timeout_seconds = 3",
        );
    for &(from, to) in changes {
        assert!(input.contains(from), "{from}");
        input = input.replace(from, to);
    }
    Settings::parse(&input).unwrap()
}

pub fn seconds(value: f64) -> Duration {
    Duration::from_secs_f64(value)
}

pub fn read(lease: &MediaLease) -> Vec<u8> {
    let length = lease.info().bytes as usize;
    let mut bytes = vec![0; length];
    let mut offset = 0;
    while offset < length {
        let count = lease.read_at(offset as u64, &mut bytes[offset..]).unwrap();
        assert_ne!(count, 0);
        offset += count;
    }
    assert_eq!(lease.read_at(length as u64, &mut [0]).unwrap(), 0);
    bytes
}

pub fn tool(program: &str, arguments: &[&str], input: &[u8]) -> Vec<u8> {
    let mut child = Command::new(program)
        .args(arguments)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    thread::scope(|scope| {
        let writer = scope.spawn(move || stdin.write_all(input));
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{program}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        writer.join().unwrap().unwrap();
        output.stdout
    })
}
