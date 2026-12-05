use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

use metis::Store;

#[test]
fn acknowledged_writes_survive_a_killed_cli() {
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!("metis-crash-{}-{stamp}", std::process::id()));
    let mut child = Command::new(env!("CARGO_BIN_EXE_metis"))
        .arg(&path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();

    let mut input = child.stdin.take().unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let mut acknowledgements = String::new();
    let exchange = (|| -> std::io::Result<()> {
        input.write_all(b"put keep value\nput gone value\ndelete gone\n")?;
        for _ in 0..3 {
            output.read_line(&mut acknowledgements)?;
        }
        Ok(())
    })();
    let killed = child.kill();
    let waited = child.wait();
    let result = Store::open(&path).map(|mut store| (store.get(b"keep"), store.get(b"gone")));
    std::fs::remove_file(&path).unwrap();

    exchange.unwrap();
    killed.unwrap();
    assert!(!waited.unwrap().success());
    assert_eq!(acknowledgements, "OK\nOK\nOK\n");
    let (keep, gone) = result.unwrap();
    assert_eq!(keep.unwrap().as_deref(), Some(&b"value"[..]));
    assert_eq!(gone.unwrap(), None);
}
