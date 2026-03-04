use std::time::Duration;

use logpipe::shutdown::Shutdown;
use logpipe::sources::Source;
use logpipe::sources::file::FileSource;
use logpipe::sources::tcp::TcpSource;
use tokio::io::AsyncWriteExt;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tcp_source_reads_newline_delimited_messages() {
    let std_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind test port");
    let addr = std_listener.local_addr().expect("read local addr");
    drop(std_listener);

    let source = TcpSource::new("tcp_test", addr.to_string());
    let (tx, mut rx) = tokio::sync::mpsc::channel(32);
    let shutdown = Shutdown::new();

    let task = tokio::spawn({
        let shutdown_signal = shutdown.subscribe();
        async move { Box::new(source).run(tx, shutdown_signal).await }
    });

    let mut stream = loop {
        match tokio::net::TcpStream::connect(addr).await {
            Ok(stream) => break stream,
            Err(_) => tokio::time::sleep(Duration::from_millis(25)).await,
        }
    };

    stream
        .write_all(b"first line\nsecond line\n")
        .await
        .expect("write test logs");

    let first = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("timed out waiting for first event")
        .expect("source channel closed unexpectedly");
    let second = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("timed out waiting for second event")
        .expect("source channel closed unexpectedly");

    assert_eq!(first.message, "first line");
    assert_eq!(second.message, "second line");
    assert!(first.metadata.contains_key("client_ip"));

    shutdown.trigger();
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("timed out waiting for tcp source shutdown")
        .expect("tcp source task panicked")
        .expect("tcp source returned error");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_source_tails_and_updates_checkpoint() {
    let temp = tempfile::tempdir().expect("create tempdir");
    let file_path = temp.path().join("app.log");
    let checkpoint_path = temp.path().join("checkpoint.json");

    std::fs::write(&file_path, "line one\nline two\n").expect("write seed data");

    let source = FileSource::new(
        "file_test",
        file_path.clone(),
        checkpoint_path.clone(),
        true,
        50,
    );

    let (tx, mut rx) = tokio::sync::mpsc::channel(32);
    let shutdown = Shutdown::new();

    let task = tokio::spawn({
        let shutdown_signal = shutdown.subscribe();
        async move { Box::new(source).run(tx, shutdown_signal).await }
    });

    let first = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("timed out waiting for first tailed line")
        .expect("source channel closed unexpectedly");
    let second = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("timed out waiting for second tailed line")
        .expect("source channel closed unexpectedly");

    assert_eq!(first.message, "line one");
    assert_eq!(second.message, "line two");

    let mut file = tokio::fs::OpenOptions::new()
        .append(true)
        .open(&file_path)
        .await
        .expect("open tailed file for append");
    file.write_all(b"line three\n")
        .await
        .expect("append third line");
    file.flush().await.expect("flush appended data");

    let third = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("timed out waiting for third tailed line")
        .expect("source channel closed unexpectedly");
    assert_eq!(third.message, "line three");

    shutdown.trigger();
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("timed out waiting for file source shutdown")
        .expect("file source task panicked")
        .expect("file source returned error");

    assert!(checkpoint_path.exists(), "checkpoint file was not written");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_source_reads_from_start_after_rotation() {
    let temp = tempfile::tempdir().expect("create tempdir");
    let file_path = temp.path().join("app.log");
    let rotated_path = temp.path().join("app.log.1");
    let replacement_path = temp.path().join("replacement.log");
    let checkpoint_path = temp.path().join("checkpoint.json");

    std::fs::write(&file_path, "seed line\n").expect("write seed data");

    let source = FileSource::new(
        "file_rotate_test",
        file_path.clone(),
        checkpoint_path.clone(),
        false,
        25,
    );

    let (tx, mut rx) = tokio::sync::mpsc::channel(32);
    let shutdown = Shutdown::new();

    let task = tokio::spawn({
        let shutdown_signal = shutdown.subscribe();
        async move { Box::new(source).run(tx, shutdown_signal).await }
    });

    // start_at_beginning=false should ignore historical data.
    assert!(
        tokio::time::timeout(Duration::from_millis(200), rx.recv())
            .await
            .is_err(),
        "unexpectedly received seed data"
    );

    let mut file = tokio::fs::OpenOptions::new()
        .append(true)
        .open(&file_path)
        .await
        .expect("open tailed file for append");
    file.write_all(b"before rotate\n")
        .await
        .expect("append line before rotation");
    file.flush().await.expect("flush pre-rotation line");

    let before_rotate = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("timed out waiting for pre-rotation line")
        .expect("source channel closed unexpectedly");
    assert_eq!(before_rotate.message, "before rotate");

    std::fs::write(&replacement_path, "after rotate\n").expect("write replacement file content");
    std::fs::rename(&file_path, &rotated_path).expect("rotate old file");
    std::fs::rename(&replacement_path, &file_path).expect("move replacement into place");

    let after_rotate = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("timed out waiting for post-rotation line")
        .expect("source channel closed unexpectedly");
    assert_eq!(after_rotate.message, "after rotate");

    shutdown.trigger();
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("timed out waiting for file source shutdown")
        .expect("file source task panicked")
        .expect("file source returned error");
}
