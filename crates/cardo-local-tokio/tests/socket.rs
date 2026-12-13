//! Adapted from hrc-runtime's hrc-platform-tokio socket test: concurrency,
//! cancelled accept and read, half-close, and a write cancelled under
//! backpressure with every byte accounted for.
use cardo_local_tokio::{LocalListener, LocalStream};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    time::{Duration, timeout},
};

fn socket_path(name: &str) -> std::path::PathBuf {
    let dir = if cfg!(windows) {
        std::env::current_dir().unwrap()
    } else {
        "/tmp".into()
    };
    dir.join(format!("cl-{name}-{}.sock", std::process::id()))
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_cancel_and_half_close() {
    let path = socket_path("t");
    let _ = std::fs::remove_file(&path);
    let listener = LocalListener::bind(&path).unwrap();
    let short = Duration::from_millis(30);
    assert!(timeout(short, listener.accept()).await.is_err());
    let mut tasks = tokio::task::JoinSet::new();
    for id in 0..64u8 {
        let path = path.clone();
        tasks.spawn(async move {
            let (mut read, mut write) = LocalStream::connect(path).await.unwrap().into_split();
            write.write_u8(id).await.unwrap();
            write.shutdown().await.unwrap();
            assert_eq!(read.read_u8().await.unwrap(), id);
        });
    }
    timeout(Duration::from_secs(15), async {
        for _ in 0..64 {
            let mut peer = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            peer.read_to_end(&mut bytes).await.unwrap();
            assert_eq!(bytes.len(), 1);
            peer.write_all(&bytes).await.unwrap();
        }
        while let Some(task) = tasks.join_next().await {
            task.unwrap();
        }
        let (client, peer) = tokio::join!(LocalStream::connect(&path), listener.accept());
        let mut client = client.unwrap();
        let mut peer = peer.unwrap();
        assert!(timeout(short, peer.read_u8()).await.is_err());
        let block = vec![7; 65536];
        let mut written = 0;
        assert!(
            timeout(short, async {
                loop {
                    written += client.write(&block).await.unwrap();
                }
            })
            .await
            .is_err()
        );
        assert!(written > 0);
        client.shutdown().await.unwrap();
        let mut received = Vec::new();
        peer.read_to_end(&mut received).await.unwrap();
        assert_eq!(received.len(), written);
        assert!(received.iter().all(|b| *b == 7));
    })
    .await
    .unwrap();
    drop(listener);
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn overlong_path_is_refused() {
    let long = socket_path(&"x".repeat(120));
    let error = LocalListener::bind(&long).err().expect("bind refused");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput, "{error}");
    let error = LocalStream::connect(&long)
        .await
        .err()
        .expect("connect refused");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput, "{error}");
}
