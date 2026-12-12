use rekuiper_connectors::{MqttConfig, MqttSink};
use rekuiper_core::DeliveryStats;
use std::{
    sync::{atomic::Ordering::Relaxed, Arc},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

async fn frame(socket: &mut TcpStream) -> (u8, Vec<u8>) {
    let tag = socket.read_u8().await.unwrap();
    let mut size = 0;
    for shift in [0, 7, 14, 21] {
        let b = socket.read_u8().await.unwrap();
        size |= ((b & 127) as usize) << shift;
        if b < 128 {
            break;
        }
    }
    assert!(size < 4096);
    let mut body = vec![0; size];
    socket.read_exact(&mut body).await.unwrap();
    (tag, body)
}
async fn accept(listener: &TcpListener, session: bool) -> TcpStream {
    let (mut s, _) = listener.accept().await.unwrap();
    assert_eq!(frame(&mut s).await.0, 0x10);
    s.write_all(&[0x20, 2, session as u8, 0]).await.unwrap();
    s
}
async fn publish(socket: &mut TcpStream) -> [u8; 2] {
    let (tag, body) = frame(socket).await;
    assert_eq!(tag >> 4, 3);
    let pos = u16::from_be_bytes([body[0], body[1]]) as usize + 2;
    assert_eq!(&body[pos + 2..], b"payload");
    [body[pos], body[pos + 1]]
}
async fn setup(qos: u8, ms: u64) -> (TcpListener, Arc<MqttSink>, Arc<DeliveryStats>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stats = Arc::new(DeliveryStats::default());
    let sink = MqttSink::with_stats(
        MqttConfig {
            server: format!("tcp://{}", listener.local_addr().unwrap()),
            topic: "out".into(),
            client_id: Some("stable".into()),
            clean_session: Some(false),
            qos,
            confirm_timeout_ms: Some(ms),
            ..Default::default()
        },
        stats.clone(),
    )
    .unwrap();
    (listener, Arc::new(sink), stats)
}

#[tokio::test]
async fn confirmation_requires_final_protocol_ack() {
    timeout(Duration::from_secs(8), async {
        for qos in [1, 2] {
            let (listener, sink, stats) = setup(qos, 2000).await;
            let mut s = accept(&listener, false).await;
            let tx = tokio::spawn(async move { sink.send_raw(b"payload".to_vec()).await });
            let [a, b] = publish(&mut s).await;
            if qos == 2 {
                s.write_all(&[0x50, 2, a, b]).await.unwrap();
                assert_eq!(frame(&mut s).await, (0x62, vec![a, b]));
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
            assert!(!tx.is_finished());
            s.write_all(&[if qos == 1 { 0x40 } else { 0x70 }, 2, a, b])
                .await
                .unwrap();
            tx.await.unwrap().unwrap();
            assert_eq!(stats.confirmed.load(Relaxed), 1);
            assert_eq!(stats.ambiguous.load(Relaxed), 0);
        }
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn interrupted_publish_only_replays_for_a_resumed_session() {
    timeout(Duration::from_secs(8), async {
        for resume in [false, true] {
            let (listener, sink, stats) = setup(1, 2500).await;
            let mut s = accept(&listener, false).await;
            let tx = tokio::spawn(async move { sink.send_raw(b"payload".to_vec()).await });
            let id = publish(&mut s).await;
            drop(s);
            let mut s = accept(&listener, resume).await;
            if resume {
                assert_eq!(publish(&mut s).await, id);
                s.write_all(&[0x40, 2, id[0], id[1]]).await.unwrap();
            }
            assert_eq!(tx.await.unwrap().is_ok(), resume);
            assert_eq!(stats.retransmits.load(Relaxed), u64::from(resume));
            assert_eq!(stats.ambiguous.load(Relaxed), u64::from(!resume));
        }
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn cancelled_caller_cannot_transfer_its_ack_to_the_next_publish() {
    timeout(Duration::from_secs(6), async {
        let (listener, sink, stats) = setup(1, 2500).await;
        let mut s = accept(&listener, false).await;
        let first = sink.clone();
        let a = tokio::spawn(async move { first.send_raw(b"payload".to_vec()).await });
        let [hi, lo] = publish(&mut s).await;
        a.abort();
        assert!(a.await.unwrap_err().is_cancelled());
        let b = tokio::spawn(async move { sink.send_raw(b"payload".to_vec()).await });
        s.write_all(&[0x40, 2, hi, lo]).await.unwrap();
        let next = publish(&mut s).await;
        assert_ne!(next, [hi, lo]);
        assert!(!b.is_finished());
        s.write_all(&[0x40, 2, next[0], next[1]]).await.unwrap();
        b.await.unwrap().unwrap();
        assert_eq!(stats.confirmed.load(Relaxed), 2);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn persistent_qos2_resumes_pubrel_after_disconnect_before_pubcomp() {
    timeout(Duration::from_secs(8), async {
        let (listener, sink, stats) = setup(2, 4000).await;
        let mut s = accept(&listener, false).await;
        let send = tokio::spawn(async move { sink.send_raw(b"payload".to_vec()).await });
        let [hi, lo] = publish(&mut s).await;
        s.write_all(&[0x50, 2, hi, lo]).await.unwrap();
        assert_eq!(frame(&mut s).await, (0x62, vec![hi, lo]));
        drop(s);
        let mut s = accept(&listener, true).await;
        assert_eq!(frame(&mut s).await, (0x62, vec![hi, lo]));
        assert!(!send.is_finished());
        s.write_all(&[0x70, 2, hi, lo]).await.unwrap();
        send.await.unwrap().unwrap();
        assert_eq!(stats.retransmits.load(Relaxed), 1);
        assert_eq!(stats.confirmed.load(Relaxed), 1);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn late_ack_cannot_complete_next_send() {
    timeout(Duration::from_secs(6), async {
        let (listener, sink, stats) = setup(1, 350).await;
        let mut s = accept(&listener, false).await;
        let first = sink.clone();
        let tx = tokio::spawn(async move { first.send_raw(b"payload".to_vec()).await });
        let [a, b] = publish(&mut s).await;
        assert!(tx.await.unwrap().is_err());
        let mut fresh = accept(&listener, false).await;
        let _ = s.write_all(&[0x40, 2, a, b]).await;
        let tx = tokio::spawn(async move { sink.send_raw(b"payload".to_vec()).await });
        let [c, d] = publish(&mut fresh).await;
        assert!(!tx.is_finished());
        fresh.write_all(&[0x40, 2, c, d]).await.unwrap();
        tx.await.unwrap().unwrap();
        assert_eq!(stats.confirmed.load(Relaxed), 1);
        assert_eq!(stats.ambiguous.load(Relaxed), 1);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn subscription_is_only_ready_after_suback_and_session_resume() {
    use rekuiper_connectors::MqttSource;
    use rekuiper_core::StreamBus;
    timeout(Duration::from_secs(8), async {
        for denied in [0x80, 0] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let config = MqttConfig {
                server: format!("tcp://{}", listener.local_addr().unwrap()),
                topic: "in".into(),
                client_id: Some("stable-in".into()),
                clean_session: Some(false),
                qos: 1,
                ..Default::default()
            };
            let (notify, mut states) = tokio::sync::mpsc::unbounded_channel::<String>();
            let (_stop, cancel) = tokio::sync::watch::channel(false);
            let task = MqttSource::new(config, StreamBus::new().get_or_create("s"))
                .with_status_callback(Some(Arc::new(move |_, _, status, _| {
                    let _ = notify.send(status.to_string());
                })))
                .spawn(cancel);
            assert_eq!(states.recv().await.unwrap(), "connecting");
            let mut s = accept(&listener, false).await;
            assert_eq!(states.recv().await.unwrap(), "connected");
            let (tag, body) = frame(&mut s).await;
            assert_eq!(tag, 0x82);
            assert!(states.try_recv().is_err());
            s.write_all(&[0x90, 3, body[0], body[1], 1]).await.unwrap();
            assert_eq!(states.recv().await.unwrap(), "subscribed");
            drop(s);
            assert_eq!(states.recv().await.unwrap(), "disconnected");
            let mut resumed = accept(&listener, true).await;
            assert_eq!(states.recv().await.unwrap(), "subscribed");
            assert!(timeout(Duration::from_millis(150), resumed.read_u8())
                .await
                .is_err());
            drop(resumed);
            assert_eq!(states.recv().await.unwrap(), "disconnected");
            let mut expired = accept(&listener, false).await;
            assert_eq!(states.recv().await.unwrap(), "connected");
            let (tag, body) = frame(&mut expired).await;
            assert_eq!(tag, 0x82);
            expired
                .write_all(&[0x90, 3, body[0], body[1], denied])
                .await
                .unwrap();
            assert_eq!(states.recv().await.unwrap(), "rejected");
            task.await.unwrap();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn refused_handshake_never_admits_a_publish() {
    timeout(Duration::from_secs(6), async {
        let (listener, sink, stats) = setup(1, 200).await;
        let (mut s, _) = listener.accept().await.unwrap();
        assert_eq!(frame(&mut s).await.0, 0x10);
        s.write_all(&[0x20, 2, 0, 5]).await.unwrap();
        drop(s);
        let err = timeout(Duration::from_secs(1), sink.send_raw(b"payload".to_vec()))
            .await
            .unwrap()
            .unwrap_err();
        assert!(err.to_string().contains("before publish"));
        assert!(!sink.is_connected());
        assert_eq!(stats.confirmed.load(Relaxed), 0);
    })
    .await
    .unwrap();
}
