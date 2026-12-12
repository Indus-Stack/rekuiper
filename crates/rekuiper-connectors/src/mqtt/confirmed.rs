//! Confirmed sends are serialized. A packet identifier only belongs to one
//! live request, even when its caller cancels or the MQTT session is resumed.
use super::{MqttReconnect, SinkConnection};
use anyhow::{Context, Result};
use rumqttc::{AsyncClient, Event, MqttOptions, Outgoing, Packet, QoS};
use std::{
    sync::{
        atomic::Ordering::{Relaxed, Release},
        Arc,
    },
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot},
    time::{timeout_at, Instant},
};

struct Publish {
    topic: String,
    bytes: Vec<u8>,
    deadline: Instant,
    response: oneshot::Sender<Result<()>>,
}

pub(super) struct Sender {
    tx: mpsc::Sender<Publish>,
    timeout: Duration,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Sender {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Sender {
    pub(super) async fn send(
        &self,
        sink: &super::MqttSink,
        topic: &str,
        bytes: Vec<u8>,
    ) -> Result<()> {
        let deadline = Instant::now() + self.timeout;
        timeout_at(deadline, sink.ensure_connected())
            .await
            .context("MQTT connection deadline expired before publish")??;
        let (response, rx) = oneshot::channel();
        timeout_at(deadline, async {
            self.tx
                .send(Publish {
                    topic: topic.into(),
                    bytes,
                    deadline,
                    response,
                })
                .await
                .map_err(|_| anyhow::anyhow!("MQTT confirmation driver closed"))?;
            rx.await.context("MQTT confirmation driver stopped")?
        })
        .await
        .context("MQTT confirmation deadline expired; delivery unknown")?
    }
}

pub(super) fn start(
    opts: MqttOptions,
    qos: QoS,
    ms: u64,
    connection: Arc<SinkConnection>,
) -> Sender {
    let (tx, mut rx) = mpsc::channel::<Publish>(1);
    let task = tokio::spawn(async move {
        let (client, mut driver) = AsyncClient::new(opts, 1);
        let stats = &connection.stats;
        let mut retry = MqttReconnect::new();
        let mut active: Option<(oneshot::Sender<Result<()>>, Instant, Instant)> = None;
        let mut packet_id = None;
        loop {
            let deadline = active.as_ref().map(|(_, _, deadline)| *deadline);
            tokio::select! {
                biased;
                _=async { if let Some(deadline)=deadline{tokio::time::sleep_until(deadline).await;} }, if deadline.is_some()=>{
                    if let Some((reply,_,_))=active.take(){
                        stats.ambiguous.fetch_add(1,Relaxed);
                        let _=reply.send(Err(anyhow::anyhow!("MQTT confirmation timed out; delivery unknown")));
                    }
                    // Discard stale responses and local retransmits before
                    // admitting another publish. Preserve the packet sequence.
                    stats.online.store(false,Release);
                    driver.clean();
                    driver.pending.clear();
                    driver.state.events.clear();
                    packet_id=None;
                }
                msg=rx.recv(),if active.is_none() && stats.online.load(Relaxed)=>{
                    let Some(msg)=msg else{break};
                    if msg.response.is_closed() || Instant::now()>=msg.deadline{continue;}
                    if client.try_publish(msg.topic,qos,false,msg.bytes).is_err(){
                        let _=msg.response.send(Err(anyhow::anyhow!("MQTT publish rejected before send")));
                        continue;
                    }
                    active=Some((msg.response,Instant::now(),msg.deadline));
                }
                event=driver.poll()=>match event{
                    Ok(Event::Incoming(Packet::ConnAck(ack)))=>{
                        if retry.established {stats.reconnects.fetch_add(1,Relaxed);}
                        retry.connected();
                        if !ack.session_present {
                            if let Some((reply,_,_))=active.take(){
                                stats.ambiguous.fetch_add(1,Relaxed);
                                let _=reply.send(Err(anyhow::anyhow!("MQTT session lost before confirmation; delivery unknown")));
                                packet_id=None;
                            }
                        }else if active.is_some(){
                            stats.retransmits.fetch_add(1,Relaxed);
                        }
                        stats.online.store(true,Release);
                        connection.connack.notify_waiters();
                    }
                    Ok(Event::Outgoing(Outgoing::Publish(id))) if active.is_some()=>packet_id=Some(id),
                    Ok(Event::Incoming(packet))=>{
                        let id=match packet{
                            Packet::PubAck(ack) if qos==QoS::AtLeastOnce=>ack.pkid,
                            Packet::PubComp(ack) if qos==QoS::ExactlyOnce=>ack.pkid,
                            _=>continue,
                        };
                        if packet_id==Some(id){
                            if let Some((reply,start,_))=active.take(){
                                stats.confirm_us.store(start.elapsed().as_micros() as u64,Relaxed);
                                stats.confirmed.fetch_add(1,Relaxed);
                                let _=reply.send(Ok(()));
                            }
                            packet_id=None;
                        }
                    }
                    Ok(_)=>{}
                    Err(_)=>{
                        stats.online.store(false,Release);
                        if let Some(end)=deadline {
                            let _=timeout_at(end,retry.wait()).await;
                        } else {
                            retry.wait().await;
                        }
                    }
                }
            }
        }
    });
    Sender {
        tx,
        task,
        timeout: Duration::from_millis(ms),
    }
}
