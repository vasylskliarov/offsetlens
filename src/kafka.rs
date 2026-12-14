//! A bounded PLAINTEXT snapshot. No consumer, subscription, fetch or offset writes.
use bytes::{Bytes, BytesMut};
use kafka_protocol::{
    messages::{
        list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic},
        metadata_request::MetadataRequestTopic,
        BrokerId, FindCoordinatorRequest, GroupId, ListOffsetsRequest, MetadataRequest,
        OffsetFetchRequest, RequestHeader, ResponseHeader, TopicName,
    },
    protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes},
};
use offsetlens::{Sample, Snapshot};
use std::{collections::BTreeMap, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

type Result<T> = std::result::Result<T, String>;
const CONNECTION: &str = "broker unavailable; check PLAINTEXT host, port and advertised listeners";
const PROTOCOL: &str = "invalid Kafka response; check broker version and listener protocol";
const EMPTY: &str =
    "group not found or no visible commits; check group ID and Describe permissions";

pub struct Config {
    pub brokers: String,
    pub group: String,
    pub interval: Duration,
    pub timeout: Duration,
}

fn check(code: i16) -> Result<()> {
    match code {
        0 => Ok(()),
        29 => Err("topic authorization failed; check Describe on the group's topics".into()),
        30 => Err("group authorization failed; check Describe on the group".into()),
        69 => Err(EMPTY.into()),
        14..=16 => Err("group coordinator unavailable; retry after coordinator election".into()),
        3 | 5 | 6 | 74 => {
            Err("topic or partition leader unavailable; retry after metadata refresh".into())
        }
        _ => Err(format!(
            "Kafka returned error code {code}; check broker status and permissions"
        )),
    }
}

async fn connect(host: &str, port: i32) -> Result<TcpStream> {
    let port = u16::try_from(port).map_err(|_| PROTOCOL)?;
    TcpStream::connect((host, port))
        .await
        .map_err(|_| CONNECTION.into())
}

// Only one request in flight on a socket. Never forward broker error text or commit metadata.
async fn exchange<R: Request>(
    stream: &mut TcpStream,
    version: i16,
    request: R,
) -> Result<R::Response> {
    let header = RequestHeader::default()
        .with_request_api_key(R::KEY)
        .with_request_api_version(version)
        .with_correlation_id(i32::from(R::KEY))
        .with_client_id(Some(StrBytes::from_static_str("offsetlens")));
    let mut buf = BytesMut::new();
    header
        .encode(&mut buf, R::header_version(version))
        .map_err(|_| PROTOCOL)?;
    request.encode(&mut buf, version).map_err(|_| PROTOCOL)?;
    stream
        .write_u32(buf.len() as u32)
        .await
        .map_err(|_| CONNECTION)?;
    stream.write_all(&buf).await.map_err(|_| CONNECTION)?;
    let len = stream.read_u32().await.map_err(|_| CONNECTION)?;
    if !(4..=16 * 1024 * 1024).contains(&len) {
        return Err(PROTOCOL.into());
    }
    let mut data = vec![0; len as usize];
    stream.read_exact(&mut data).await.map_err(|_| CONNECTION)?;
    let mut bytes = Bytes::from(data);
    let reply = ResponseHeader::decode(&mut bytes, R::Response::header_version(version))
        .map_err(|_| PROTOCOL)?;
    if reply.correlation_id != header.correlation_id {
        return Err(PROTOCOL.into());
    }
    R::Response::decode(&mut bytes, version).map_err(|_| PROTOCOL.into())
}

impl Config {
    pub async fn snapshot(&self) -> Result<Snapshot> {
        timeout(self.timeout, self.read())
            .await
            .map_err(|_| "Kafka snapshot timed out; check network and --timeout-ms")?
    }

    async fn bootstrap(&self) -> Result<TcpStream> {
        let mut remaining = self.brokers.split(',').count();
        for address in self.brokers.split(',') {
            if let Ok(Ok(stream)) =
                timeout(self.timeout / remaining as u32, TcpStream::connect(address)).await
            {
                return Ok(stream);
            }
            remaining -= 1;
        }
        Err(CONNECTION.into())
    }

    async fn read(&self) -> Result<Snapshot> {
        let mut bootstrap = self.bootstrap().await?;
        let key = StrBytes::from_string(self.group.clone());
        let coordinator = exchange(
            &mut bootstrap,
            2,
            FindCoordinatorRequest::default().with_key(key.clone()),
        )
        .await?;
        check(coordinator.error_code)?;
        let mut stream = connect(&coordinator.host, coordinator.port).await?;
        let offsets = exchange(
            &mut stream,
            5,
            OffsetFetchRequest::default()
                .with_group_id(GroupId(key))
                .with_topics(None),
        )
        .await?;
        check(offsets.error_code)?;
        if offsets.topics.is_empty() {
            return Err(EMPTY.into());
        }
        let mut committed = BTreeMap::new();
        let mut topics = Vec::new();
        for t in offsets.topics {
            topics.push(MetadataRequestTopic::default().with_name(Some(t.name.clone())));
            for p in t.partitions {
                check(p.error_code)?;
                if p.committed_offset < -1 {
                    return Err(PROTOCOL.into());
                }
                if p.committed_offset >= 0 {
                    committed.insert(
                        (t.name.clone(), p.partition_index),
                        p.committed_offset as u64,
                    );
                }
            }
        }
        let metadata = exchange(
            &mut bootstrap,
            8,
            MetadataRequest::default()
                .with_topics(Some(topics))
                .with_allow_auto_topic_creation(false),
        )
        .await?;
        // Include even partitions without a commit on each discovered topic.
        let mut leaders: BTreeMap<BrokerId, BTreeMap<TopicName, Vec<ListOffsetsPartition>>> =
            BTreeMap::new();
        let mut expected = 0;
        for t in metadata.topics {
            check(t.error_code)?;
            let topic = t.name.ok_or(PROTOCOL)?;
            if !topic
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "._-".contains(c))
            {
                return Err(PROTOCOL.into());
            }
            for p in t.partitions {
                check(p.error_code)?;
                let partition = ListOffsetsPartition::default()
                    .with_partition_index(p.partition_index)
                    .with_current_leader_epoch(p.leader_epoch)
                    .with_timestamp(-1);
                leaders
                    .entry(p.leader_id)
                    .or_default()
                    .entry(topic.clone())
                    .or_default()
                    .push(partition);
                expected += 1;
            }
        }
        let mut samples = Snapshot::new();
        for (leader, partitions) in leaders {
            let broker = metadata
                .brokers
                .iter()
                .find(|b| b.node_id == leader)
                .ok_or("partition leader missing; refresh metadata")?;
            let mut stream = connect(&broker.host, broker.port).await?;
            let topics = partitions
                .into_iter()
                .map(|(name, parts)| {
                    ListOffsetsTopic::default()
                        .with_name(name)
                        .with_partitions(parts)
                })
                .collect();
            let ends = exchange(
                &mut stream,
                5,
                ListOffsetsRequest::default()
                    .with_replica_id(BrokerId(-1))
                    .with_topics(topics),
            )
            .await?;
            for t in ends.topics {
                for p in t.partitions {
                    check(p.error_code)?;
                    let end = u64::try_from(p.offset)
                        .map_err(|_| "log end unavailable; retry after leader election")?;
                    let key = format!("{}/{}", t.name.0, p.partition_index);
                    let committed = committed.remove(&(t.name.clone(), p.partition_index));
                    samples.insert(
                        key,
                        Sample {
                            end,
                            committed,
                            epoch: p.leader_epoch,
                        },
                    );
                }
            }
        }
        if samples.len() != expected || !committed.is_empty() || samples.is_empty() {
            return Err("incomplete snapshot; check topic visibility and partition leaders".into());
        }
        Ok(samples)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn permissions_are_actionable() {
        assert!(super::check(29).unwrap_err().contains("topic"));
        assert!(super::check(30).unwrap_err().contains("group"));
        assert!(super::check(69).unwrap_err().contains("no visible commits"));
    }
}
