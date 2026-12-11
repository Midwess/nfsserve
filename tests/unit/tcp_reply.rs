use std::time::Duration;

use tokio::io::AsyncReadExt;

use super::write_record_with_idle_timeout;

#[tokio::test]
async fn vectored_reply_advances_past_partial_marker_and_body() {
    let reply = b"rpc reply";
    for capacity in [2, 5] {
        let (mut sender, mut receiver) = tokio::io::duplex(capacity);
        let mut record = [0; 4 + b"rpc reply".len()];
        let buffered = crate::rpcwire::RpcReply::Buffered(reply.to_vec());
        let (sent, received) = tokio::join!(
            write_record_with_idle_timeout(
                &mut sender,
                &buffered,
                Duration::from_secs(1)
            ),
            receiver.read_exact(&mut record),
        );
        sent.unwrap();
        received.unwrap();
        assert_eq!(
            record[..4],
            (0x8000_0000 | reply.len() as u32).to_be_bytes()
        );
        assert_eq!(&record[4..], reply);
    }
}
