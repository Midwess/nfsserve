use std::io::Cursor;

use anyhow::anyhow;
use num_traits::FromPrimitive;
use tracing::{debug, error, trace, warn};

use crate::context::RPCContext;
use crate::nfs_handlers::WriteReply;
use crate::rpc::*;
use crate::vfs::{AuthContext, RpcRequestContext, VFSCapabilities, WriteBody, WriteRequestContext};
use crate::xdr::*;
use crate::{mount, mount_handlers, nfs, nfs_handlers, portmap, portmap_handlers};

// Information from RFC 5531
// https://datatracker.ietf.org/doc/html/rfc5531

const NFS_ACL_PROGRAM: u32 = 100227;
const NFS_ID_MAP_PROGRAM: u32 = 100270;
const NFS_METADATA_PROGRAM: u32 = 200024;
const NFS_WRITE_PROCEDURE: u32 = 7;
const NFS_COMMIT_PROCEDURE: u32 = 21;

pub(crate) enum RpcReply {
    Buffered(Vec<u8>),
    Write(WriteReply),
    Read {
        header: Vec<u8>,
        chunks: std::collections::VecDeque<bytes::Bytes>,
        payload_len: usize,
    },
}

impl RpcReply {
    pub(crate) fn header(&self) -> &[u8] {
        match self {
            Self::Buffered(bytes) => bytes,
            Self::Write(reply) => reply.as_ref(),
            Self::Read { header, .. } => header,
        }
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Read { header, payload_len, .. } => header.len() + payload_len.next_multiple_of(4),
            _ => self.header().len(),
        }
    }
}

pub(crate) async fn try_stream_write(
    prefix: &[u8],
    count: u32,
    body: &mut dyn WriteBody,
    context: &RPCContext,
    connection_incarnation: u64,
) -> anyhow::Result<Option<WriteReply>> {
    if !matches!(context.vfs.capabilities(), VFSCapabilities::ReadWrite) {
        return Ok(None);
    }
    let mut input = Cursor::new(prefix);
    let mut message = rpc_msg::default();
    if message.deserialize(&mut input).is_err() {
        return Ok(None);
    }
    let rpc_body::CALL(call) = message.body else {
        return Ok(None);
    };
    if call.rpcvers != 2 || call.prog != nfs::PROGRAM || call.vers != nfs::VERSION || call.proc != NFS_WRITE_PROCEDURE {
        return Ok(None);
    }
    let mut file = nfs::nfs_fh3::default();
    let (mut offset, mut requested, mut stable, mut length) = (0u64, 0u32, 0u32, 0u32);
    if file.deserialize(&mut input).is_err()
        || offset.deserialize(&mut input).is_err()
        || requested.deserialize(&mut input).is_err()
        || stable.deserialize(&mut input).is_err()
        || length.deserialize(&mut input).is_err()
        || requested != count
        || length != count
        || input.position() != prefix.len() as u64
    {
        return Ok(None);
    }
    let Some(requested_stability) = nfs::stable_how::from_u32(stable) else {
        return Ok(None);
    };
    let Ok(id) = context.vfs.fh_to_id(&file) else {
        return Ok(None);
    };
    let mut auth = context.auth.clone();
    if let auth_flavor::AUTH_UNIX = call.cred.flavor {
        if auth.deserialize(&mut Cursor::new(&call.cred.body)).is_err() {
            return Ok(None);
        }
    }
    let auth = AuthContext::from_rpc_auth(&auth);
    let before = context
        .vfs
        .reply_attributes(&auth, id)
        .await
        .map_or(nfs::pre_op_attr::Void, |v| {
            nfs::pre_op_attr::attributes(nfs::wcc_attr {
                size: v.size,
                mtime: v.mtime,
                ctime: v.ctime,
            })
        });
    let write = WriteRequestContext {
        rpc: RpcRequestContext {
            xid: message.xid,
            client_addr: context.client_addr.clone(),
            connection_incarnation,
        },
        requested_stability,
    };
    let Some(result) = context.vfs.write_streamed(&write, &auth, id, offset, body).await? else {
        return Ok(None);
    };
    Ok(Some(WriteReply::from_result(message.xid, count, before, result)?))
}

pub(crate) async fn handle_rpc(
    input: &mut Cursor<Vec<u8>>,
    mut context: RPCContext,
    connection_incarnation: u64,
) -> Result<Option<RpcReply>, anyhow::Error> {
    let mut recv = rpc_msg::default();
    recv.deserialize(input)?;
    let xid = recv.xid;
    if let rpc_body::CALL(call) = recv.body {
        if let auth_flavor::AUTH_UNIX = call.cred.flavor {
            let mut auth = auth_unix::default();
            auth.deserialize(&mut Cursor::new(&call.cred.body))?;
            context.auth = auth;
        }
        if call.rpcvers != 2 {
            warn!("Invalid RPC version {} != 2", call.rpcvers);
            let mut output = Vec::new();
            rpc_vers_mismatch(xid).serialize(&mut output)?;
            return Ok(Some(RpcReply::Buffered(output)));
        }

        // Contextual NFS WRITE implementations own replay and collision
        // semantics using connection incarnation + XID + fingerprint. COMMIT
        // is idempotent and must also produce a reply for every retransmission.
        // Do not suppress either call before the VFS sees it. Positioned NFSv3
        // WRITE remains idempotent for legacy implementations using the
        // additive default method.
        let tracked_by_rpc = !(call.prog == nfs::PROGRAM
            && call.vers == nfs::VERSION
            && matches!(call.proc, NFS_WRITE_PROCEDURE | NFS_COMMIT_PROCEDURE));
        if tracked_by_rpc
            && context
                .transaction_tracker
                .is_retransmission(connection_incarnation, xid, &context.client_addr)
        {
            // This is a retransmission
            // Drop the message and return
            debug!("Retransmission detected, xid: {}, client_addr: {}, call: {:?}", xid, context.client_addr, call);
            return Ok(None);
        }

        let result = if call.prog == nfs::PROGRAM {
            nfs_handlers::handle_nfs(xid, call, input, &context, connection_incarnation).await
        } else {
            let mut bytes = Vec::new();
            let output = &mut Cursor::new(&mut bytes);
            let result = match call.prog {
                portmap::PROGRAM => portmap_handlers::handle_portmap(xid, call, input, output, &context),
                mount::PROGRAM => mount_handlers::handle_mount(xid, call, input, output, &context).await,
                program => {
                    if matches!(program, NFS_ACL_PROGRAM | NFS_ID_MAP_PROGRAM | NFS_METADATA_PROGRAM) {
                        trace!("ignoring NFS_ACL packet");
                    } else {
                        warn!("Unknown RPC Program number {} != {}", program, nfs::PROGRAM);
                    }
                    prog_unavail_reply_message(xid).serialize(output)?;
                    Ok(())
                },
            };
            result.map(|_| RpcReply::Buffered(bytes))
        };
        if tracked_by_rpc {
            context
                .transaction_tracker
                .mark_processed(connection_incarnation, xid, &context.client_addr);
        }
        result.map(Some)
    } else {
        error!("Unexpectedly received a Reply instead of a Call");
        Err(anyhow!("Bad RPC Call format"))
    }
}
