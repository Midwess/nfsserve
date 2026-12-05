use super::{make_success_reply, nfs, stable_how, WRITE3resok, WriteReply, WriteResult, XDR};
use crate::vfs::test_support::ContextRecordingFs;

#[test]
fn write_reply_matches_xdr_without_before_attributes() {
    let xid = 0xfedc_ba98;
    let count = 32 * 1024;
    let attributes = ContextRecordingFs::attr(13, 1 << 35);
    let verifier = [8, 5, 3, 2, 1, 4, 6, 7];
    let committed = stable_how::FILE_SYNC;
    let actual = WriteReply::from_result(
        xid,
        count,
        nfs::pre_op_attr::Void,
        Ok(WriteResult {
            attributes,
            committed,
            verifier,
        }),
    )
    .unwrap();

    let mut expected = Vec::new();
    make_success_reply(xid).serialize(&mut expected).unwrap();
    nfs::nfsstat3::NFS3_OK.serialize(&mut expected).unwrap();
    WRITE3resok {
        file_wcc: nfs::wcc_data {
            before: nfs::pre_op_attr::Void,
            after: nfs::post_op_attr::attributes(attributes),
        },
        count,
        committed,
        verf: verifier,
    }
    .serialize(&mut expected)
    .unwrap();
    assert_eq!(actual.as_ref(), expected);
}
