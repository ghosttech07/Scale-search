import boto3
from moto import mock_aws

from worker.backup import S3Backup
from worker.wal import WriteAheadLog

BUCKET = "scalesearch-backups"


@mock_aws
def test_restores_the_newest_snapshot_of_this_node(tmp_path, monkeypatch):
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
        monkeypatch.setenv(name, "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    boto3.client("s3").create_bucket(Bucket=BUCKET)
    doc = {"timestamp": 1.0, "level": "INFO", "service": "s", "message": "m"}

    for node, ids in {"worker-1": ["a", "b"], "worker-2": ["other"]}.items():
        wal = WriteAheadLog(tmp_path / f"{node}.wal", lambda d: None)
        backup = S3Backup(BUCKET, node)
        for id in ids:
            wal.append([doc | {"id": id}])
            backup.upload(wal)
        wal.close()

    target = tmp_path / "restored.wal"
    assert S3Backup(BUCKET, "worker-1").restore_latest(target)
    restored = []
    WriteAheadLog(target, restored.append).close()
    assert [d["id"] for d in restored] == ["a", "b"]
    assert S3Backup(BUCKET, "worker-9").restore_latest(target) is None
