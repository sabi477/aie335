"""Lab 04 - E2 + E3: the streaming ETL with a checkpoint and a dead-letter bucket."""
import argparse                                 # reads the command-line arguments
import json                                     # records and the checkpoint are JSON
import time                                     # polls once a second
from pathlib import Path                        # the checkpoint file

import boto3                                    # the AWS SDK for Python
from dotenv import load_dotenv                  # reads .env into the environment

from etl import route, transform                # Exercise 9

load_dotenv()
parser = argparse.ArgumentParser(description="Streaming ETL with checkpoint and dead-letter bucket")
parser.add_argument("--source_stream", required=True)
parser.add_argument("--dest_streams", required=True, help='JSON: {"USA": ..., "International": ...}')
parser.add_argument("--dead_letter_bucket", required=True, help="failed records go here, untouched")
parser.add_argument("--checkpoint", default="checkpoint.json", help="last sequence number per shard")
parser.add_argument("--seconds", type=float, default=0, help="stop after this long; 0 = never")


def load_checkpoint(path: Path) -> dict:
    return json.loads(path.read_text()) if path.exists() else {}


def save_checkpoint(path: Path, checkpoint: dict) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(checkpoint, indent=2))
    tmp.rename(path)                            # all or nothing: never half a checkpoint


def main():
    args = parser.parse_args()
    dest_streams = json.loads(args.dest_streams)
    kinesis, s3 = boto3.client("kinesis"), boto3.client("s3")
    checkpoint_path = Path(args.checkpoint)
    checkpoint = load_checkpoint(checkpoint_path)

    bookmarks = {}
    for shard in kinesis.list_shards(StreamName=args.source_stream)["Shards"]:
        shard_id = shard["ShardId"]
        if shard_id in checkpoint:              # go on where we stopped
            kwargs = {"ShardIteratorType": "AFTER_SEQUENCE_NUMBER",
                      "StartingSequenceNumber": checkpoint[shard_id]}
        else:                                   # never read: from the oldest record
            kwargs = {"ShardIteratorType": "TRIM_HORIZON"}
        bookmarks[shard_id] = kinesis.get_shard_iterator(
            StreamName=args.source_stream, ShardId=shard_id, **kwargs)["ShardIterator"]
    print(f"checkpoint: {checkpoint or 'none - from TRIM_HORIZON'}", flush=True)

    counts = {"read": 0, "sent": 0, "failed": 0}
    stop_at = time.time() + args.seconds if args.seconds else float("inf")
    while time.time() < stop_at:
        for shard_id, iterator in bookmarks.items():
            response = kinesis.get_records(ShardIterator=iterator, Limit=200)
            for record in response["Records"]:
                counts["read"] += 1
                try:
                    user_session = transform(json.loads(record["Data"].decode("utf-8")))
                    stream = route(user_session, dest_streams)
                    kinesis.put_record(StreamName=stream,
                                       Data=json.dumps(user_session).encode("utf-8"),
                                       PartitionKey=str(user_session["session_id"]))
                    counts["sent"] += 1
                except Exception as err:        # E3: to the dead-letter bucket, untouched
                    counts["failed"] += 1
                    key = f"errors/{shard_id}/{record['SequenceNumber']}.json"
                    s3.put_object(Bucket=args.dead_letter_bucket, Key=key, Body=record["Data"],
                                  Metadata={"error-type": type(err).__name__,
                                            "error-message": str(err)[:1000],
                                            "source-stream": args.source_stream})
                    print(f"FAILED -> s3://{args.dead_letter_bucket}/{key}: {type(err).__name__} {err}",
                          flush=True)
                checkpoint[shard_id] = record["SequenceNumber"]     # E2: processed - remember it
                save_checkpoint(checkpoint_path, checkpoint)
            bookmarks[shard_id] = response["NextShardIterator"]
        time.sleep(1)
    print(counts)


if __name__ == "__main__":
    main()
