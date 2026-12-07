import argparse
from concurrent.futures import ThreadPoolExecutor
import time
import ray
from ray.cluster_utils import Cluster

parser = argparse.ArgumentParser(description="Check pull-based streaming split across epochs")
parser.add_argument("--close-both", action="store_true")
parser.add_argument("--unequal", action="store_true", help="Run with equal=False")
args = parser.parse_args()

cluster = Cluster()
cluster.add_node(num_cpus=0, object_store_memory=96 * 1024**2)
worker = cluster.add_node(num_cpus=4, object_store_memory=96 * 1024**2)
ray.init(address=cluster.address)
worker_id = worker.node_id
ray.data.DataContext.get_current().enable_progress_bars = False

def consume(iterator, delay, early=False):
    ids = []
    batches = iter(iterator.iter_batches(batch_size=5, prefetch_batches=2))
    for batch in batches:
        time.sleep(delay)
        assert set(batch['node'].tolist()) == {worker_id}
        ids.extend(batch["id"].tolist())
        if early:
            print('CLOSING EARLY', flush=True)
            batches.close()
            print('CLOSED EARLY', flush=True)
            break
    return ids

def add_payload(row):
    return {'id': row['id'], 'payload': bytes(256 * 1024), 'node': ray.get_runtime_context().get_node_id()}

try:
    ds = ray.data.range(200, override_num_blocks=40).map(add_payload)
    splits = ds.streaming_split(2, equal=not args.unequal)
    with ThreadPoolExecutor(max_workers=2) as pool:
        for epoch in range(3):
            left = pool.submit(consume, splits[0], 0.035, epoch == 1)
            right = pool.submit(consume, splits[1], 0.0, args.close_both and epoch == 1)
            a, b = left.result(timeout=45), right.result(timeout=45)
            print('ROWS', epoch, len(a), len(b), len(set(a+b)), flush=True)
            if epoch == 1:
                assert len(a) == 5
                if args.close_both:
                    assert len(b) == 5
                elif args.unequal:
                    assert 0 < len(b) <= 195
                else:
                    assert len(b) == 100
                assert len(set(a + b)) == len(a) + len(b)
                assert all(0 <= row_id < 200 for row_id in a + b)
            else:
                if not args.unequal:
                    assert len(a) == len(b) == 100
                assert sorted(a + b) == list(range(200))
            print(f"PASS epoch={epoch} left={len(a)} right={len(b)}", flush=True)
except BaseException as exc:
    print('DRIVER_FAILURE', repr(exc), flush=True)
    raise
finally:
    ray.shutdown()
    cluster.shutdown()
