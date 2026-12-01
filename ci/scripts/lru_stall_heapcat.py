"""Categorize a jeprof --collapsed profile (gz or plain). Usage: heapcat.py <file> [--top N]"""
import sys, re, gzip, collections
CATS = [
    ('fs_read_buf', re.compile(r'FsReader')),
    ('http_read_buf', re.compile(r'(hyper|reqwest|HttpBody|h2::).*', re.S)),
    ('compactor', re.compile(r'hummock::compactor|Compactor|compactor_runner')),
    ('sst_build_upload', re.compile(r'write_block|SstableBuilder|sstable::builder|multi_builder|BatchUploadWriter|StreamingUploader|to_xor16|Xor16|xor_filter|BlockBuilder')),
    ('imm_shared_buffer', re.compile(r'SharedBufferBatch|shared_buffer_batch|hummock::store::local_hummock_storage::LocalHummockStorage>::flush|LocalHummockStorage.*flush|mem_table::.*KeyOp|hummock_event_handler|uploader')),
    ('block_cache_other', re.compile(r'get_block_response|sstable::block::Block|foyer')),
    ('sst_meta', re.compile(r'SstableMeta|sstable_meta|from_meta_bytes|meta_cache')),
    ('state_table_memtable', re.compile(r'state_table|serialize_pk_with_vnode|MemTable|mem_table')),
    ('agg_state', re.compile(r'aggregate::|agg_group|agg_state|AggGroup')),
    ('join_cache', re.compile(r'hash_join|JoinHashMap|join::|JoinEntryState|join_entry_state')),
    ('lru_other', re.compile(r'managed_lru|ManagedLruCache|common::lru')),
    ('exchange_dispatch', re.compile(r'exchange|permit|dispatch|Dispatcher|MergeExecutor|merge::')),
    ('barrier_mgmt', re.compile(r'barrier_worker|barrier_manager|managed_state|LocalBarrier|risingwave_meta::barrier|inject_barrier')),
    ('backfill_logstore', re.compile(r'backfill|log_store|LogStore|locality_provider')),
    ('meta', re.compile(r'risingwave_meta')),
    ('batch_frontend', re.compile(r'risingwave_batch|risingwave_frontend|pgwire')),
    ('stream_other', re.compile(r'risingwave_stream')),
    ('storage_other', re.compile(r'risingwave_storage|risingwave_hummock')),
]
def load(path):
    op = gzip.open if path.endswith('.gz') else open
    rows = []
    with op(path, 'rt', errors='replace') as f:
        for line in f:
            st, _, sz = line.rstrip('\n').rpartition(' ')
            try: rows.append((int(sz), st))
            except ValueError: pass
    return rows
def cat(stack):
    for name, rx in CATS:
        if rx.search(stack): return name
    return 'other'
def summarize(path):
    c = collections.Counter()
    for sz, st in load(path): c[cat(st)] += sz
    return c
if __name__ == '__main__':
    files = [a for a in sys.argv[1:] if not a.startswith('--')]
    names = [n for n, _ in CATS] + ['other']
    res = [(f, summarize(f)) for f in files]
    used = [n for n in names if any(c[n] >= (8 << 20) for _, c in res)]
    print('file total ' + ' '.join(used))
    for f, c in res:
        lab = re.search(r'(\d\d-\d\d-\d\d)\.manual', f)
        print((lab.group(1) if lab else f[-30:]), sum(c.values()) >> 20, ' '.join(str(c[n] >> 20) for n in used))
