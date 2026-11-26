#!/usr/bin/env python3
"""Seed libFuzzer from Go vectors and the four original wire regressions."""
import json
from pathlib import Path
root = Path(__file__).resolve().parent.parent
for target in ('frame', 'packet', 'metadata_status', 'connection', 'lifecycle', 'pool', 'flush'):
    (root / 'fuzz' / 'corpus' / target).mkdir(parents=True, exist_ok=True)
for i, line in enumerate((root / 'conformance/vectors/wire.jsonl').read_text().splitlines()):
    data = bytes.fromhex(json.loads(line)['wire'])
    for target in ('frame', 'packet', 'connection'):
        (root / 'fuzz/corpus' / target / f'go-{i:03}').write_bytes(data)
for i, data in enumerate([b'\x89\x01\x01\x00', b'\x05\x01\x01\x00' * 2,
                          b'\x04\x01\x01\x00\x07\x01\x01\x00',
                          b'\x05\x01\x01\xff\xff\xff\xff\xff\xff\xff\xff\xff\x02']):
    (root / 'fuzz/corpus/packet' / f'regression-{i}').write_bytes(data)
for i, data in enumerate([b'\x0a\x06\x0a\x01a\x12\x01b', bytes(8) + b'error', b'\xff', bytes(7)]):
    (root / 'fuzz/corpus/metadata_status' / f'seed-{i}').write_bytes(data)

for i, data in enumerate([bytes([2,6]),bytes([2,132]),bytes([3]),bytes([5]),bytes([6,2,5]),bytes(range(16))]):
    (root / 'fuzz/corpus/lifecycle' / f'seed-{i}').write_bytes(data)
for i, data in enumerate([bytes(range(64)), bytes([11, 0, 1, 2, 7]), bytes([11, 0, 9, 4, 7]), bytes([11, 0, 8, 3, 6, 7])]):
    (root / 'fuzz/corpus/pool' / f'seed-{i}').write_bytes(data)
for i, data in enumerate([bytes([0, 7, 4]), bytes([0, 8, 5]), bytes([64, 7, 2, 4]), bytes([8, 3, 10, 12]), bytes([48, 6, 11])]):
    (root / 'fuzz/corpus/flush' / f'seed-{i}').write_bytes(data)
for target in (root / 'fuzz/seeds').iterdir():
    for seed in target.iterdir():
        (root / 'fuzz/corpus' / target.name / seed.name).write_bytes(seed.read_bytes())
