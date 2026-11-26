#!/usr/bin/env python3
"""Seed every fuzz target from pinned Go vectors and retained regressions."""
import json
import tomllib
from pathlib import Path

root = Path(__file__).resolve().parent.parent
seeded = set()
manifest = tomllib.loads((root / 'fuzz/Cargo.toml').read_text())
targets = {target['name'] for target in manifest['bin']}


def seed(target, name, data):
    assert target in targets, f'unknown fuzz target: {target}'
    directory = root / 'fuzz/corpus' / target
    directory.mkdir(parents=True, exist_ok=True)
    (directory / name).write_bytes(data)
    seeded.add(target)


def vectors(name):
    path = root / 'conformance/vectors' / f'{name}.jsonl'
    return [json.loads(line) for line in path.read_text().splitlines()]


for i, vector in enumerate(vectors('wire')):
    data = bytes.fromhex(vector['wire'])
    for target in ('frame', 'packet', 'connection'):
        seed(target, f'go-{i:03}', data)
for i, data in enumerate([b'\x89\x01\x01\x00', b'\x05\x01\x01\x00' * 2,
                          b'\x04\x01\x01\x00\x07\x01\x01\x00',
                          b'\x05\x01\x01\xff\xff\xff\xff\xff\xff\xff\xff\xff\x02']):
    seed('packet', f'regression-{i}', data)
for i, data in enumerate([b'\x0a\x06\x0a\x01a\x12\x01b', bytes(8) + b'error', b'\xff', bytes(7)]):
    seed('metadata_status', f'seed-{i}', data)
for i, data in enumerate([bytes([2, 6]), bytes([2, 132]), bytes([3]), bytes([5]),
                          bytes([6, 2, 5]), bytes(range(16))]):
    seed('lifecycle', f'seed-{i}', data)
for i, data in enumerate([bytes(range(64)), bytes([11, 0, 1, 2, 7]),
                          bytes([11, 0, 9, 4, 7]), bytes([11, 0, 8, 3, 6, 7])]):
    seed('pool', f'seed-{i}', data)
for i, data in enumerate([bytes([0, 7, 4]), bytes([0, 8, 5]), bytes([64, 7, 2, 4]),
                          bytes([8, 3, 10, 12]), bytes([48, 6, 11])]):
    seed('flush', f'seed-{i}', data)

# HTTP metadata inputs are newline-separated encoded header entries. Request
# inputs are tried as Twirp, binary grpc-web and text grpc-web by the harness.
for i, vector in enumerate(vectors('http-metadata')):
    data = b'\n'.join(bytes.fromhex(entry) for entry in vector['entries'])
    if len(data) <= 4096:
        seed('http_metadata', f'go-{i:03}', data)
for target, source, field, maximum in [
    ('http_framing', 'http-framing', 'body', 8192),
    ('http_request', 'http-request', 'input', 4096),
]:
    for i, vector in enumerate(vectors(source)):
        data = bytes.fromhex(vector[field])
        if len(data) <= maximum:
            seed(target, f'go-{i:03}', data)
seed('http_framing', 'regression-json-float', b'1.1111111111111111e168')
seed('http_framing', 'regression-status-expansion', bytes(8192))

for target in (root / 'fuzz/seeds').iterdir():
    for path in target.iterdir():
        seed(target.name, path.name, path.read_bytes())

# Check seeds written by this invocation, not an accumulated developer corpus.
assert seeded == targets, f'fuzz targets without deterministic seeds: {targets - seeded}'
