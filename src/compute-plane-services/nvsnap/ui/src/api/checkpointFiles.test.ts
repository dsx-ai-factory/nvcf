// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

import { describe, expect, it } from 'vitest';
import { isPreviewable, joinPath, parentPath, parseCheckpointFiles } from './checkpointFiles';

describe('parseCheckpointFiles', () => {
  it('parses the agent listing of a CRIU dump, directories first', () => {
    const got = parseCheckpointFiles({
      path: '',
      files: [
        { name: 'pages-1.img', isDir: false, size: 4096 },
        { name: 'metadata.json', isDir: false, size: 120 },
        { name: 'rootfs-diff', isDir: true, size: 4096 },
      ],
    });
    expect(got).toEqual({
      kind: 'criu',
      entries: [
        { name: 'rootfs-diff', isDir: true, size: 4096 },
        { name: 'metadata.json', isDir: false, size: 120 },
        { name: 'pages-1.img', isDir: false, size: 4096 },
      ],
    });
  });

  it('parses the manifest listing of a rootfs capture', () => {
    const got = parseCheckpointFiles({
      captureMethod: 'rootfs',
      count: 2,
      files: [
        { path: '/', type: 'rootfs', sizeBytes: 2048, fileCount: 10 },
        { path: '/root/.cache', type: 'extract', category: 'engine-cache', sizeBytes: 1e9, fileCount: 3 },
      ],
    });
    expect(got).toEqual({
      kind: 'sources',
      entries: [
        { path: '/', type: 'rootfs', category: undefined, sizeBytes: 2048, fileCount: 10 },
        { path: '/root/.cache', type: 'extract', category: 'engine-cache', sizeBytes: 1e9, fileCount: 3 },
      ],
    });
  });

  it('detects the manifest shape without captureMethod', () => {
    const got = parseCheckpointFiles({ files: [{ path: '/data', type: 'emptyDir', sizeBytes: 1, fileCount: 1 }] });
    expect(got.kind).toBe('sources');
  });

  it('treats a missing or empty listing as an empty CRIU directory', () => {
    expect(parseCheckpointFiles(undefined)).toEqual({ kind: 'criu', entries: [] });
    expect(parseCheckpointFiles({ files: [] })).toEqual({ kind: 'criu', entries: [] });
    expect(parseCheckpointFiles({ captureMethod: 'rootfs', files: [] })).toEqual({ kind: 'sources', entries: [] });
  });
});

describe('path helpers', () => {
  it('previews text files only', () => {
    expect(isPreviewable('metadata.json')).toBe(true);
    expect(isPreviewable('dump.log')).toBe(true);
    expect(isPreviewable('pages-1.img')).toBe(false);
  });

  it('joins and walks up relative paths', () => {
    expect(joinPath('', 'a')).toBe('a');
    expect(joinPath('a', 'b')).toBe('a/b');
    expect(parentPath('a/b')).toBe('a');
    expect(parentPath('a')).toBe('');
  });
});
