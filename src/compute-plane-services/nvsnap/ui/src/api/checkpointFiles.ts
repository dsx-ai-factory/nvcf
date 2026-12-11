// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// GET /api/v1/checkpoints/{id}/files returns one of two shapes:
//
// - Rootfs captures: nvsnap-server answers from the capture manifest with a
//   flat list of captured sources ({path, type, sizeBytes, fileCount}) and
//   captureMethod "rootfs".
// - CRIU captures: nvsnap-server proxies the owning agent, which lists one
//   directory of the dump ({name, isDir, size}) and accepts ?path= to list
//   a subdirectory.

export interface CriuFileEntry {
  name: string;
  isDir: boolean;
  size: number;
}

export interface CaptureSourceEntry {
  path: string;
  type: string;
  category?: string;
  sizeBytes: number;
  fileCount: number;
}

export type CheckpointFiles =
  | { kind: 'criu'; entries: CriuFileEntry[] }
  | { kind: 'sources'; entries: CaptureSourceEntry[] };

type RawEntry = Record<string, unknown>;

function isRecord(v: unknown): v is RawEntry {
  return typeof v === 'object' && v !== null;
}

function num(v: unknown): number {
  return typeof v === 'number' && Number.isFinite(v) ? v : 0;
}

function isSourceEntry(e: RawEntry): boolean {
  return typeof e.path === 'string' && typeof e.name !== 'string';
}

export function parseCheckpointFiles(data: unknown): CheckpointFiles {
  const body = isRecord(data) ? data : {};
  const raw = Array.isArray(body.files) ? body.files.filter(isRecord) : [];

  if (body.captureMethod === 'rootfs' || (raw.length > 0 && raw.every(isSourceEntry))) {
    return {
      kind: 'sources',
      entries: raw.map((e) => ({
        path: String(e.path ?? ''),
        type: String(e.type ?? ''),
        category: typeof e.category === 'string' ? e.category : undefined,
        sizeBytes: num(e.sizeBytes),
        fileCount: num(e.fileCount),
      })),
    };
  }

  const entries = raw
    .filter((e) => typeof e.name === 'string')
    .map((e) => ({ name: e.name as string, isDir: e.isDir === true, size: num(e.size) }));
  entries.sort((a, b) => (a.isDir === b.isDir ? a.name.localeCompare(b.name) : a.isDir ? -1 : 1));
  return { kind: 'criu', entries };
}

export function isPreviewable(name: string): boolean {
  return /\.(json|txt|log|yaml|yml|conf|cfg|md|toml|sh)$/i.test(name);
}

export function joinPath(dir: string, name: string): string {
  return dir ? `${dir}/${name}` : name;
}

export function parentPath(dir: string): string {
  return dir.split('/').slice(0, -1).join('/');
}
