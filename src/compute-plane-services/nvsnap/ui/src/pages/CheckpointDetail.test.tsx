// @vitest-environment jsdom
// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import axios, { AxiosRequestConfig } from 'axios';
import { CheckpointDetail } from './CheckpointDetail';

vi.mock('axios', () => ({ default: { get: vi.fn() } }));
vi.mock('../api/hooks', () => ({
  useCheckpoint: () => ({ data: { id: 'ckpt-1', podName: 'pod-a' }, isLoading: false, error: null }),
}));

const get = vi.mocked(axios.get);

function deferred<T>() {
  let resolve!: (v: T) => void;
  const promise = new Promise<T>((r) => { resolve = r; });
  return { promise, resolve };
}

function renderPage() {
  render(
    <MemoryRouter initialEntries={['/checkpoints/ckpt-1']}>
      <Routes>
        <Route path="/checkpoints/:id" element={<CheckpointDetail />} />
      </Routes>
    </MemoryRouter>,
  );
}

beforeEach(() => {
  get.mockReset();
});
afterEach(cleanup);

describe('CheckpointDetail file browser', () => {
  it('browses a CRIU dump: lists entries, enters a directory and previews a text file', async () => {
    get.mockImplementation(async (url: string, config?: AxiosRequestConfig) => {
      const path: string = config?.params?.path ?? '';
      if (url.endsWith('/files') && path === '') {
        return { data: { path: '', files: [
          { name: 'metadata.json', isDir: false, size: 120 },
          { name: 'rootfs-diff', isDir: true, size: 4096 },
          { name: 'pages-1.img', isDir: false, size: 4096 },
        ] } };
      }
      if (url.endsWith('/files') && path === 'rootfs-diff') {
        return { data: { path, files: [{ name: 'notes.txt', isDir: false, size: 5 }] } };
      }
      if (url.endsWith('/file') && path === 'metadata.json') {
        return { data: '{"podName":"pod-a"}' };
      }
      throw new Error(`unexpected request ${url} ${path}`);
    });

    renderPage();
    fireEvent.click(screen.getByText('Browse'));

    expect(await screen.findByText('metadata.json')).toBeTruthy();
    expect(screen.getByText('rootfs-diff/')).toBeTruthy();
    expect(screen.getByText('pages-1.img')).toBeTruthy();
    expect(screen.queryByText(/undefined/)).toBeNull();

    fireEvent.click(screen.getByText('metadata.json'));
    expect(await screen.findByText('{"podName":"pod-a"}')).toBeTruthy();
    expect(get).toHaveBeenCalledWith('/api/v1/checkpoints/ckpt-1/file', expect.objectContaining({ params: { path: 'metadata.json' } }));

    fireEvent.click(screen.getByText('rootfs-diff/'));
    expect(await screen.findByText('notes.txt')).toBeTruthy();
    expect(screen.getByText('/rootfs-diff')).toBeTruthy();

    fireEvent.click(screen.getByText(/Back/));
    expect(await screen.findByText('metadata.json')).toBeTruthy();
  });

  it('ignores a stale directory response that arrives after a newer navigation', async () => {
    const slowDeeper = deferred<unknown>();
    get.mockImplementation(async (url: string, config?: AxiosRequestConfig) => {
      const path: string = config?.params?.path ?? '';
      if (url.endsWith('/files') && path === '') return { data: { files: [{ name: 'sub', isDir: true, size: 0 }] } };
      if (url.endsWith('/files') && path === 'sub') return { data: { files: [{ name: 'deeper', isDir: true, size: 0 }] } };
      if (url.endsWith('/files') && path === 'sub/deeper') return slowDeeper.promise;
      throw new Error(`unexpected request ${url} ${path}`);
    });

    renderPage();
    fireEvent.click(screen.getByText('Browse'));
    fireEvent.click(await screen.findByText('sub/'));
    fireEvent.click(await screen.findByText('deeper/'));
    // Go back while the deeper request is still in flight.
    fireEvent.click(screen.getByText(/Back/));
    expect(await screen.findByText('sub/')).toBeTruthy();

    await act(async () => { slowDeeper.resolve({ data: { files: [{ name: 'stale.txt', isDir: false, size: 1 }] } }); });
    expect(screen.queryByText('stale.txt')).toBeNull();
    expect(screen.getByText('sub/')).toBeTruthy();
    expect(screen.queryByText('/sub/deeper')).toBeNull();
  });

  it('keeps the previous listing and shows an error when a directory fails to load', async () => {
    get.mockImplementation(async (url: string, config?: AxiosRequestConfig) => {
      const path: string = config?.params?.path ?? '';
      if (url.endsWith('/files') && path === '') return { data: { files: [{ name: 'sub', isDir: true, size: 0 }] } };
      throw new Error('boom');
    });

    renderPage();
    fireEvent.click(screen.getByText('Browse'));
    fireEvent.click(await screen.findByText('sub/'));

    expect(await screen.findByText('Failed to load /sub')).toBeTruthy();
    expect(screen.getByText('sub/')).toBeTruthy();
    expect(screen.queryByText('No files')).toBeNull();
  });

  it('ignores a preview that completes after a newer selection', async () => {
    const slowPreview = deferred<unknown>();
    get.mockImplementation(async (url: string, config?: AxiosRequestConfig) => {
      const path: string = config?.params?.path ?? '';
      if (url.endsWith('/files')) return { data: { files: [
        { name: 'a.txt', isDir: false, size: 1 },
        { name: 'b.txt', isDir: false, size: 1 },
      ] } };
      if (path === 'a.txt') return slowPreview.promise;
      if (path === 'b.txt') return { data: 'body of b' };
      throw new Error(`unexpected request ${url} ${path}`);
    });

    renderPage();
    fireEvent.click(screen.getByText('Browse'));
    fireEvent.click(await screen.findByText('a.txt'));
    fireEvent.click(screen.getByText('b.txt'));
    expect(await screen.findByText('body of b')).toBeTruthy();

    await act(async () => { slowPreview.resolve({ data: 'body of a' }); });
    expect(screen.queryByText('body of a')).toBeNull();
    expect(screen.getByText('body of b')).toBeTruthy();
  });

  it('lists the captured sources of a rootfs capture', async () => {
    get.mockResolvedValue({ data: { captureMethod: 'rootfs', count: 1, files: [
      { path: '/root/.cache', type: 'extract', sizeBytes: 2000, fileCount: 3 },
    ] } });

    renderPage();
    fireEvent.click(screen.getByText('Browse'));

    expect(await screen.findByText('/root/.cache')).toBeTruthy();
    expect(screen.getByText('(extract)')).toBeTruthy();
    expect(screen.getByText(/3 files/)).toBeTruthy();
    expect(screen.getByText('Captured Sources')).toBeTruthy();
  });
});
