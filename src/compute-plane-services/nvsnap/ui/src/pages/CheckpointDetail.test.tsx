// @vitest-environment jsdom
// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, render, screen } from '@testing-library/react';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import axios, { AxiosRequestConfig } from 'axios';
import { CheckpointDetail } from './CheckpointDetail';

vi.mock('axios', () => ({ default: { get: vi.fn() } }));
vi.mock('../api/hooks', () => ({
  useCheckpoint: () => ({ data: { id: 'ckpt-1', podName: 'pod-a' }, isLoading: false, error: null }),
}));

const get = vi.mocked(axios.get);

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
