// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! A client of the running containerd's own API, on its socket: the
//! Snapshots service of one snapshotter (overlayfs), Leases and Images, in
//! one namespace (k8s.io). containerd's config is never touched.

use anyhow::{Context, Result};
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tonic::transport::{Channel, Endpoint, Uri};
use tonic::{Code, Request};

use crate::proto::snapshots_client::SnapshotsClient;
use crate::proto::{
    CommitSnapshotRequest, PrepareSnapshotRequest, RemoveSnapshotRequest, StatSnapshotRequest,
    ViewSnapshotRequest,
};
use crate::proto_images::images_client::ImagesClient;
use crate::proto_images::ListImagesRequest;
use crate::proto_leases::leases_client::LeasesClient;
use crate::proto_leases::{CreateRequest, DeleteRequest};
use crate::proto_types::{Descriptor, Mount};

/// containerd's label for a lease's expiry (RFC 3339): its GC drops the
/// lease, and what only it held, after this time.
const LABEL_GC_EXPIRE: &str = "containerd.io/gc.expire";

/// Dials containerd's unix socket for tonic.
#[derive(Clone)]
struct UnixConnector(Arc<PathBuf>);

impl tonic::codegen::Service<Uri> for UnixConnector {
    type Response = hyper_util::rt::TokioIo<tokio::net::UnixStream>;
    type Error = std::io::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _: &mut TaskContext<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _: Uri) -> Self::Future {
        let path = self.0.clone();
        Box::pin(async move {
            let s = tokio::net::UnixStream::connect(&*path).await?;
            Ok(hyper_util::rt::TokioIo::new(s))
        })
    }
}

/// Why a Commit did not happen.
#[derive(Debug)]
pub enum CommitError {
    /// A snapshot with that name exists already (another pull committed it).
    AlreadyExists,
    Other(anyhow::Error),
}

/// containerd, as one namespace and one snapshotter.
#[derive(Clone)]
pub struct Containerd {
    channel: Channel,
    namespace: String,
    snapshotter: String,
}

impl Containerd {
    /// Connect lazily: the first call dials, and a dead connection is
    /// redialled by the next call.
    pub fn connect(socket: PathBuf, namespace: &str, snapshotter: &str) -> Result<Self> {
        let channel = Endpoint::try_from("http://[::]:0")?
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(60))
            .connect_with_connector_lazy(UnixConnector(Arc::new(socket)));
        Ok(Self {
            channel,
            namespace: namespace.to_string(),
            snapshotter: snapshotter.to_string(),
        })
    }

    fn req<T>(&self, msg: T, lease: Option<&str>) -> Request<T> {
        let mut r = Request::new(msg);
        if let Ok(v) = self.namespace.parse() {
            r.metadata_mut().insert("containerd-namespace", v);
        }
        if let Some(l) = lease.and_then(|l| l.parse().ok()) {
            r.metadata_mut().insert("containerd-lease", l);
        }
        r
    }

    /// A lease that containerd's GC drops by itself after `ttl`: what we
    /// create under it lives at least that long without our help.
    pub async fn create_lease(&self, ttl: Duration) -> Result<String> {
        let id = format!(
            "containersnap-{}-{:x}",
            std::process::id(),
            rand::random::<u64>()
        );
        let expire = rfc3339(SystemTime::now() + ttl);
        let mut c = LeasesClient::new(self.channel.clone());
        c.create(self.req(
            CreateRequest {
                id: id.clone(),
                labels: [(LABEL_GC_EXPIRE.to_string(), expire)].into(),
            },
            None,
        ))
        .await
        .context("create lease")?;
        Ok(id)
    }

    pub async fn delete_lease(&self, id: &str) -> Result<()> {
        let mut c = LeasesClient::new(self.channel.clone());
        c.delete(self.req(
            DeleteRequest {
                id: id.to_string(),
                sync: false,
            },
            None,
        ))
        .await
        .context("delete lease")?;
        Ok(())
    }

    /// Whether a snapshot with this key or name exists.
    pub async fn exists(&self, key: &str) -> Result<bool> {
        let mut c = SnapshotsClient::new(self.channel.clone());
        match c
            .stat(self.req(
                StatSnapshotRequest {
                    snapshotter: self.snapshotter.clone(),
                    key: key.to_string(),
                },
                None,
            ))
            .await
        {
            Ok(_) => Ok(true),
            Err(s) if s.code() == Code::NotFound => Ok(false),
            Err(s) => Err(anyhow::anyhow!("stat {key}: {s}")),
        }
    }

    pub async fn prepare(&self, key: &str, parent: &str, lease: &str) -> Result<Vec<Mount>> {
        let mut c = SnapshotsClient::new(self.channel.clone());
        let r = c
            .prepare(self.req(
                PrepareSnapshotRequest {
                    snapshotter: self.snapshotter.clone(),
                    key: key.to_string(),
                    parent: parent.to_string(),
                    labels: Default::default(),
                },
                Some(lease),
            ))
            .await
            .map_err(|s| anyhow::anyhow!("prepare {key}: {s}"))?;
        Ok(r.into_inner().mounts)
    }

    pub async fn view(&self, key: &str, parent: &str, lease: &str) -> Result<Vec<Mount>> {
        let mut c = SnapshotsClient::new(self.channel.clone());
        let r = c
            .view(self.req(
                ViewSnapshotRequest {
                    snapshotter: self.snapshotter.clone(),
                    key: key.to_string(),
                    parent: parent.to_string(),
                    labels: Default::default(),
                },
                Some(lease),
            ))
            .await
            .map_err(|s| anyhow::anyhow!("view {parent}: {s}"))?;
        Ok(r.into_inner().mounts)
    }

    pub async fn commit(&self, name: &str, key: &str, lease: &str) -> Result<(), CommitError> {
        let mut c = SnapshotsClient::new(self.channel.clone());
        match c
            .commit(self.req(
                CommitSnapshotRequest {
                    snapshotter: self.snapshotter.clone(),
                    name: name.to_string(),
                    key: key.to_string(),
                    labels: Default::default(),
                },
                Some(lease),
            ))
            .await
        {
            Ok(_) => Ok(()),
            Err(s) if s.code() == Code::AlreadyExists => Err(CommitError::AlreadyExists),
            Err(s) => Err(CommitError::Other(anyhow::anyhow!("commit {name}: {s}"))),
        }
    }

    /// Remove a snapshot; one already gone is not an error.
    pub async fn remove(&self, key: &str) -> Result<()> {
        let mut c = SnapshotsClient::new(self.channel.clone());
        match c
            .remove(self.req(
                RemoveSnapshotRequest {
                    snapshotter: self.snapshotter.clone(),
                    key: key.to_string(),
                },
                None,
            ))
            .await
        {
            Ok(_) => Ok(()),
            Err(s) if s.code() == Code::NotFound => Ok(()),
            Err(s) => Err(anyhow::anyhow!("remove {key}: {s}")),
        }
    }

    /// Every image in the namespace: (name, target descriptor).
    pub async fn images(&self) -> Result<Vec<(String, Descriptor)>> {
        let mut c = ImagesClient::new(self.channel.clone());
        let r = c
            .list(self.req(ListImagesRequest { filters: vec![] }, None))
            .await
            .map_err(|s| {
                if s.code() == tonic::Code::Unavailable {
                    anyhow::Error::new(NotRunning)
                } else {
                    anyhow::anyhow!("list images: {s}")
                }
            })?;
        Ok(r.into_inner()
            .images
            .into_iter()
            .filter_map(|i| i.target.map(|t| (i.name, t)))
            .collect())
    }
}

/// containerd is not answering on its socket (not started yet: containersnapd
/// starts before it at boot, or restarting).
#[derive(Debug)]
pub struct NotRunning;

impl std::fmt::Display for NotRunning {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("containerd is not running")
    }
}

impl std::error::Error for NotRunning {}

/// The directory holding a snapshot's own layer, from the mounts containerd
/// returned for it. Prepare: the upper dir (overlay `upperdir=`, or the bind
/// source of a snapshot without a parent). View: the top lower dir (first
/// `lowerdir=` entry, or the bind source of a single-layer view).
pub fn layer_dir(mounts: &[Mount], prepared: bool) -> Option<PathBuf> {
    let m = mounts.first()?;
    if m.r#type == "bind" {
        return Some(PathBuf::from(&m.source));
    }
    let key = if prepared { "upperdir=" } else { "lowerdir=" };
    m.options.iter().find_map(|o| {
        o.strip_prefix(key)
            .and_then(|v| v.split(':').next())
            .map(PathBuf::from)
    })
}

/// `t` as RFC 3339 UTC (`2026-12-08T17:04:05Z`), what containerd's
/// gc.expire label parses.
pub fn rfc3339(t: SystemTime) -> String {
    let secs = t.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64;
    let (days, rem) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn m(t: &str, source: &str, options: &[&str]) -> Mount {
        Mount {
            r#type: t.into(),
            source: source.into(),
            target: String::new(),
            options: options.iter().map(|s| s.to_string()).collect(),
        }
    }

    #[test]
    fn layer_dir_of_prepare_and_view_mounts() {
        let base = "/var/lib/containerd/io.containerd.snapshotter.v1.overlayfs/snapshots";
        // Prepare with no parent, and a single-layer view: a bind mount.
        let bind = [m("bind", &format!("{base}/1/fs"), &["rw", "rbind"])];
        assert_eq!(
            layer_dir(&bind, true).unwrap(),
            PathBuf::from(format!("{base}/1/fs"))
        );
        assert_eq!(
            layer_dir(&bind, false).unwrap(),
            PathBuf::from(format!("{base}/1/fs"))
        );
        // Prepare on a parent: the upperdir.
        let prep = [m(
            "overlay",
            "overlay",
            &[
                "index=off",
                &format!("workdir={base}/3/work"),
                &format!("upperdir={base}/3/fs"),
                &format!("lowerdir={base}/2/fs:{base}/1/fs"),
            ],
        )];
        assert_eq!(
            layer_dir(&prep, true).unwrap(),
            PathBuf::from(format!("{base}/3/fs"))
        );
        // View of a chain: the top lowerdir.
        let view = [m(
            "overlay",
            "overlay",
            &["index=off", &format!("lowerdir={base}/2/fs:{base}/1/fs")],
        )];
        assert_eq!(
            layer_dir(&view, false).unwrap(),
            PathBuf::from(format!("{base}/2/fs"))
        );
        assert!(layer_dir(&view, true).is_none());
        assert!(layer_dir(&[], true).is_none());
    }

    #[test]
    fn rfc3339_formats_utc() {
        assert_eq!(rfc3339(UNIX_EPOCH), "1970-01-01T00:00:00Z");
        assert_eq!(
            rfc3339(UNIX_EPOCH + Duration::from_secs(1_796_749_445)),
            "2026-12-08T17:04:05Z"
        );
        assert_eq!(
            rfc3339(UNIX_EPOCH + Duration::from_secs(951_782_400)),
            "2000-02-29T00:00:00Z"
        );
    }
}
