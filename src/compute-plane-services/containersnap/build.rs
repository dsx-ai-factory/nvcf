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

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The containerd protos import google/protobuf well-known types. A system
    // protoc finds them in its own include dir; the hermetic protoc Bazel
    // passes in PROTOC does not, so Bazel sets PROTOC_WKT_DIR to them.
    let mut includes = vec!["proto".to_string()];
    if let Ok(wkt) = std::env::var("PROTOC_WKT_DIR") {
        includes.push(wkt);
    }
    let includes: Vec<&str> = includes.iter().map(String::as_str).collect();

    // containerd's own API, as a client: containersnapd injects snapshots
    // through Snapshots and Leases, and lists images through Images.
    tonic_build::configure()
        .build_server(false)
        .build_client(true)
        .extern_path(".containerd.types", "crate::proto_types")
        .compile_protos(
            &[
                "proto/snapshots.proto",
                "proto/leases.proto",
                "proto/images.proto",
            ],
            &includes,
        )?;

    // Build types separately so we can include it as proto_types.
    tonic_build::configure()
        .build_server(false)
        .build_client(false)
        .compile_protos(
            &["proto/types/mount.proto", "proto/types/descriptor.proto"],
            &includes,
        )?;

    // Mesh discovery (HRW + gossip). Need both client and server —
    // containersnapd hosts the ContainersnapMesh service AND dials its peers via
    // it. See proto/mesh.proto for the design.
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(&["proto/mesh.proto"], &includes)?;

    Ok(())
}
