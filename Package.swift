// swift-tools-version:6.0
/*
 * Copyright 2024, gRPC Authors All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
import PackageDescription

let products: [Product] = [
  .library(
    name: "GRPCCore",
    targets: ["GRPCCore"]
  ),
  .library(
    name: "GRPCInProcessTransport",
    targets: ["GRPCInProcessTransport"]
  ),
]

let dependencies: [Package.Dependency] = [
  .package(
    url: "https://github.com/apple/swift-collections.git",
    from: "1.1.3"
  ),
]

let targets: [Target] = [
  .target(
    name: "GRPCCore",
    dependencies: [
      .product(name: "DequeModule", package: "swift-collections")
    ],
    // 🚫 no swiftSettings here
  ),
  .target(
    name: "GRPCInProcessTransport",
    dependencies: [
      .target(name: "GRPCCore")
    ]
    // 🚫 no swiftSettings here
  ),
  // 🚫 no GRPCCodeGen target
  // 🚫 no test targets

]

let package = Package(
  name: "grpc-swift-2",
  products: products,
  dependencies: dependencies,
  targets: targets
)
