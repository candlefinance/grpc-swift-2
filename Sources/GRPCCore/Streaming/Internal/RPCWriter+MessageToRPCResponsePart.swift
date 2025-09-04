/*
 * Copyright 2023, gRPC Authors All rights reserved.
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
@available(gRPCSwift 2.0, *)
struct MessageToRPCResponsePartWriter<
  Serializer: MessageSerializer,
  Bytes: GRPCContiguousBytes & Sendable
>: RPCWriterProtocol where Serializer.Message: Sendable {
  typealias Element = Serializer.Message
  let base: RPCWriter<RPCResponsePart<Bytes>>
  let serializer: Serializer
  init(serializer: Serializer, base: some RPCWriterProtocol<RPCResponsePart<Bytes>>) {
    self.serializer = serializer
    self.base = RPCWriter(wrapping: base)
  }
  func write(_ element: Element) async throws {
    try await self.base.write(.message(self.serializer.serialize(element)))
  }
  func write(contentsOf elements: some Sequence<Serializer.Message>) async throws {
    let requestParts = try elements.map { message -> RPCResponsePart<Bytes> in
      .message(try self.serializer.serialize(message))
    }

    try await self.base.write(contentsOf: requestParts)
  }
}

@available(gRPCSwift 2.0, *)
extension RPCWriter {
  static func serializingToRPCResponsePart<Bytes: GRPCContiguousBytes>(
    into writer: some RPCWriterProtocol<RPCResponsePart<Bytes>>,
    with serializer: some MessageSerializer<Element>
  ) -> Self {
    return RPCWriter(wrapping: MessageToRPCResponsePartWriter(serializer: serializer, base: writer))
  }
}
