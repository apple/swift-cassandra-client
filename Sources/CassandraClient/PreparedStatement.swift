//===----------------------------------------------------------------------===//
//
// This source file is part of the Swift Cassandra Client open source project
//
// Copyright (c) 2022-2025 Apple Inc. and the Swift Cassandra Client project authors
// Licensed under Apache License v2.0
//
// See LICENSE.txt for license information
// See CONTRIBUTORS.txt for the list of Swift Cassandra Client project authors
//
// SPDX-License-Identifier: Apache-2.0
//
//===----------------------------------------------------------------------===//

internal import CDataStaxDriver

extension CassandraClient {
    /// A server-side prepared statement that can be efficiently executed multiple times with different parameters.
    public struct PreparedStatement: Sendable {
        private let rawPointer: CassPrepared
        private let _parameterCount: Int

        /// The table name for encryption context resolution.
        ///
        /// `nil` when the statement was prepared without one. Executions then use
        /// ``CassandraClient/Statement/Options/encryptionTable``, and run no encryption binding validation or
        /// context inference if that is `nil` too.
        public let encryptionTable: String?

        /// PK column names (partition + clustering keys), looked up once at prepare time to avoid repeated schema metadata queries.
        internal let primaryKeyColumnNames: [String]

        /// The CQL text this statement was prepared from, so prepared-path logs show the real query rather than `"(prepared)"`.
        internal let query: String

        internal init(
            rawPointer: CassPrepared,
            query: String = "(prepared)",
            encryptionTable: String? = nil,
            primaryKeyColumnNames: [String] = []
        ) {
            self.rawPointer = rawPointer
            self.query = query
            self.encryptionTable = encryptionTable
            self.primaryKeyColumnNames = primaryKeyColumnNames
            var count = 0
            var namePtr: UnsafePointer<CChar>?
            var nameLength = Int()
            while self.rawPointer.parameterName(count: count, namePtr: &namePtr, nameLength: &nameLength) == CASS_OK {
                count += 1
            }
            self._parameterCount = count
        }

        /// The number of bind parameters in this prepared statement.
        public var parameterCount: Int {
            self._parameterCount
        }

        /// Gets the column name for the parameter at the given index.
        ///
        /// - Parameter index: Zero-based parameter index.
        /// - Returns: The column name, or `nil` if the index is out of bounds.
        public func parameterName(at index: Int) -> String? {
            var namePtr: UnsafePointer<CChar>?
            var nameLength = Int()
            let result = self.rawPointer.parameterName(count: index, namePtr: &namePtr, nameLength: &nameLength)
            guard result == CASS_OK, let namePtr = namePtr else {
                return nil
            }
            let buffer = UnsafeBufferPointer(start: namePtr, count: nameLength)
            return buffer.withMemoryRebound(to: UInt8.self) {
                String(decoding: $0, as: UTF8.self)
            }
        }

        /// Creates a bound statement from this prepared statement, ready for parameter binding and execution.
        ///
        /// The returned `OpaquePointer` is a `CassStatement*` that must be freed with `cass_statement_free`.
        func bind() -> OpaquePointer {
            self.rawPointer.bind()
        }
    }
}
