//===----------------------------------------------------------------------===//
//
// This source file is part of the Swift Cassandra Client open source project
//
// Copyright (c) 2022-2026 Apple Inc. and the Swift Cassandra Client project authors
// Licensed under Apache License v2.0
//
// See LICENSE.txt for license information
// See CONTRIBUTORS.txt for the list of Swift Cassandra Client project authors
//
// SPDX-License-Identifier: Apache-2.0
//
//===----------------------------------------------------------------------===//

internal import CDataStaxDriver
import Foundation

extension CassandraClient {
    /// A batch of statements to execute in Cassandra.
    ///
    /// Not `Sendable`: a `Batch` must not be used concurrently, and `~Copyable` enforces single
    /// ownership so it cannot be reused after execution.
    public struct Batch: ~Copyable {
        internal let rawPointer: OpaquePointer
        internal let resolver: ((PreparedStatement, [Statement.Value], Statement.Options) throws -> Statement)?

        internal init(
            configuration: Configuration,
            resolver: ((PreparedStatement, [Statement.Value], Statement.Options) throws -> Statement)?
        ) throws {
            self.rawPointer = cass_batch_new(configuration.type.cassBatchType)
            self.resolver = resolver

            if let consistency = configuration.consistency {
                try checkResult {
                    cass_batch_set_consistency(self.rawPointer, consistency.cassConsistency)
                }
            }
            if let serialConsistency = configuration.serialConsistency {
                try checkResult {
                    cass_batch_set_serial_consistency(self.rawPointer, serialConsistency.cassConsistency)
                }
            }
            if let timestamp = configuration.timestamp {
                let microseconds = Int64(timestamp.timeIntervalSince1970 * 1_000_000)
                try checkResult {
                    cass_batch_set_timestamp(self.rawPointer, cass_int64_t(microseconds))
                }
            }
            if let requestTimeout = configuration.requestTimeout {
                let milliseconds = try requestTimeout.driverMilliseconds(UInt64.self, name: "requestTimeout")
                try checkResult {
                    cass_batch_set_request_timeout(self.rawPointer, milliseconds)
                }
            }
            try checkResult {
                cass_batch_set_is_idempotent(self.rawPointer, configuration.isIdempotent ? cass_true : cass_false)
            }
            try checkResult {
                cass_batch_set_tracing(self.rawPointer, configuration.tracing ? cass_true : cass_false)
            }
            if let keyspace = configuration.keyspace {
                try checkResult {
                    cass_batch_set_keyspace_n(self.rawPointer, keyspace, keyspace.utf8.count)
                }
            }
        }

        deinit {
            cass_batch_free(self.rawPointer)
        }

        /// Add a raw statement to this batch. Use this for non-prepared CQL statements only.
        /// For prepared statements, use ``add(prepared:parameters:options:)`` instead.
        public mutating func add(statement: Statement) throws {
            // UDT parameters are only bound when a statement is executed through a session.
            // Adding one here would send it without its UDT values.
            guard !statement.needsUDTBinding else {
                throw CassandraClient.Error.badParams("UDT parameters are not supported in batches")
            }
            try checkResult {
                cass_batch_add_statement(self.rawPointer, statement.rawPointer)
            }
        }

        /// Add a prepared statement with parameters to this batch.
        /// Handles encryption context resolution automatically when encryption is configured.
        public mutating func add(
            prepared: PreparedStatement,
            parameters: [Statement.Value],
            options: Statement.Options = .init()
        ) throws {
            guard !parameters.contains(where: { $0.isUDT }) else {
                throw CassandraClient.Error.badParams("UDT parameters are not supported in batches")
            }
            guard let resolver = self.resolver else {
                throw CassandraClient.Error.encryptionConfigError(
                    "Batch resolver not configured — use session.batch { } to get automatic encryption support"
                )
            }
            let statement = try resolver(prepared, parameters, options)
            try checkResult {
                cass_batch_add_statement(self.rawPointer, statement.rawPointer)
            }
        }

        /// The kind of a batch operation.
        public struct Kind: Sendable, Hashable {
            private enum Backing: Hashable {
                case logged
                case unlogged
                case counter
            }

            private let backing: Backing

            /// All statements are applied atomically with a write to the batch log.
            public static var logged: Self { Self(backing: .logged) }
            /// Statements are applied without atomicity guarantees.
            public static var unlogged: Self { Self(backing: .unlogged) }
            /// All statements must be counter updates.
            public static var counter: Self { Self(backing: .counter) }

            internal var cassBatchType: CassBatchType {
                switch self.backing {
                case .logged: return CASS_BATCH_TYPE_LOGGED
                case .unlogged: return CASS_BATCH_TYPE_UNLOGGED
                case .counter: return CASS_BATCH_TYPE_COUNTER
                }
            }
        }

        /// Batch configuration options.
        public struct Configuration: Sendable {
            /// The batch kind. Defaults to `.logged`.
            public var type: Kind = .logged
            /// The batch's consistency level. `nil` inherits ``CassandraClient/Configuration/consistency``.
            public var consistency: CassandraClient.Consistency?
            /// The batch's serial consistency level for conditional updates. `nil` inherits
            /// ``CassandraClient/Configuration/serialConsistency``.
            public var serialConsistency: CassandraClient.SerialConsistency?
            /// The batch's write timestamp, sent with microsecond precision. `nil` lets the driver's client-side
            /// timestamp generator assign one.
            public var timestamp: Foundation.Date?
            /// The batch's request timeout, rounded up to whole milliseconds. `nil` inherits
            /// ``CassandraClient/Configuration/requestTimeout``.
            public var requestTimeout: Duration?
            /// Whether every statement in the batch is safe to apply more than once. When `true`, the driver
            /// may retry the batch or execute it speculatively. Default `false`.
            public var isIdempotent: Bool = false
            /// Whether the batch uses Cassandra's server-side query tracing, not distributed-tracing spans.
            /// Default `false`.
            public var tracing: Bool = false
            /// The keyspace for the batch, which overrides the session's keyspace from protocol v5. `nil` uses the
            /// keyspace of the first statement in the batch that has one.
            public var keyspace: String?

            /// Creates a configuration with the given options.
            public init(
                type: Kind = .logged,
                consistency: CassandraClient.Consistency? = nil,
                serialConsistency: CassandraClient.SerialConsistency? = nil,
                timestamp: Foundation.Date? = nil,
                requestTimeout: Duration? = nil,
                isIdempotent: Bool = false,
                tracing: Bool = false,
                keyspace: String? = nil
            ) {
                self.type = type
                self.consistency = consistency
                self.serialConsistency = serialConsistency
                self.timestamp = timestamp
                self.requestTimeout = requestTimeout
                self.isIdempotent = isIdempotent
                self.tracing = tracing
                self.keyspace = keyspace
            }
        }
    }
}

// `Batch` is intentionally not `Sendable`; see the type's documentation.
@available(*, unavailable)
extension CassandraClient.Batch: Sendable {}

private func checkResult(body: () -> CassError) throws {
    let result = body()
    guard result == CASS_OK else {
        throw CassandraClient.Error(result, message: "Failed to configure Batch")
    }
}
