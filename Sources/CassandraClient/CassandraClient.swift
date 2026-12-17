//===----------------------------------------------------------------------===//
//
// This source file is part of the Swift Cassandra Client open source project
//
// Copyright (c) 2022 Apple Inc. and the Swift Cassandra Client project authors
// Licensed under Apache License v2.0
//
// See LICENSE.txt for license information
// See CONTRIBUTORS.txt for the list of Swift Cassandra Client project authors
//
// SPDX-License-Identifier: Apache-2.0
//
//===----------------------------------------------------------------------===//

import Atomics
internal import CDataStaxDriver
import Logging
import ServiceLifecycle

/// `CassandraClient` is a wrapper around the [Datastax Cassandra C++ Driver](https://github.com/datastax/cpp-driver)
///  and can be used to run queries against a Cassandra database.
///
/// Use ``withClient(configuration:_:)`` for work with a bounded scope. To own a client for longer,
/// create it with ``init(configuration:)`` and run ``run()``, for example as a service in a
/// `ServiceGroup`.
public final class CassandraClient: Sendable {
    var encryptor: CassandraClient.Encryptor? {
        self.configuration.encryptor
    }

    var encryptionSchemas: [String: CassandraClient.EncryptionSchema] {
        self.configuration.encryptionSchemas
    }

    var keyspace: String? {
        self.configuration.keyspace
    }

    private let configuration: Configuration
    internal let defaultSession: Session
    private let isShutdown = ManagedAtomic<Bool>(false)
    private let isRunning = ManagedAtomic<Bool>(false)

    /// Create a new instance of `CassandraClient`.
    ///
    /// The client connects when ``run()`` starts; requests made before then wait for it. A request on a client
    /// whose ``run()`` is never called keeps waiting until its task is cancelled.
    ///
    /// - Parameters:
    ///   - configuration: The  client's ``Configuration``.
    public init(configuration: Configuration) {
        self.configuration = configuration
        self.defaultSession = Session(configuration: self.configuration)
    }

    deinit {
        precondition(
            self.isShutdown.load(ordering: .relaxed) || !self.isRunning.load(ordering: .relaxed),
            "Client not shut down before the deinit. Let run() finish before releasing a client that was run."
        )
    }

    /// Create a client, run it for the duration of `body`, then shut it down, whether `body` returns or throws.
    ///
    /// If `body` throws, its error is rethrown even when shutting the client down also fails.
    ///
    /// - Parameters:
    ///   - configuration: The client's ``Configuration``.
    ///   - body: The closure to invoke with the client.
    ///
    /// - Returns: The result of `body`.
    public static func withClient<Return: ~Copyable>(
        configuration: Configuration,
        _ body: (CassandraClient) async throws -> Return
    ) async throws -> Return {
        let client = CassandraClient(configuration: configuration)
        // Claimed before `body` starts, so a `run()` inside `body` throws rather than waiting on a
        // cancellation that only comes once `body` returns.
        try client.claimRun()
        // Kept outside the task group, which can only return a copyable value.
        var result: Result<Return, any Swift.Error>?
        var shutdownError: (any Swift.Error)?
        do {
            try await withThrowingTaskGroup(of: Void.self) { group in
                group.addTask {
                    try await client.runClaimed()
                }
                do {
                    result = .success(try await body(client))
                } catch {
                    result = .failure(error)
                }
                // Cancelling ends `run()`, which shuts the client down.
                group.cancelAll()
                try await group.waitForAll()
            }
        } catch {
            shutdownError = error
        }
        guard let outcome = result.take() else {
            preconditionFailure("The task group finished before `body` did")
        }
        switch consume outcome {
        case .success(let value):
            if let shutdownError {
                throw shutdownError
            }
            return value
        case .failure(let error):
            // An error from `body` takes precedence over one from shutting the client down.
            throw error
        }
    }

    /// Connect, run the client's background work until the calling task is cancelled or a `ServiceGroup` triggers
    /// graceful shutdown, then shut the client down.
    ///
    /// Requests need `run()` to be running: they wait until it has connected. The background work is the metrics
    /// poller, when ``Configuration/metricsPollInterval`` is positive and a swift-metrics backend has been
    /// bootstrapped. If connecting fails, `run()` shuts the client down and throws the error.
    ///
    /// - Throws: ``CassandraClient/Error/disconnected`` if the client is already shut down, and
    ///   ``CassandraClient/Error/invalidState(_:)`` if `run()` has already been called.
    public func run() async throws {
        try self.claimRun()
        try await self.runClaimed()
    }

    private func claimRun() throws {
        guard !self.isShutdown.load(ordering: .relaxed) else {
            throw CassandraClient.Error.disconnected
        }
        guard self.isRunning.compareExchange(expected: false, desired: true, ordering: .relaxed).exchanged else {
            throw CassandraClient.Error.invalidState("run() has already been called on this client")
        }
        self.defaultSession.beginConnecting()
    }

    private func runClaimed() async throws {
        let session = self.defaultSession
        do {
            try await session.connect(logger: Logger.current)
        } catch {
            // The failed connect already left the session disconnected; mark the client shut down to match.
            self.isShutdown.store(true, ordering: .relaxed)
            throw error
        }
        try await withThrowingTaskGroup(of: Void.self) { group in
            group.addTask {
                await session.runMetricsPoller()
            }
            // Returns on graceful shutdown; throws `CancellationError` on cancellation.
            _ = try? await gracefulShutdown()
            group.cancelAll()
            try await group.waitForAll()
        }
        try await self.shutdownAsync()
    }

    /// Close the client's connection. Called once, when ``run()`` ends.
    private func shutdownAsync() async throws {
        self.isShutdown.store(true, ordering: .relaxed)
        try await self.defaultSession.shutdownAsync()
    }
}

extension CassandraClient: Service {}

// MARK: - Statements

extension CassandraClient {
    /// Execute a ``Statement``.
    ///
    /// **All** rows are returned, unless the statement sets a page size with
    /// ``Statement/setPagingSize(_:)``, which limits the result to a single page.
    ///
    /// - Parameters:
    ///   - statement: The ``Statement`` to execute.
    ///
    /// - Returns: The resulting ``Rows``.
    public func execute(statement: Statement) async throws -> Rows {
        try await self.defaultSession.execute(statement: statement, logger: Logger.current)
    }

    /// Execute a ``Statement``.
    ///
    /// Resulting rows are paginated.
    ///
    /// - Parameters:
    ///   - statement: The ``Statement`` to execute.
    ///   - pageSize: The maximum number of rows returned per page. Must be positive; a
    ///     non-positive size fails the call with ``CassandraClient/Error/badParams(_:)``.
    ///
    /// - Returns: The ``PaginatedRows``.
    public func execute(
        statement: sending Statement,
        pageSize: Int32
    ) async throws -> PaginatedRows {
        try await self.defaultSession.execute(statement: statement, pageSize: pageSize, logger: Logger.current)
    }

    /// Prepare a CQL query for repeated execution.
    ///
    /// The server parses and validates the query once. The returned ``PreparedStatement`` can then be bound with
    /// different parameters and executed multiple times without re-parsing.
    ///
    /// - Parameters:
    ///   - query: The CQL query string with `?` placeholders.
    ///   - encryptionTable: The table name for encryption context resolution. If provided, PK column names are looked up at prepare time.
    ///     `nil` looks up nothing here; executions then use ``Statement/Options/encryptionTable``, if set.
    ///
    /// - Returns: A ``PreparedStatement``.
    public func prepare(
        _ query: String,
        encryptionTable: String? = nil
    ) async throws -> PreparedStatement {
        try await self.defaultSession.prepare(query, encryptionTable: encryptionTable, logger: Logger.current)
    }

    /// Execute a ``PreparedStatement`` with bound parameters.
    ///
    /// - Parameters:
    ///   - prepared: The ``PreparedStatement`` to execute.
    ///   - parameters: The values to bind to the statement's `?` placeholders.
    ///   - options: Statement options (consistency, timeout, encryption context).
    ///
    /// - Returns: The resulting ``Rows``.
    public func execute(
        prepared: PreparedStatement,
        parameters: [Statement.Value] = [],
        options: Statement.Options = .init()
    ) async throws -> Rows {
        try await self.defaultSession.execute(
            prepared: prepared,
            parameters: parameters,
            options: options,
            logger: Logger.current
        )
    }

    /// Execute a ``PreparedStatement`` and decode each row into a `Decodable` type.
    ///
    /// - Parameters:
    ///   - prepared: The ``PreparedStatement`` to execute.
    ///   - parameters: The values to bind to the statement's `?` placeholders.
    ///   - options: Statement options (consistency, timeout, encryption context).
    ///
    /// - Returns: The decoded rows.
    public func execute<T: Decodable>(
        prepared: PreparedStatement,
        parameters: [Statement.Value] = [],
        options: Statement.Options = .init()
    ) async throws -> [T] {
        try await self.defaultSession.execute(
            prepared: prepared,
            parameters: parameters,
            options: options,
            logger: Logger.current
        )
    }

    /// Execute a ``PreparedStatement`` and decode each row into `model`.
    ///
    /// This is equivalent to the sibling `execute(...)` overload that infers `T` purely from the return type,
    /// but spells out the decoded type explicitly at the call site, e.g.
    /// `try await cassandraClient.execute(prepared: statement, withModelType: Model.self)`.
    ///
    /// - Parameters:
    ///   - prepared: The ``PreparedStatement`` to execute.
    ///   - parameters: The values to bind to the statement's `?` placeholders.
    ///   - options: Statement options (consistency, timeout, encryption context).
    ///   - model: The type to decode each row into.
    ///
    /// - Returns: The decoded rows.
    public func execute<T: Decodable>(
        prepared: PreparedStatement,
        parameters: [Statement.Value] = [],
        options: Statement.Options = .init(),
        withModelType model: T.Type
    ) async throws -> [T] {
        try await self.defaultSession.execute(
            prepared: prepared,
            parameters: parameters,
            options: options,
            logger: Logger.current
        )
    }

    /// Execute a batch of statements.
    ///
    /// - Parameters:
    ///   - configuration: Options to apply to the batch.
    ///   - build: Closure that adds statements to the batch.
    public func batch(
        configuration: Batch.Configuration = .init(),
        _ build: (inout Batch) async throws -> Void
    ) async throws {
        try await self.defaultSession.batch(configuration: configuration, logger: Logger.current, build)
    }
}

// MARK: - Queries

extension CassandraClient {
    /// Execute insert / update / delete or DDL commands where no result is expected.
    public func execute(
        _ command: String,
        parameters: [Statement.Value] = [],
        options: Statement.Options = .init()
    ) async throws {
        try await self.defaultSession.execute(command, parameters: parameters, options: options, logger: Logger.current)
    }

    @available(*, unavailable, renamed: "execute(_:parameters:options:)")
    public func run(
        _ command: String,
        parameters: [Statement.Value] = [],
        options: Statement.Options = .init()
    ) async throws {
        fatalError("unavailable")
    }

    /// Query small data-sets that fit into memory. Only use this when it's safe to buffer the entire data-set into memory.
    public func query<T: Decodable>(
        _ query: String,
        parameters: [Statement.Value] = [],
        options: Statement.Options = .init()
    ) async throws -> [T] {
        try await self.defaultSession.query(query, parameters: parameters, options: options, logger: Logger.current)
    }

    /// Query small data-sets that fit into memory, decoding each row into `model`.
    ///
    /// This is equivalent to the sibling `query(...)` overload that infers `T` purely from the return type,
    /// but spells out the decoded type explicitly at the call site, e.g.
    /// `try await cassandraClient.query("select ...", withModelType: Model.self)`.
    public func query<T: Decodable>(
        _ query: String,
        parameters: [Statement.Value] = [],
        options: Statement.Options = .init(),
        withModelType model: T.Type
    ) async throws -> [T] {
        try await self.defaultSession.query(query, parameters: parameters, options: options, logger: Logger.current)
    }

    /// Query large data-sets where using an interator helps control memory usage.
    ///
    /// - Important:
    ///   - Advancing the iterator invalidates values retrieved by the previous iteration.
    ///   - Attempting to wrap the ``Rows`` sequence in a list will not work; map each row to a value instead, for example with `rows.compactMap { row in ... }`.
    public func query(
        _ query: String,
        parameters: [Statement.Value] = [],
        options: Statement.Options = .init()
    ) async throws -> Rows {
        try await self.defaultSession.query(query, parameters: parameters, options: options, logger: Logger.current)
    }

    /// Query large data-sets where the number of rows fetched at a time is limited by `pageSize`.
    ///
    /// A non-positive `pageSize` fails the call with ``CassandraClient/Error/badParams(_:)``.
    public func query(
        _ query: String,
        parameters: sending [Statement.Value] = [],
        pageSize: Int32,
        options: Statement.Options = .init()
    ) async throws -> PaginatedRows {
        try await self.defaultSession.query(
            query,
            parameters: parameters,
            pageSize: pageSize,
            options: options,
            logger: Logger.current
        )
    }

    /// Query large data-sets where the number of rows fetched at a time is limited by `pageSize`,
    /// decoding each row into `T` as the sequence is iterated, rather than materializing the whole
    /// decoded result set as an array.
    ///
    /// A non-positive `pageSize` fails the call with ``CassandraClient/Error/badParams(_:)``.
    ///
    /// - Note: Unlike the raw ``query(_:parameters:pageSize:options:)`` sequence, decoded values
    ///   are independent Swift values and remain valid after the sequence is advanced.
    public func query<T: Decodable & Sendable>(
        _ query: String,
        parameters: sending [Statement.Value] = [],
        pageSize: Int32,
        options: Statement.Options = .init()
    ) async throws -> some AsyncSequence<T, any Swift.Error> {
        try await self.defaultSession.query(
            query,
            parameters: parameters,
            pageSize: pageSize,
            options: options,
            logger: Logger.current,
            withModelType: T.self
        )
    }

    /// Query large data-sets where the number of rows fetched at a time is limited by `pageSize`,
    /// decoding each row into `model` as the sequence is iterated.
    ///
    /// This is equivalent to the sibling `query(...)` overload that infers `T` purely from the return type,
    /// but spells out the decoded type explicitly at the call site, e.g.
    /// `try await cassandraClient.query("select ...", pageSize: 100, withModelType: Model.self)`.
    ///
    /// A non-positive `pageSize` fails the call with ``CassandraClient/Error/badParams(_:)``.
    public func query<T: Decodable & Sendable>(
        _ query: String,
        parameters: sending [Statement.Value] = [],
        pageSize: Int32,
        options: Statement.Options = .init(),
        withModelType model: T.Type
    ) async throws -> some AsyncSequence<T, any Swift.Error> {
        try await self.defaultSession.query(
            query,
            parameters: parameters,
            pageSize: pageSize,
            options: options,
            logger: Logger.current,
            withModelType: model
        )
    }
}
