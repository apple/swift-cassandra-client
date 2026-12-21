# Swift-cassandra-client-0001: Cassandra public API

## Overview

- **Proposal:** Swift-cassandra-client-0001
- **Author(s):** Shruti Sekaran
- **Note:** This pull request exists to discuss the proposal. It will be closed rather than merged.
- **Platforms:** macOS, iOS, tvOS, watchOS, visionOS, Linux
- **Module:** Cassandra

## Introduction

The `Cassandra` module is a Swift client for [Apache Cassandra](https://cassandra.apache.org), an open-source distributed database queried with [CQL](https://cassandra.apache.org/doc/latest/cassandra/developing/cql/index.html) (Cassandra Query Language). It wraps the open-source [DataStax C++ driver](https://github.com/datastax/cpp-driver) for Cassandra in an `async` API. Its entry point, the `CassandraClient` class, runs as a [swift-service-lifecycle](https://github.com/swift-server/swift-service-lifecycle) `Service`. The public API falls into five areas:

- Client: creating, configuring and running a client, and authentication.
- Statements and execution: statements, prepared statements, batches and consistency levels.
- Results and data model: query results and data types such as `Rows`, `Row`, `Column` and `PaginatedRows`.
- Errors: `CassandraClient.Error` and `CassandraClient.ConfigurationError`.
- Observability: request logging, metrics and tracing.

This proposal presents the public API of the `Cassandra` module.

## Motivation

The DataStax C++ driver, which the client wraps, exposes its functionality through a C interface: handles that the caller frees, and futures that the caller waits on or gives a callback. A Swift client has to offer that functionality as `async` methods, Swift types and thrown errors. Server applications add two needs: a client that runs for the life of the process and shuts down with it, and monitoring. They fall under Client and Observability below.

The responsibilities are the five areas of the Introduction:

- Client: configuring and authenticating the client, keeping a pool of connections to the cluster, running for the life of a server process, and shutting down.
- Statements and execution: running statements, prepared statements (prepared once on the cluster and then run with different values) and batches (several writes grouped into one statement), each at a chosen consistency level (how many of the nodes holding copies of a row must acknowledge a write or respond to a read).
- Results and data model: reading rows and typed column values, and fetching large results one page (a limited number of rows) at a time.
- Errors: reporting failures on the cluster and in the client, and invalid configuration, to the caller.
- Observability: logging requests, reporting the C++ driver's request latency, connection and timeout metrics, and tracing requests.

## Proposed solution

The package wraps the DataStax C++ driver in one public library, `Cassandra`. The driver and libuv (the asynchronous I/O library the driver uses) are built from source as internal targets, so no C type is public. Five patterns recur across the API.

- Swift Concurrency: requests, lifecycle and paging are `async`, and background work runs in child tasks of `run()`. Callers await results in place of C futures and callbacks.
- Value types first: most public types are `Sendable` structs, such as `Configuration`. Values pass between tasks, and no caller frees a C handle.
  - Classes own the lifecycle, a driver object or locked state.
  - Types that are not `Sendable` hold or borrow memory: driver objects, the caller's memory for `Statement.Value` (through `bytesUnsafe(_:)`), and `UDT`, whose fields are `Statement.Value`s.
- Closed sets that can grow: `Consistency`, `ProtocolVersion`, `SpeculativeExecutionPolicy` and similar sets are structs with static members, so new values do not break callers. The public API has no enums.
- A typed member for each supported CQL type (a Cassandra column type) on `Column` and `Statement.Value`. `Row` has the same members for every type except UDTs, which are read through `Column`. A column reads as a Swift optional, not a C value and an error code.
  - `nil` covers a missing column, which `Row.column(_:)` reports by returning `nil`, a null, which `Column.isNull()` reports, a value of another type, and text that is not valid UTF-8. Decoding into a `Decodable` model throws a distinct `DecodingError` for each cause.
- The swift-server packages for logging, lifecycle, metrics and tracing: the client logs to `Logger.current`, so the client's logs, metrics and spans appear alongside the application's.

The five areas of the Introduction follow, and the Example usage section after them shows each in code.

1. Client
   - `CassandraClient` is a swift-service-lifecycle `Service`. `run()` connects and returns when its task is cancelled or a `ServiceGroup` triggers graceful shutdown.
   - A long-lived application runs it in a `ServiceGroup`. A short job wraps a closure in `withClient(configuration:_:)`, which runs `run()` for it.
   - `Configuration` holds the settings. Its initializers that take a `ConfigReader` read them from [swift-configuration](https://github.com/apple/swift-configuration). The `consistency` key takes the Swift name of a level, such as `localQuorum`. The `protocolVersion` key accepts 3 or 4, the versions the driver supports; `ProtocolVersion` also names 1, 2 and 5, which fail when the client connects. `PasswordAuthenticator` implements the `Authenticator` protocol.
   - TLS is set through `transportSecurity`, as `.tls(TLS(trustedCertificates:certificateVerification:clientCredentials:))`. Its certificates and private key are `X509` types from [swift-certificates](https://github.com/apple/swift-certificates). A TLS configuration whose trusted certificates are `nil` or empty fails every verification mode except `none`.

2. Statements and execution
   - One operation runs requests: `execute(statement:)`, with a paged form when `pageSize` is passed. The other `execute` and `query` methods build a `Statement` and call it.
   - Conveniences:
     - `query` takes a CQL string and returns `Rows` or an array of a `Decodable` model type, or, with `pageSize`, a paged sequence of rows or of a model type. The paged model form also has a `withModelType:` overload, because its opaque return type cannot be pinned by annotating a local.
     - `execute(_:)` with a command string runs `query`, throws if the command fails, and drops the rows.
     - `execute(prepared:)` builds a `Statement` from a `PreparedStatement` and runs it.
   - Parameters are `Statement.Value`s. Paged overloads take the parameters, or the `Statement`, as `sending` (handed over by the caller), since `PaginatedRows` keeps the statement for later pages.
   - `Statement` is a class that is not `Sendable`: it owns the driver's statement and frees it in `deinit`, and `PaginatedRows` reuses the same instance for each page. The driver reads it while a request is in flight, so it is not reused until that `execute` completes.
   - `prepare` returns a `Sendable` `PreparedStatement`.
   - `batch` lends a `~Copyable` (non-copyable, so single-owner) `Batch` `inout` to a closure.
   - `Statement.Options` and `Batch.Configuration` carry settings such as consistency and `isIdempotent`, and each has an initializer that takes them.

3. Results and data model
   - `Rows` is a `Sequence` of `Row`. `Column` and `Row` follow the typed-member pattern above.
   - A `Row` reads the row the sequence is on, so its columns are valid until the loop advances. Values decoded into a model, or copied out of a row (for example with `compactMap`), stay valid.
   - A `UDT` (user-defined type, a record type defined in the schema) is written as a `UDT` value and read through `Column.field(_:)`.
   - Paged results are `PaginatedRows`, an `AsyncSequence` of `Row`; `nextPage()` fetches the next page as `Rows`. For a model type, the result is `some AsyncSequence<T, any Error>`.

4. Errors
   - Failures throw `CassandraClient.Error`, an `Equatable` struct whose static members make new kinds additive.
   - Three kinds are constants that match with `==`. The others take a message, which `==` compares too.
   - `wasRequestUnexecuted` is true when the cluster rejected a request before running it. It can then be retried even when not idempotent.
   - Configuration initializers that take a `ConfigReader`, and the `TLS.ClientCredentials` initializer, throw `ConfigurationError`. Decoding throws Swift's `DecodingError`. A request cancelled while it waits for the client to connect throws `CancellationError`, `batch` rethrows what its closure throws, and `run()` rethrows an error from a `contactPointsProvider`, so the methods use untyped `throws`.

5. Observability
   - Requests log to `Logger.current`. `slowQueryThreshold` logs a successful query at `.debug` when its latency reaches that threshold, and `logBoundValues` includes bound parameter values in request logs.
   - With a [swift-metrics](https://github.com/apple/swift-metrics) backend bootstrapped and `metricsPollInterval` positive (default 10 seconds), `run()` publishes the driver's request latency, total connections, connection timeouts and request timeouts as gauges.
   - Each request runs in a tracing span named by operation, with OpenTelemetry database attributes.

## Example usage

The snippets come from an order-history service. They cover each area, plus a testing example, and compile in Swift 6 mode with Swift 6.2.3 or later, the package's minimum.

### Client

```swift
import Cassandra
import Foundation
import Logging  // swift-log
import ServiceLifecycle  // swift-service-lifecycle
import UnixSignals  // swift-service-lifecycle

var configuration = CassandraClient.Configuration(
    // Contact points are the cluster's servers the driver connects to first.
    contactPoints: ["cassandra.example.com"], port: 9042, protocolVersion: .v4)
configuration.keyspace = "shop"  // optional; a keyspace is Cassandra's namespace of tables, and unqualified names resolve in it

// The client is a Service that starts and stops with the service's other parts.
// `ingest` stands for another Service of the application.
let client = CassandraClient(configuration: configuration)
let group = ServiceGroup(services: [client, ingest], gracefulShutdownSignals: [.sigterm])
try await group.run()
```

The initializer takes the three required inputs; every other setting, including authentication and TLS, is a property with a default. `Configuration` is a struct; set its properties before creating the client.

Requests come from the application's other services, such as `ingest`, which are given the client when they are created. A request made before the client connects waits for it.

For a short job, `withClient` runs the client while a closure executes and shuts it down afterward, so no `ServiceGroup` is needed:

```swift
try await CassandraClient.withClient(configuration: configuration) { client in
    try await client.execute("truncate shop.orders")
}
```

### Statements, execution and errors

```swift
// `customer` and `id` are UUID values the service already holds, and `logger` is its swift-log Logger.
// A prepared statement is a query the server parses once; `?` marks a value bound on each call.
let insert = try await client.prepare("insert into orders (customer, id, status) values (?, ?, ?)")
let options = CassandraClient.Statement.Options(
    consistency: .localQuorum,  // how many replicas (copies of the row) must answer
    isIdempotent: true)  // repeating the write is safe, so the driver may retry it
do {
    _ = try await client.execute(
        prepared: insert, parameters: [.uuid(customer), .uuid(id), .string("placed")], options: options)
} catch let error as CassandraClient.Error where error == .disconnected {
    logger.warning("the client is shut down or shutting down")
} catch let error as CassandraClient.Error {
    logger.error("write failed", metadata: ["reason": "\(error.shortDescription)"])
}
```

`CassandraClient.Error` is one `Equatable` struct for driver, server, TLS and client-state failures. Being a struct, it can gain failure kinds without breaking callers. Three conditions match with `==`: `.disconnected`, `.rowsExhausted` and `.concurrentPaginationUnsupported`. Other kinds carry a message, which `==` compares too. `shortDescription` is a fixed label that is safe to log; `description` can include the server's message.

A batch groups several writes into one statement:

```swift
// `shipped` holds the ids of the customer's orders that have shipped.
let ship = try await client.prepare("update orders set status = ? where customer = ? and id = ?")
try await client.batch { batch in
    for id in shipped {
        try batch.add(prepared: ship, parameters: [.string("shipped"), .uuid(customer), .uuid(id)])
    }
}
```

The closure receives the `Batch` `inout`. It is `~Copyable`, so it has one owner and is not reused after it runs.

### Results and data model

```swift
struct Order: Decodable, Sendable { var id: UUID; var status: String }

let orders = try await client.query(
    "select id, status from orders where customer = ?",
    parameters: [.uuid(customer)], pageSize: 100, withModelType: Order.self)
// A page is one server response of up to 100 rows; the loop fetches the next when it needs it.
for try await order in orders { print(order.id, order.status) }
```

Rows decode by column name. Without `pageSize`, annotate the result to get an array of the whole result, as in `let orders: [Order] = try await client.query(…)`; `withModelType:` is only on the paged form.

To map rows by hand, read typed columns from each `Row` in `compactMap`. A typed accessor returns `nil` for a missing column, a null or a value of another type, and `compactMap` drops such rows:

```swift
let rows: CassandraClient.Rows = try await client.query("select name from customers")
let names = rows.compactMap { $0.column("name")?.string }
```

### Observability

```swift
// Set before the client is created. With a swift-metrics backend bootstrapped, run() publishes
// the driver's statistics as gauges,
// such as cassandra.requests.latency_us.p99 and cassandra.connections.total.
configuration.metricsPollInterval = .seconds(30)  // how often; nil or .zero stops publishing
configuration.metricsSessionName = "orders"  // adds a session dimension to tell clients apart
```

Requests log to `Logger.current` and record [swift-distributed-tracing](https://github.com/apple/swift-distributed-tracing) spans.

### Testing code that uses the client

The package ships no test double and its result types have no public initializers, so the service depends on a protocol of its own, `OrderStore` below. The conformance that wraps the client is tested against a running cluster; the logic above it is tested with a fake.

```swift
import Cassandra
import Foundation
import Testing  // Swift Testing

protocol OrderStore: Sendable { func statuses(for customer: UUID) async throws -> [String] }

struct CassandraOrderStore: OrderStore {
    let client: CassandraClient
    func statuses(for customer: UUID) async throws -> [String] {
        let rows: CassandraClient.Rows = try await client.query(
            "select status from orders where customer = ?", parameters: [.uuid(customer)])
        return rows.compactMap { $0.column("status")?.string }
    }
}

struct FakeOrderStore: OrderStore {
    var orders: [UUID: [String]]
    func statuses(for customer: UUID) async throws -> [String] { orders[customer] ?? [] }
}

func shippedCount(for customer: UUID, in store: some OrderStore) async throws -> Int {
    try await store.statuses(for: customer).filter { $0 == "shipped" }.count
}

@Test func countsShipped() async throws {
    let customer = UUID()
    let store = FakeOrderStore(orders: [customer: ["shipped", "placed", "shipped"]])
    #expect(try await shippedCount(for: customer, in: store) == 2)
}
```

## Detailed design

This section lists the public declarations of the `Cassandra` module, 638 in all, generated from the module's symbol graph (the compiler's list of public declarations). Members that come from conformances or that the compiler synthesizes, and declarations marked unavailable, are not listed.

On Apple platforms the package declares macOS 15, iOS 18, tvOS 18, watchOS 11 and visionOS 2 as its minimums. The floor is set once for the package, so declarations carry no platform `@available`. `PaginatedRows` has two deprecated members. The declarations use types from these modules:

```swift
import Configuration     // ConfigReader
import Foundation        // Date, Decimal, LocalizedError, UUID
import ServiceLifecycle  // Service
import X509              // Certificate, Certificate.PrivateKey
```

Doc comments are copied as written. 26 of the 638 declarations have none: 22 `description`, `debugDescription` and `customMirror` members, and four iterator and `Element` declarations.

### Client

#### Swift: Cassandra

````swift
/// `CassandraClient` is a wrapper around the [Datastax Cassandra C++ Driver](https://github.com/datastax/cpp-driver)
///  and can be used to run queries against a Cassandra database.
///
/// Use ``withClient(configuration:_:)`` for work with a bounded scope. To own a client for longer,
/// create it with ``init(configuration:)`` and run ``run()``, for example as a service in a
/// `ServiceGroup`.
///
/// A class because it has a `deinit` that checks run and shutdown state.
public final class CassandraClient : Sendable, Service {
    /// Create a new instance of `CassandraClient`.
    ///
    /// The client connects when ``run()`` starts; requests made before then wait for it. A request on a client
    /// whose ``run()`` is never called keeps waiting until its task is cancelled.
    ///
    /// - Parameters:
    ///   - configuration: The  client's ``Configuration``.
    public init(configuration: Configuration)

    /// Execute a batch of statements.
    ///
    /// - Parameters:
    ///   - configuration: Options to apply to the batch.
    ///   - build: Closure that adds statements to the batch.
    public func batch(configuration: Batch.Configuration = .init(), _ build: (inout Batch) async throws -> Void) async throws

    /// Execute insert / update / delete or DDL commands where no result is expected.
    public func execute(_ command: String, parameters: [Statement.Value] = [], options: Statement.Options = .init()) async throws

    /// Execute a ``PreparedStatement`` with bound parameters.
    ///
    /// - Parameters:
    ///   - prepared: The ``PreparedStatement`` to execute.
    ///   - parameters: The values to bind to the statement's `?` placeholders.
    ///   - options: Statement options (consistency, timeout).
    ///
    /// - Returns: The resulting ``Rows``, buffered in memory. Bound large results with a CQL `LIMIT`.
    public func execute(prepared: PreparedStatement, parameters: [Statement.Value] = [], options: Statement.Options = .init()) async throws -> Rows

    /// Execute a ``PreparedStatement`` and decode each row into a `Decodable` type.
    ///
    /// - Parameters:
    ///   - prepared: The ``PreparedStatement`` to execute.
    ///   - parameters: The values to bind to the statement's `?` placeholders.
    ///   - options: Statement options (consistency, timeout).
    ///
    /// - Returns: The decoded rows, buffered in memory. Bound large results with a CQL `LIMIT`.
    public func execute<T>(prepared: PreparedStatement, parameters: [Statement.Value] = [], options: Statement.Options = .init()) async throws -> [T] where T : Decodable

    /// Execute a ``Statement``.
    ///
    /// **All** rows are returned, unless the statement sets a page size with
    /// ``Statement/setPagingSize(_:)``, which limits the result to a single page.
    /// The whole result is buffered in memory; use ``execute(statement:pageSize:)`` for large results.
    ///
    /// - Parameters:
    ///   - statement: The ``Statement`` to execute.
    ///
    /// - Returns: The resulting ``Rows``.
    public func execute(statement: Statement) async throws -> Rows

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
    public func execute(statement: sending Statement, pageSize: Int32) async throws -> PaginatedRows

    /// Prepare a CQL query for repeated execution.
    ///
    /// The server parses and validates the query once. The returned ``PreparedStatement`` can then be bound with
    /// different parameters and executed multiple times without re-parsing.
    ///
    /// - Parameters:
    ///   - query: The CQL query string with `?` placeholders.
    ///   - encryptionTable: The table name for encryption context resolution. If provided, PK column names are looked up at prepare time.
    ///     `nil` looks up nothing here; executions then use `Statement/Options/encryptionTable`, if set.
    ///
    /// - Returns: A ``PreparedStatement``.
    public func prepare(_ query: String, encryptionTable: String? = nil) async throws -> PreparedStatement

    /// Query small data-sets, reading rows through an iterator.
    ///
    /// The whole result is buffered in memory; use ``query(_:parameters:pageSize:options:)`` for large results.
    ///
    /// - Important: A ``Row`` and its columns are valid only until the iterator advances. To keep
    ///   values, map each row to a value, for example with `rows.compactMap { row in ... }`.
    public func query(_ query: String, parameters: [Statement.Value] = [], options: Statement.Options = .init()) async throws -> Rows

    /// Query small data-sets that fit into memory. Only use this when it's safe to buffer the entire data-set into memory.
    /// For large results, use ``query(_:parameters:pageSize:options:)``.
    public func query<T>(_ query: String, parameters: [Statement.Value] = [], options: Statement.Options = .init()) async throws -> [T] where T : Decodable

    /// Query large data-sets where the number of rows fetched at a time is limited by `pageSize`.
    ///
    /// A non-positive `pageSize` fails the call with ``CassandraClient/Error/badParams(_:)``.
    public func query(_ query: String, parameters: sending [Statement.Value] = [], pageSize: Int32, options: Statement.Options = .init()) async throws -> PaginatedRows

    /// Query large data-sets where the number of rows fetched at a time is limited by `pageSize`,
    /// decoding each row into `T` as the sequence is iterated, rather than materializing the whole
    /// decoded result set as an array.
    ///
    /// A non-positive `pageSize` fails the call with ``CassandraClient/Error/badParams(_:)``.
    ///
    /// - Note: Unlike the raw ``query(_:parameters:pageSize:options:)`` sequence, decoded values
    ///   are independent Swift values and remain valid after the sequence is advanced.
    public func query<T>(_ query: String, parameters: sending [Statement.Value] = [], pageSize: Int32, options: Statement.Options = .init()) async throws -> some AsyncSequence<T, any Swift.Error> where T : Decodable, T : Sendable

    /// Query large data-sets where the number of rows fetched at a time is limited by `pageSize`,
    /// decoding each row into `model` as the sequence is iterated.
    ///
    /// The return type is opaque, so annotating a local cannot pin `T`; `model` names it at the call site.
    ///
    /// A non-positive `pageSize` fails the call with ``CassandraClient/Error/badParams(_:)``.
    public func query<T>(_ query: String, parameters: sending [Statement.Value] = [], pageSize: Int32, options: Statement.Options = .init(), withModelType model: T.Type) async throws -> some AsyncSequence<T, any Swift.Error> where T : Decodable, T : Sendable

    /// Connect, run the client's background work until the calling task is cancelled or a `ServiceGroup` triggers
    /// graceful shutdown, then shut the client down.
    ///
    /// Requests need `run()` to be running: they wait until it has connected. The background work is the metrics
    /// poller, when ``Configuration/metricsPollInterval`` is positive and a swift-metrics backend has been
    /// bootstrapped. If connecting fails, `run()` shuts the client down and throws the error.
    ///
    /// - Throws: ``CassandraClient/Error/disconnected`` if the client is already shut down, and
    ///   ``CassandraClient/Error/invalidState(_:)`` if `run()` has already been called.
    public func run() async throws

    /// Create a client, run it for the duration of `body`, then shut it down, whether `body` returns or throws.
    ///
    /// If `body` throws, its error is rethrown even when shutting the client down also fails.
    ///
    /// - Parameters:
    ///   - configuration: The client's ``Configuration``.
    ///   - body: The closure to invoke with the client.
    ///
    /// - Returns: The result of `body`.
    public static func withClient<Return>(configuration: Configuration, _ body: (CassandraClient) async throws -> Return) async throws -> Return where Return : ~Copyable

    /// A SASL authenticator. Use ``PasswordAuthenticator`` for username and password; conform a custom
    /// type for other mechanisms (e.g. AWS SigV4 for Amazon Keyspaces, or Kerberos).
    ///
    /// The client drives a SASL (Simple Authentication and Security Layer) handshake: it produces an
    /// initial response, answers any server challenges, then observes success. Set an instance on
    /// ``Configuration/authenticator`` to use it.
    ///
    /// Tokens are opaque bytes. Returned responses are `[UInt8]?` where `nil` sends an empty response;
    /// received challenge/success tokens are always a (possibly empty) `[UInt8]`.
    ///
    /// - Important: A single authenticator instance is shared across every connection the driver opens —
    ///   the initial connection and every reconnect over the session's lifetime — and its methods are
    ///   invoked **concurrently** by the driver's I/O threads. Conforming types must therefore be
    ///   `Sendable` and safe under concurrent invocation. `Sendable` governs transfer between concurrency
    ///   domains, not concurrent entry into these synchronous methods, so **the compiler enforces none of
    ///   this**: an `@unchecked Sendable` conformer over mutable state can compile and still race. A
    ///   mechanism carrying mutable state must serialize its own access.
    ///
    /// A single-token mechanism such as SASL PLAIN implements only ``initialResponse()``:
    ///
    /// ```swift
    /// struct PlaintextAuthenticator: CassandraClient.Authenticator {
    ///     let username: String
    ///     let password: String
    ///     func initialResponse() throws -> [UInt8]? {
    ///         [0x00] + Array(username.utf8) + [0x00] + Array(password.utf8)
    ///     }
    /// }
    /// ```
    public protocol Authenticator : Sendable {
        /// Answer a server challenge. The challenge is always present (possibly empty). Return `nil` when
        /// the client has nothing further to send.
        func evaluateChallenge(_ challenge: [UInt8]) throws -> [UInt8]?

        /// The initial response that begins the SASL handshake. `nil` sends an empty response.
        func initialResponse() throws -> [UInt8]?

        /// Check the final token the server sends when it accepts authentication (always present, may be empty).
        /// Throw to reject it, which fails the connection. Mechanisms with nothing to check can rely on the
        /// default, which does nothing.
        func onSuccess(_ token: [UInt8]) throws
    }

    /// Configuration for the ``CassandraClient``.
    public struct Configuration : CustomDebugStringConvertible, CustomReflectable, CustomStringConvertible, Sendable {
        /// Hostnames or IP addresses of nodes in the cluster.
        public typealias ContactPoints = [String]

        /// Initializes ``CassandraClient/Configuration`` from a `ConfigReader`.
        ///
        /// Unless noted otherwise, each key maps onto the property of the same name, an absent key leaves that
        /// property at its default, and every value is read once here — later provider updates do not affect the
        /// returned configuration. `contactPoints` is the only exception. A value of the wrong type for an
        /// optional key is ignored, and the default applies.
        ///
        /// To supply the contact points in code instead — e.g. from service discovery — use
        /// ``init(configReader:contactPointsProvider:)``, which reads every other key as this
        /// initializer does.
        ///
        /// ## Configuration keys:
        /// - `contactPoints` (string array, required): Initial contact points of the Cassandra cluster. Must hold
        ///   at least one entry, none of them blank. Unlike every other key, this one is re-read from
        ///   `configReader` on each cluster creation rather than captured, so a reloading provider's new seeds
        ///   apply to subsequent connections. A re-read that fails validation fails that connection.
        /// - `port` (int, optional, default: 9042): Port the cluster listens on, 1 through 65535.
        /// - `protocolVersion` (int, optional, default: 4): Native protocol version, either 3 or 4.
        /// - `username` (string, optional): Username for password authentication. Together with `password`, sets
        ///   ``authenticator`` to a ``CassandraClient/PasswordAuthenticator``. Requires `password`.
        /// - `password` (string, optional, secret): Password for password authentication. Requires `username`.
        /// - `keyspace` (string, optional): Keyspace the session connects to.
        /// - `numIOThreads` (int, optional): Number of driver IO threads.
        /// - `connectTimeoutMillis` (int, optional): ``connectTimeout``, in milliseconds.
        /// - `requestTimeoutMillis` (int, optional): ``requestTimeout``, in milliseconds.
        /// - `resolveTimeoutMillis` (int, optional): ``resolveTimeout``, in milliseconds.
        /// - `slowQueryThresholdMillis` (int, optional): ``slowQueryThreshold``, in milliseconds.
        /// - `logBoundValues` (bool, optional): Include bound parameter values in request logs.
        /// - `coreConnectionsPerHost` (int, optional): Number of connections kept open per host.
        /// - `tcpNodelay` (bool, optional, default: true): Whether to disable Nagle's algorithm on each connection.
        /// - `tcpKeepalive` (bool, optional, default: false): Whether to enable TCP keepalive.
        /// - `tcpKeepaliveDelaySeconds` (int, optional): ``tcpKeepaliveDelay``, in seconds.
        /// - `connectionHeartbeatIntervalSeconds` (int, optional): ``connectionHeartbeatInterval``, in seconds.
        /// - `connectionIdleTimeoutSeconds` (int, optional): ``connectionIdleTimeout``, in seconds.
        /// - `isSchemaMetadataEnabled` (bool, optional, default: true): Whether the driver retrieves and updates
        ///   schema metadata.
        /// - `hostnameResolution` (bool, optional, default: false): Whether to perform reverse DNS lookups on cluster hosts.
        /// - `randomizedContactPoints` (bool, optional, default: true): Whether to shuffle the resolved contact points.
        /// - `isNoCompactEnabled` (bool, optional, default: false): Whether to send the `NO_COMPACT` startup option.
        /// - `prepareOnAllHosts` (bool, optional, default: true): Whether a statement prepared on one host is then
        ///   prepared on every other available host.
        /// - `prepareOnUpOrAddHost` (bool, optional, default: true): Whether cached statements are prepared on a host
        ///   that comes back up or joins the cluster.
        /// - `consistency` (string, optional): Consistency level, one of the levels of ``CassandraClient/Consistency``.
        /// - `serialConsistency` (string, optional): Serial consistency level for LWT operations, one of the levels of ``CassandraClient/SerialConsistency``.
        /// - `metricsPollIntervalMillis` (int, optional): ``metricsPollInterval``, in milliseconds. `0` turns the poller off.
        ///   A negative value or one above `UInt32.max` throws.
        /// - `metricsSessionName` (string, optional): Value of the `session` dimension on emitted metrics.
        /// - `tls` (scoped, optional): TLS configuration read by ``CassandraClient/Configuration/TLS/init(configReader:)``.
        ///   Only applied if `tls.enabled` is `true`. If it is not, but other `tls` keys are set, those keys are
        ///   ignored and a warning is logged to `Logger.current`.
        /// - `loadBalancingStrategy` (scoped, optional): Load balancing strategy read by
        ///   ``CassandraClient/Configuration/LoadBalancingStrategy/init(configReader:)``. Only applied if
        ///   `loadBalancingStrategy.strategy` is present.
        /// - `speculativeExecutionPolicy` (scoped, optional): Speculative execution policy read by ``CassandraClient/Configuration/SpeculativeExecutionPolicy/init(configReader:)``.
        ///
        /// A custom ``authenticator``, `encryptor` and `encryptionSchemas` cannot be expressed in
        /// configuration and must be set in code.
        ///
        /// - Throws: If a value is out of range or is not one of the accepted values for its key, a required key is
        ///   missing, or a replaced key is set. `contactPoints` is
        ///   validated here too, but because it is re-read it can also fail later, via the callback passed to ``contactPointsProvider``.
        ///
        /// - Parameters:
        ///   - configReader: The reader to read configuration from.
        public init(configReader: ConfigReader) throws

        /// Initializes ``CassandraClient/Configuration`` from a `ConfigReader`, with the cluster's contact
        /// points supplied in code rather than read from configuration.
        ///
        /// Use this initializer when the contact points come from somewhere other than configuration — service
        /// discovery, for example. Every key documented on ``init(configReader:)`` is read in the same way,
        /// except `contactPoints`, which is ignored here. A warning is logged to `Logger.current` if it is set.
        ///
        /// - Throws: If a value is out of range or is not one of the accepted values for its key, or a required
        ///   key is missing.
        ///
        /// - Parameters:
        ///   - configReader: The reader to read configuration from.
        ///   - contactPointsProvider: Provides the initial `ContactPoints` of the Cassandra cluster, and is
        ///     invoked once per cluster creation. This can be a subset since each Cassandra instance is capable
        ///     of discovering its peers.
        public init(configReader: ConfigReader, contactPointsProvider: @escaping @Sendable (@escaping @Sendable (Result<ContactPoints, Swift.Error>) -> Void) -> Void) throws

        /// Creates a configuration that connects to a fixed list of contact points.
        ///
        /// The list is not validated: an empty list or a blank entry is not rejected, as with
        /// ``init(contactPointsProvider:port:protocolVersion:)``. Reading the contact points from a
        /// `ConfigReader` rejects both.
        ///
        /// - Parameters:
        ///   - contactPoints: The initial contact points of the Cassandra cluster.
        ///   - port: The port the cluster listens on.
        ///   - protocolVersion: The native protocol version used to talk to the cluster.
        public init(contactPoints: ContactPoints, port: Int32, protocolVersion: ProtocolVersion)

        /// Creates a configuration whose contact points are supplied by a callback, for example from service
        /// discovery.
        ///
        /// - Parameters:
        ///   - contactPointsProvider: Called when the client connects; passes the contact points, or an error
        ///     that fails the connection, to the callback it is given. See ``contactPointsProvider``.
        ///   - port: The port the cluster listens on.
        ///   - protocolVersion: The native protocol version used to talk to the cluster.
        public init(contactPointsProvider: @escaping @Sendable (@escaping @Sendable (Result<ContactPoints, Swift.Error>) -> Void) -> Void, port: Int32, protocolVersion: ProtocolVersion)

        /// Authenticates each connection. `nil` connects without authentication.
        ///
        /// Use ``CassandraClient/PasswordAuthenticator`` for username and password authentication, or a
        /// custom ``CassandraClient/Authenticator`` for other SASL mechanisms. The instance is shared across
        /// all connections and invoked concurrently; see ``CassandraClient/Authenticator``.
        public var authenticator: (any CassandraClient.Authenticator)?

        /// Timeout for establishing a connection, rounded up to whole milliseconds. `nil` leaves the
        /// driver's default of 5 seconds.
        public var connectTimeout: Duration?

        /// Interval between heartbeat messages on an idle connection, rounded up to whole seconds. `.zero`
        /// disables heartbeats. `nil` leaves the driver's default of 30 seconds.
        public var connectionHeartbeatInterval: Duration?

        /// Time without a heartbeat response after which a connection is closed, rounded up to whole
        /// seconds. `nil` leaves the driver's default of 60 seconds.
        public var connectionIdleTimeout: Duration?

        /// The default consistency level of a request. ``CassandraClient/Statement/Options/consistency``
        /// overrides it for a statement.
        ///
        /// `nil` leaves the driver's default, ``CassandraClient/Consistency/localOne``.
        public var consistency: CassandraClient.Consistency?

        /// Provides the initial `ContactPoints` of the Cassandra cluster.
        /// This can be a subset since each Cassandra instance is capable of discovering its peers.
        ///
        /// Invoked once when ``CassandraClient/run()`` connects. Connecting waits until the provider calls
        /// back.
        public var contactPointsProvider: @Sendable (@escaping @Sendable (Result<ContactPoints, Swift.Error>) -> Void) -> Void

        /// Number of connections kept open to each host by each I/O thread. `nil` leaves the driver's default
        /// of 1.
        public var coreConnectionsPerHost: UInt32?

        public var customMirror: Mirror { get }
        public var debugDescription: String { get }
        public var description: String { get }

        /// Whether to resolve each cluster host's hostname with a reverse DNS lookup. Default `false`.
        ///
        /// Required by ``TLS/CertificateVerification/fullVerification``, which matches the certificate
        /// against that hostname.
        public var hostnameResolution: Bool

        /// Whether to send the `NO_COMPACT` startup option, which puts `COMPACT STORAGE` tables into
        /// compatibility mode. Default `false`.
        public var isNoCompactEnabled: Bool

        /// Whether the driver retrieves and updates schema metadata. Default `true`.
        ///
        /// Encryption context inference reads primary key columns from this metadata, so turning it off
        /// breaks automatic encryption context resolution for prepared statements.
        public var isSchemaMetadataEnabled: Bool

        /// The keyspace the session connects to, used to resolve unqualified table names.
        ///
        /// `nil` connects without a keyspace, so every query must qualify its table names. Binding a
        /// ``CassandraClient/UDT`` parameter, and an encryption table name with no keyspace qualifier, then
        /// throw, because both resolve against this keyspace.
        public var keyspace: String?

        /// The load balancing strategy to use. `nil` leaves the driver's default, which is
        /// ``LoadBalancingStrategy/dataCenterAware(_:)`` with no local data center set.
        public var loadBalancingStrategy: LoadBalancingStrategy?

        /// Includes bound parameter values in request logs when `true`. Off by default — values are potential PII.
        public var logBoundValues: Bool

        /// Cadence of the metrics poller, which pushes the driver's snapshot to swift-metrics as gauges.
        /// Default 10 seconds. The poller runs inside `run()` whenever this is a positive duration and a
        /// swift-metrics backend has been bootstrapped. `nil`, `.zero` or a negative duration turns it off.
        public var metricsPollInterval: Duration?

        /// Optional session name attached as a `session` dimension on every emitted metric.
        /// Set this to disambiguate metrics when more than one session in a process publishes them,
        /// otherwise their identically-named gauges overwrite each other. `nil` attaches no dimension; an
        /// empty string attaches a `session` dimension with an empty value.
        public var metricsSessionName: String?

        /// Number of driver I/O threads. `nil` leaves the driver's default of 1.
        public var numIOThreads: UInt32?

        /// The port the cluster listens on.
        public var port: Int32

        /// Whether a statement prepared on one host is then prepared on every other available host. Default
        /// `true`.
        ///
        /// When `false`, the first execution on each other host fails as unprepared, and the driver
        /// prepares the statement and retries it, at the cost of an extra round trip.
        public var prepareOnAllHosts: Bool

        /// Whether the driver prepares its cached statements on a host that comes back up or joins the
        /// cluster. Default `true`.
        ///
        /// When `false`, the first execution of each statement on that host fails as unprepared, and the
        /// driver prepares the statement and retries it, at the cost of an extra round trip.
        public var prepareOnUpOrAddHost: Bool

        /// The native protocol version used to talk to the cluster.
        public var protocolVersion: ProtocolVersion

        /// Whether to shuffle the resolved contact points before connecting. Default `true`.
        public var randomizedContactPoints: Bool

        /// Default timeout for a request, rounded up to whole milliseconds. `nil` leaves the driver's
        /// default of 12 seconds. `.zero` disables the timeout. A statement or batch can override it.
        public var requestTimeout: Duration?

        /// Timeout for resolving a contact point's hostname, rounded up to whole milliseconds. `nil` leaves
        /// the driver's default.
        public var resolveTimeout: Duration?

        /// The default serial consistency level of a request, used by lightweight transactions (LWT).
        ///
        /// `nil` leaves the driver's default.
        public var serialConsistency: CassandraClient.SerialConsistency?

        /// Logs a successful query at `.debug` when its latency reaches this threshold. `nil` disables the
        /// check; `.zero`, or a negative duration, logs every success.
        public var slowQueryThreshold: Duration?

        /// The speculative execution policy. `nil` leaves the driver's default, which starts no speculative
        /// executions, the same as ``SpeculativeExecutionPolicy/disabled``.
        public var speculativeExecutionPolicy: SpeculativeExecutionPolicy?

        /// Whether to enable TCP keepalive on each connection. Default `false`.
        public var tcpKeepalive: Bool

        /// Delay before the first keepalive probe, rounded up to whole seconds. Used only when
        /// ``tcpKeepalive`` is `true`. Default `.zero`.
        public var tcpKeepaliveDelay: Duration

        /// Whether to disable Nagle's algorithm on each connection. Default `true`.
        public var tcpNodelay: Bool

        /// Whether and how connections to the cluster are encrypted. Default ``TransportSecurity/plaintext``.
        public var transportSecurity: TransportSecurity

        /// A struct representing the load balancing strategy.
        public struct LoadBalancingStrategy : Hashable, Sendable {
            /// Initializes a load balancing strategy from a `ConfigReader`.
            ///
            /// ## Configuration keys:
            /// - `strategy` (string, optional): The strategy to use, either "roundRobin" or "dataCenterAware". If
            ///   absent, the initializer returns `nil`.
            /// - `localDataCenter` (string, optional): Local data center name. Only supported by the "dataCenterAware" strategy.
            ///
            /// - Throws: If `strategy` is not one of the accepted values, or `localDataCenter` is set for the "roundRobin" strategy.
            public init?(configReader: ConfigReader) throws

            /// Returns a new data center aware load balancing strategy.
            public static func dataCenterAware(_ dataCenterAware: DataCenterAware = .init()) -> CassandraClient.Configuration.LoadBalancingStrategy

            /// Returns a new round robin load balancing strategy.
            public static func roundRobin(_ roundRobin: RoundRobin = .init()) -> CassandraClient.Configuration.LoadBalancingStrategy

            /// Settings for ``dataCenterAware(_:)``, which routes requests to hosts in the local data center.
            public struct DataCenterAware : Hashable, Sendable {
                /// Creates a new data center aware load balancing strategy.
                ///
                /// - Parameters:
                ///   - localDataCenter: The local data center. `nil` takes the data center of the first contact
                ///     point the driver connects to.
                public init(localDataCenter: String? = nil)

                /// The local data center, whose hosts are tried for each request. Hosts in other data
                /// centers are not used.
                ///
                /// `nil` takes the data center of the first contact point the driver connects to, so
                /// configure only contact points from the local data center.
                public var localDataCenter: String?
            }

            /// Settings for ``roundRobin(_:)``, which routes requests to every host in turn. It has none.
            public struct RoundRobin : Hashable, Sendable {
                /// Creates round robin settings.
                public init()
            }
        }

        /// The native protocol version used to talk to the cluster.
        public struct ProtocolVersion : CustomStringConvertible, Hashable, RawRepresentable, Sendable {
            /// Creates the version whose number is `rawValue`, or returns `nil` for a number outside 1 through 5.
            public init?(rawValue: Int32)

            public var description: String { get }

            /// The version number, such as `4`.
            public var rawValue: Int32 { get }

            /// Native protocol version 1.
            public static var v1: Self { get }

            /// Native protocol version 2.
            public static var v2: Self { get }

            /// Native protocol version 3.
            public static var v3: Self { get }

            /// Native protocol version 4.
            public static var v4: Self { get }

            /// Native protocol version 5.
            public static var v5: Self { get }
        }

        /// When the driver starts additional executions of an idempotent request that has not yet completed.
        public struct SpeculativeExecutionPolicy : CustomStringConvertible, Hashable, Sendable {
            /// Initializes a speculative execution policy from a `ConfigReader`.
            ///
            /// ## Configuration keys:
            /// - `policy` (string, optional): The policy to use, either "constant" or "disabled". If absent, the
            ///   initializer returns `nil`.
            /// - `delayMillis` (int): Delay before each speculative execution, in milliseconds. Required when
            ///   `policy` is "constant".
            /// - `maxExecutions` (int): Maximum number of speculative executions. Required when `policy` is
            ///   "constant". `0` permits no speculative executions.
            ///
            /// - Throws: If `policy` is not one of the accepted values or `delayMillis` / `maxExecutions` is negative or out of range, or a key required by "constant" is missing.
            public init?(configReader: ConfigReader) throws

            public var description: String { get }

            /// Starts no speculative executions.
            public static var disabled: Self { get }

            /// Starts up to `maxExecutions` additional executions, each `delay` after the previous one. The
            /// delay is rounded up to whole milliseconds.
            public static func constant(delay: Duration, maxExecutions: Int32) -> CassandraClient.Configuration.SpeculativeExecutionPolicy
        }

        /// TLS configuration for connections to the cluster.
        public struct TLS : CustomDebugStringConvertible, CustomReflectable, CustomStringConvertible, Sendable {
            /// Initializes TLS configuration from a `ConfigReader`.
            ///
            /// ## Configuration keys:
            /// - `enabled` (bool, optional, default: false): Whether TLS is enabled. If `false`, the initializer
            ///   returns `nil`.
            /// - `trustedCertificates` (string array, optional): PEM encoded certificates used to verify the peer. An
            ///   entry may hold several certificates.
            /// - `certificateVerification` (string, optional, default: "ipAddressVerification"): Verification performed
            ///   on the peer's certificate, one of "none", "noHostnameVerification", "ipAddressVerification" or
            ///   "fullVerification".
            /// - `certificate` (string, optional): PEM encoded client certificate chain, the client certificate first.
            ///   Set together with `privateKey`.
            /// - `privateKey` (string, optional, secret): PEM encoded client private key. It must not be encrypted.
            ///   Set together with `certificate`.
            ///
            /// - Throws: If `certificateVerification` is not one of the accepted values, a certificate or the private key
            ///   is not valid PEM, the private key is encrypted, `privateKeyPassword` is set, or only one of `certificate`
            ///   and `privateKey` is set.
            public init?(configReader: ConfigReader) throws

            /// Creates TLS settings with the certificates to trust.
            ///
            /// - Parameters:
            ///   - trustedCertificates: Certificates the peer's certificate chain is validated against. An empty
            ///     array fails every verification mode except ``CertificateVerification/none``.
            ///   - certificateVerification: Verification performed on the peer's certificate.
            ///   - clientCredentials: The certificate and private key the client presents. `nil` presents none.
            public init(trustedCertificates: [X509.Certificate], certificateVerification: CertificateVerification = .ipAddressVerification, clientCredentials: ClientCredentials? = nil)

            /// Verification performed on the peer's certificate. Default ``CertificateVerification/ipAddressVerification``.
            public var certificateVerification: CertificateVerification

            /// The certificate and private key the client presents to authenticate itself to the server. `nil`
            /// presents none.
            public var clientCredentials: ClientCredentials?

            public var customMirror: Mirror { get }
            public var debugDescription: String { get }
            public var description: String { get }

            /// Certificates the peer's certificate chain is validated against. The driver loads no system trust
            /// anchors, so `nil` or an empty array fails every verification mode except
            /// ``CertificateVerification/none``.
            ///
            /// Certificates must be strict DER encodings, as `X509.Certificate` requires; a certificate that only
            /// looser parsers accept cannot be loaded.
            public var trustedCertificates: [X509.Certificate]?

            /// Verification performed on the peer's certificate.
            ///
            /// The driver checks chain validity and peer identity independently, so the identity cases
            /// request both. ``noHostnameVerification`` accepts any certificate that chains to
            /// ``trustedCertificates`` whatever its subject, which does not protect against a
            /// network-position attacker holding another certificate from the same issuer;
            /// ``none`` checks nothing at all.
            ///
            /// Every case except ``none`` validates the chain against ``trustedCertificates``
            /// alone. The driver loads no system trust anchors, so leaving that property empty fails
            /// verification rather than falling back to the platform's certificate store.
            public struct CertificateVerification : Hashable, Sendable {
                /// Certificate is present and valid, and the peer's hostname matches a `dNSName` subject
                /// alternative name on the certificate, or its common name when the certificate carries
                /// no subject alternative names at all. Requires
                /// ``CassandraClient/Configuration/hostnameResolution`` to be `true`, because the driver
                /// reaches peers it discovers from the cluster by IP address and resolves their hostname
                /// only when that is enabled.
                ///
                /// That reverse lookup does not require a PTR record. An address without one resolves to
                /// its own numeric form, which then fails the subject match and is reported as a
                /// certificate mismatch rather than a missing PTR record.
                public static var fullVerification: Self { get }

                /// Certificate is present and valid, and the IP address the driver connected to matches
                /// an `iPAddress` subject alternative name on the certificate. That address is the
                /// resolved contact point for the node the driver reaches directly, and the
                /// `system.peers` `rpc_address` for each node discovered from the cluster, so a peer's
                /// certificate has to name its `rpc_address` even when that is not a configured contact
                /// point. Matching consumes no hostname, so
                /// ``CassandraClient/Configuration/hostnameResolution`` only adds a reverse lookup per
                /// connection here.
                public static var ipAddressVerification: Self { get }

                /// Certificate is present and valid. The peer's identity is not checked.
                public static var noHostnameVerification: Self { get }

                /// No verification is performed
                public static var none: Self { get }
            }

            /// A client certificate chain and the private key that goes with it.
            public struct ClientCredentials : CustomDebugStringConvertible, CustomReflectable, CustomStringConvertible, Sendable {
                /// Creates client credentials.
                ///
                /// - Parameters:
                ///   - certificateChain: The client certificate first, followed by its intermediates.
                ///   - privateKey: The private key for the first certificate.
                /// - Throws: ``CassandraClient/ConfigurationError`` if `certificateChain` is empty.
                public init(certificateChain: [X509.Certificate], privateKey: X509.Certificate.PrivateKey) throws

                /// The client certificate first, followed by the intermediates that lead to the issuer.
                public var certificateChain: [X509.Certificate] { get }

                public var customMirror: Mirror { get }
                public var debugDescription: String { get }
                public var description: String { get }

                /// The private key for the first certificate in ``certificateChain``.
                ///
                /// The key must not be encrypted: decrypt it before reading it into an `X509.Certificate.PrivateKey`.
                /// A key with no PEM form, such as a Secure Enclave key, fails when the client connects.
                public var privateKey: X509.Certificate.PrivateKey
            }
        }

        /// Whether connections to the cluster are encrypted, and the TLS settings if they are.
        public struct TransportSecurity : Sendable {
            /// Connects in plain text.
            public static var plaintext: Self { get }

            /// The TLS settings, or `nil` when connecting in plain text.
            public var tls: TLS? { get }

            /// Connects over TLS with the given settings.
            public static func tls(_ tls: TLS) -> CassandraClient.Configuration.TransportSecurity
        }
    }

    /// Username and password authentication, the mechanism Cassandra's `PasswordAuthenticator` accepts.
    ///
    /// Set an instance on ``Configuration/authenticator``. The client hands the credentials to the
    /// driver's built-in implementation rather than driving the handshake through this type's methods.
    public struct PasswordAuthenticator : Authenticator, CustomDebugStringConvertible, CustomReflectable, CustomStringConvertible, Sendable {
        /// Creates an authenticator that logs in as `username` with `password`.
        public init(username: String, password: String)

        public var customMirror: Mirror { get }
        public var debugDescription: String { get }
        public var description: String { get }

        /// The password for ``username``.
        public var password: String

        /// The username to authenticate as.
        public var username: String

        /// The SASL PLAIN response: an empty authorization identity, then the username and password, each
        /// preceded by a zero byte.
        public func initialResponse() throws -> [UInt8]?
    }
}

// Default implementations and extension members. A conforming type does not have to provide these.
extension CassandraClient.Authenticator {
    /// Default: a single-token mechanism (e.g. SASL PLAIN) sends nothing further after its initial response.
    public func evaluateChallenge(_ challenge: [UInt8]) throws -> [UInt8]?

    /// Default: nothing to do on success.
    public func onSuccess(_ token: [UInt8]) throws
}
````

### Statements and execution

#### Swift: Cassandra

````swift
extension CassandraClient {
    /// A batch of statements to execute in Cassandra.
    ///
    /// Not `Sendable`: a `Batch` must not be used concurrently, and `~Copyable` enforces single
    /// ownership so it cannot be reused after execution.
    public struct Batch : ~Copyable {
        /// Add a prepared statement with parameters to this batch.
        /// Handles encryption context resolution automatically when encryption is configured.
        public mutating func add(prepared: PreparedStatement, parameters: [Statement.Value], options: Statement.Options = .init()) throws

        /// Add a raw statement to this batch. Use this for non-prepared CQL statements only.
        /// For prepared statements, use ``add(prepared:parameters:options:)`` instead.
        public mutating func add(statement: Statement) throws

        /// Batch configuration options.
        public struct Configuration : Sendable {
            /// Creates a configuration with the given options.
            public init(type: Kind = .logged, consistency: CassandraClient.Consistency? = nil, serialConsistency: CassandraClient.SerialConsistency? = nil, timestamp: Foundation.Date? = nil, requestTimeout: Duration? = nil, isIdempotent: Bool = false, tracing: Bool = false, keyspace: String? = nil)

            /// The batch's consistency level. `nil` inherits ``CassandraClient/Configuration/consistency``.
            public var consistency: CassandraClient.Consistency?

            /// Whether every statement in the batch is safe to apply more than once. When `true`, the driver
            /// may retry the batch or execute it speculatively. Default `false`.
            public var isIdempotent: Bool

            /// The keyspace for the batch, which overrides the session's keyspace from protocol v5. `nil` uses the
            /// keyspace of the first statement in the batch that has one.
            public var keyspace: String?

            /// The batch's request timeout, rounded up to whole milliseconds. `nil` inherits
            /// ``CassandraClient/Configuration/requestTimeout``.
            public var requestTimeout: Duration?

            /// The batch's serial consistency level for conditional updates. `nil` inherits
            /// ``CassandraClient/Configuration/serialConsistency``.
            public var serialConsistency: CassandraClient.SerialConsistency?

            /// The batch's write timestamp, sent with microsecond precision. `nil` lets the driver's client-side
            /// timestamp generator assign one.
            public var timestamp: Foundation.Date?

            /// Whether the batch uses Cassandra's server-side query tracing, not distributed-tracing spans.
            /// Default `false`.
            public var tracing: Bool

            /// The batch kind. Defaults to `.logged`.
            public var type: Kind
        }

        /// The kind of a batch operation.
        public struct Kind : Hashable, Sendable {
            /// All statements must be counter updates.
            public static var counter: Self { get }

            /// All statements are applied atomically with a write to the batch log.
            public static var logged: Self { get }

            /// Statements are applied without atomicity guarantees.
            public static var unlogged: Self { get }
        }
    }

    /// Consistency levels
    public struct Consistency : CustomStringConvertible, Hashable, RawRepresentable, Sendable {
        /// Creates the level whose ``rawValue`` is `rawValue`, or returns `nil` if no level has that name.
        public init?(rawValue: String)

        /// Every replica must respond.
        public static var all: Self { get }

        /// Succeeds once any node, including a hinted handoff, has accepted the write. Valid for writes only.
        public static var any: Self { get }

        public var description: String { get }

        /// A quorum of replicas in each data center must respond.
        public static var eachQuorum: Self { get }

        /// One replica in the local data center must respond.
        public static var localOne: Self { get }

        /// A quorum of replicas in the local data center must respond.
        public static var localQuorum: Self { get }

        /// As ``serial``, confined to the local data center.
        public static var localSerial: Self { get }

        /// One replica must respond.
        public static var one: Self { get }

        /// A quorum of replicas across all data centers must respond.
        public static var quorum: Self { get }

        /// The level's name as written in Swift, such as `"localQuorum"`.
        public var rawValue: String { get }

        /// Linearizable consistency for reads, including any in-progress lightweight transaction commit.
        public static var serial: Self { get }

        /// Three replicas must respond.
        public static var three: Self { get }

        /// Two replicas must respond.
        public static var two: Self { get }
    }

    /// A server-side prepared statement that can be efficiently executed multiple times with different parameters.
    public struct PreparedStatement : Sendable {
        /// The number of bind parameters in this prepared statement.
        public var parameterCount: Int { get }

        /// Gets the column name for the parameter at the given index.
        ///
        /// - Parameter index: Zero-based parameter index.
        /// - Returns: The column name, or `nil` if the index is out of bounds.
        public func parameterName(at index: Int) -> String?
    }

    /// Serial consistency levels
    public struct SerialConsistency : CustomStringConvertible, Hashable, RawRepresentable, Sendable {
        /// Creates the level whose ``rawValue`` is `rawValue`, or returns `nil` if no level has that name.
        public init?(rawValue: String)

        public var description: String { get }

        /// As ``serial``, with the Paxos phase confined to the local data center.
        public static var localSerial: Self { get }

        /// The level's name as written in Swift, such as `"localSerial"`.
        public var rawValue: String { get }

        /// Consistency level for the serial (Paxos) phase of a conditional update.
        public static var serial: Self { get }
    }

    /// A prepared statement to run in a Cassandra database.
    ///
    /// Not `Sendable`: a `Statement` must not be used concurrently, or reused/mutated until a prior
    /// `execute` has completed (the driver reads it asynchronously while the request is in flight).
    /// A class because it owns the driver statement and frees it in `deinit`.
    public final class Statement : CustomStringConvertible {
        /// Create a new `Statement`.
        public convenience init(query: String, parameters: [Value] = [], options: Options = .init()) throws

        public var description: String { get }

        /// Sets the maximum number of rows the server returns per page for this statement.
        ///
        /// This bounds the `execute` variants that take a `Statement` and no `pageSize`, which
        /// otherwise return every row: the result becomes a single page, and pairing this with
        /// ``setPagingStateToken(_:)`` walks the rest by hand. The `execute` variants that do take a
        /// `pageSize` set it from that argument, overwriting whatever is set here. The `query`
        /// variants build their own statement, so this never reaches them.
        ///
        /// - Parameter pagingSize: Rows per page. Must be in `1...Int32.max`; a non-positive size
        ///   disables paging in the driver rather than limiting the page, and is rejected here.
        public func setPagingSize(_ pagingSize: Int) throws

        /// Sets the starting page of the returned paginated results.
        ///
        /// The paging state token can be obtained by
        /// ``CassandraClient/Rows/opaquePagingStateToken()``.
        public func setPagingStateToken(_ pagingStateToken: OpaquePagingStateToken) throws

        /// Per-statement execution options, applied on top of the session's ``CassandraClient/Configuration``.
        public struct Options : CustomStringConvertible, Sendable {
            /// Creates options with the given consistency, timeout and idempotence. Set the encryption options on
            /// the result.
            public init(consistency: CassandraClient.Consistency? = nil, requestTimeout: Duration? = nil, isIdempotent: Bool = false)

            /// Sets the statement's consistency level. `nil` inherits
            /// ``CassandraClient/Configuration/consistency``.
            public var consistency: CassandraClient.Consistency?

            public var description: String { get }

            /// Whether the statement is safe to run more than once. Default `false`.
            ///
            /// A statement not marked idempotent is treated as unsafe to replay, which holds the driver back
            /// from two recovery behaviors:
            ///
            /// - When a coordinator reports that it is overloaded, shutting down, or hit an internal
            ///   error, the driver hands the request to the next host in its query plan instead of
            ///   failing the call. Without this, a single node draining during a rolling restart
            ///   surfaces as an error even though the rest of the cluster can serve the request.
            /// - Speculative execution, configured by
            ///   ``CassandraClient/Configuration/speculativeExecutionPolicy``, has no effect at all
            ///   until a statement is marked safe to replay.
            ///
            /// - Important: Only mark a statement idempotent when running it twice leaves the same
            ///   result as running it once. Counter updates, lightweight transactions, and appends to
            ///   collections are not idempotent, and replaying one corrupts the value it touches.
            ///   Plain reads, and writes that set fixed values, are.
            ///
            /// - Note: This has no effect on a statement added to a ``CassandraClient/Batch``. The
            ///   driver decides whether to replay a batch from the batch's own setting, so use
            ///   ``CassandraClient/Batch/Configuration/isIdempotent`` for that.
            public var isIdempotent: Bool

            /// Sets the statement's request timeout, rounded up to whole milliseconds. `nil` inherits
            /// ``CassandraClient/Configuration/requestTimeout``.
            public var requestTimeout: Duration?
        }

        /// Value types
        public struct Value : CustomStringConvertible {
            public var description: String { get }

            /// A CQL null.
            public static var null: Value { get }

            /// A boolean.
            public static func bool(_ value: Bool) -> Value

            /// A byte array.
            public static func bytes(_ value: [UInt8]) -> Value

            /// A byte buffer, copied when the `Statement` is created; it need only stay valid until then.
            public static func bytesUnsafe(_ value: UnsafeBufferPointer<UInt8>) -> Value

            /// A point in time, bound as milliseconds since the Unix epoch.
            public static func date(_ value: Foundation.Date) -> Value

            /// A decimal number.
            public static func decimal(_ value: Foundation.Decimal) -> Value

            /// A list of `Decimal` values.
            public static func decimalArray(_ value: [Foundation.Decimal]) -> Value

            /// A 64-bit floating-point number.
            public static func double(_ value: Double) -> Value

            /// A list of `Double` values.
            public static func doubleArray(_ value: [Double]) -> Value

            /// A 32-bit floating-point number.
            public static func float32(_ value: Float32) -> Value

            /// A list of `Float32` values.
            public static func float32Array(_ value: [Float32]) -> Value

            /// A 16-bit signed integer.
            public static func int16(_ value: Int16) -> Value

            /// A list of `Int16` values.
            public static func int16Array(_ value: [Int16]) -> Value

            /// A map from `Int16` keys to `Bool` values.
            public static func int16BoolMap(_ value: [Int16 : Bool]) -> Value

            /// A map from `Int16` keys to `Double` values.
            public static func int16DoubleMap(_ value: [Int16 : Double]) -> Value

            /// A map from `Int16` keys to `Float32` values.
            public static func int16Float32Map(_ value: [Int16 : Float32]) -> Value

            /// A map from `Int16` keys to `Int16` values.
            public static func int16Int16Map(_ value: [Int16 : Int16]) -> Value

            /// A map from `Int16` keys to `Int32` values.
            public static func int16Int32Map(_ value: [Int16 : Int32]) -> Value

            /// A map from `Int16` keys to `Int64` values.
            public static func int16Int64Map(_ value: [Int16 : Int64]) -> Value

            /// A map from `Int16` keys to `Int8` values.
            public static func int16Int8Map(_ value: [Int16 : Int8]) -> Value

            /// A map from `Int16` keys to `String` values.
            public static func int16StringMap(_ value: [Int16 : String]) -> Value

            /// A map from `Int16` keys to `UUID` values.
            public static func int16UUIDMap(_ value: [Int16 : Foundation.UUID]) -> Value

            /// A 32-bit signed integer.
            public static func int32(_ value: Int32) -> Value

            /// A list of `Int32` values.
            public static func int32Array(_ value: [Int32]) -> Value

            /// A map from `Int32` keys to `Bool` values.
            public static func int32BoolMap(_ value: [Int32 : Bool]) -> Value

            /// A map from `Int32` keys to `Double` values.
            public static func int32DoubleMap(_ value: [Int32 : Double]) -> Value

            /// A map from `Int32` keys to `Float32` values.
            public static func int32Float32Map(_ value: [Int32 : Float32]) -> Value

            /// A map from `Int32` keys to `Int16` values.
            public static func int32Int16Map(_ value: [Int32 : Int16]) -> Value

            /// A map from `Int32` keys to `Int32` values.
            public static func int32Int32Map(_ value: [Int32 : Int32]) -> Value

            /// A map from `Int32` keys to `Int64` values.
            public static func int32Int64Map(_ value: [Int32 : Int64]) -> Value

            /// A map from `Int32` keys to `Int8` values.
            public static func int32Int8Map(_ value: [Int32 : Int8]) -> Value

            /// A map from `Int32` keys to `String` values.
            public static func int32StringMap(_ value: [Int32 : String]) -> Value

            /// A map from `Int32` keys to user-defined type values.
            /// Bound by the session from the session keyspace's schema metadata, not when the `Statement` is created.
            public static func int32UDTMap(_ value: [Int32 : UDT]) -> Value

            /// A map from `Int32` keys to `UUID` values.
            public static func int32UUIDMap(_ value: [Int32 : Foundation.UUID]) -> Value

            /// A 64-bit signed integer.
            public static func int64(_ value: Int64) -> Value

            /// A list of `Int64` values.
            public static func int64Array(_ value: [Int64]) -> Value

            /// A map from `Int64` keys to `Bool` values.
            public static func int64BoolMap(_ value: [Int64 : Bool]) -> Value

            /// A map from `Int64` keys to `Double` values.
            public static func int64DoubleMap(_ value: [Int64 : Double]) -> Value

            /// A map from `Int64` keys to `Float32` values.
            public static func int64Float32Map(_ value: [Int64 : Float32]) -> Value

            /// A map from `Int64` keys to `Int16` values.
            public static func int64Int16Map(_ value: [Int64 : Int16]) -> Value

            /// A map from `Int64` keys to `Int32` values.
            public static func int64Int32Map(_ value: [Int64 : Int32]) -> Value

            /// A map from `Int64` keys to `Int64` values.
            public static func int64Int64Map(_ value: [Int64 : Int64]) -> Value

            /// A map from `Int64` keys to `Int8` values.
            public static func int64Int8Map(_ value: [Int64 : Int8]) -> Value

            /// A map from `Int64` keys to `String` values.
            public static func int64StringMap(_ value: [Int64 : String]) -> Value

            /// A map from `Int64` keys to `UUID` values.
            public static func int64UUIDMap(_ value: [Int64 : Foundation.UUID]) -> Value

            /// An 8-bit signed integer.
            public static func int8(_ value: Int8) -> Value

            /// A list of `Int8` values.
            public static func int8Array(_ value: [Int8]) -> Value

            /// A map from `Int8` keys to `Bool` values.
            public static func int8BoolMap(_ value: [Int8 : Bool]) -> Value

            /// A map from `Int8` keys to `Double` values.
            public static func int8DoubleMap(_ value: [Int8 : Double]) -> Value

            /// A map from `Int8` keys to `Float32` values.
            public static func int8Float32Map(_ value: [Int8 : Float32]) -> Value

            /// A map from `Int8` keys to `Int16` values.
            public static func int8Int16Map(_ value: [Int8 : Int16]) -> Value

            /// A map from `Int8` keys to `Int32` values.
            public static func int8Int32Map(_ value: [Int8 : Int32]) -> Value

            /// A map from `Int8` keys to `Int64` values.
            public static func int8Int64Map(_ value: [Int8 : Int64]) -> Value

            /// A map from `Int8` keys to `Int8` values.
            public static func int8Int8Map(_ value: [Int8 : Int8]) -> Value

            /// A map from `Int8` keys to `String` values.
            public static func int8StringMap(_ value: [Int8 : String]) -> Value

            /// A map from `Int8` keys to `UUID` values.
            public static func int8UUIDMap(_ value: [Int8 : Foundation.UUID]) -> Value

            /// A `date`, bound as the driver's raw unsigned day count, in which 1970-01-01 is 2^31.
            public static func rawDate(daysSinceEpoch: UInt32) -> Value

            /// A `timestamp`, bound as raw milliseconds since the Unix epoch.
            public static func rawTimestamp(millisecondsSinceEpoch: Int64) -> Value

            /// A string.
            public static func string(_ value: String) -> Value

            /// A list of `String` values.
            public static func stringArray(_ value: [String]) -> Value

            /// A map from `String` keys to `Bool` values.
            public static func stringBoolMap(_ value: [String : Bool]) -> Value

            /// A map from `String` keys to `Double` values.
            public static func stringDoubleMap(_ value: [String : Double]) -> Value

            /// A map from `String` keys to `Float32` values.
            public static func stringFloat32Map(_ value: [String : Float32]) -> Value

            /// A map from `String` keys to `Int16` values.
            public static func stringInt16Map(_ value: [String : Int16]) -> Value

            /// A map from `String` keys to `Int32` values.
            public static func stringInt32Map(_ value: [String : Int32]) -> Value

            /// A map from `String` keys to `Int64` values.
            public static func stringInt64Map(_ value: [String : Int64]) -> Value

            /// A map from `String` keys to `Int8` values.
            public static func stringInt8Map(_ value: [String : Int8]) -> Value

            /// A map from `String` keys to `String` values.
            public static func stringStringMap(_ value: [String : String]) -> Value

            /// A map from `String` keys to user-defined type values.
            /// Bound by the session from the session keyspace's schema metadata, not when the `Statement` is created.
            public static func stringUDTMap(_ value: [String : UDT]) -> Value

            /// A map from `String` keys to `UUID` values.
            public static func stringUUIDMap(_ value: [String : Foundation.UUID]) -> Value

            /// A time-based (version 1) UUID.
            public static func timeuuid(_ value: TimeBasedUUID) -> Value

            /// A map from `TimeBasedUUID` keys to `Bool` values.
            public static func timeuuidBoolMap(_ value: [TimeBasedUUID : Bool]) -> Value

            /// A map from `TimeBasedUUID` keys to `Double` values.
            public static func timeuuidDoubleMap(_ value: [TimeBasedUUID : Double]) -> Value

            /// A map from `TimeBasedUUID` keys to `Float32` values.
            public static func timeuuidFloat32Map(_ value: [TimeBasedUUID : Float32]) -> Value

            /// A map from `TimeBasedUUID` keys to `Int16` values.
            public static func timeuuidInt16Map(_ value: [TimeBasedUUID : Int16]) -> Value

            /// A map from `TimeBasedUUID` keys to `Int32` values.
            public static func timeuuidInt32Map(_ value: [TimeBasedUUID : Int32]) -> Value

            /// A map from `TimeBasedUUID` keys to `Int64` values.
            public static func timeuuidInt64Map(_ value: [TimeBasedUUID : Int64]) -> Value

            /// A map from `TimeBasedUUID` keys to `Int8` values.
            public static func timeuuidInt8Map(_ value: [TimeBasedUUID : Int8]) -> Value

            /// A map from `TimeBasedUUID` keys to `String` values.
            public static func timeuuidStringMap(_ value: [TimeBasedUUID : String]) -> Value

            /// A map from `TimeBasedUUID` keys to `UUID` values.
            public static func timeuuidUUIDMap(_ value: [TimeBasedUUID : Foundation.UUID]) -> Value

            /// A user-defined type value.
            /// Bound by the session from the session keyspace's schema metadata, not when the `Statement` is created.
            public static func udt(_ value: UDT) -> Value

            /// A list of user-defined type values.
            /// Bound by the session from the session keyspace's schema metadata, not when the `Statement` is created.
            public static func udtArray(_ value: [UDT]) -> Value

            /// A UUID.
            public static func uuid(_ value: Foundation.UUID) -> Value

            /// A list of `UUID` values.
            public static func uuidArray(_ value: [Foundation.UUID]) -> Value

            /// A map from `UUID` keys to `Bool` values.
            public static func uuidBoolMap(_ value: [Foundation.UUID : Bool]) -> Value

            /// A map from `UUID` keys to `Double` values.
            public static func uuidDoubleMap(_ value: [Foundation.UUID : Double]) -> Value

            /// A map from `UUID` keys to `Float32` values.
            public static func uuidFloat32Map(_ value: [Foundation.UUID : Float32]) -> Value

            /// A map from `UUID` keys to `Int16` values.
            public static func uuidInt16Map(_ value: [Foundation.UUID : Int16]) -> Value

            /// A map from `UUID` keys to `Int32` values.
            public static func uuidInt32Map(_ value: [Foundation.UUID : Int32]) -> Value

            /// A map from `UUID` keys to `Int64` values.
            public static func uuidInt64Map(_ value: [Foundation.UUID : Int64]) -> Value

            /// A map from `UUID` keys to `Int8` values.
            public static func uuidInt8Map(_ value: [Foundation.UUID : Int8]) -> Value

            /// A map from `UUID` keys to `String` values.
            public static func uuidStringMap(_ value: [Foundation.UUID : String]) -> Value

            /// A map from `UUID` keys to user-defined type values.
            /// Bound by the session from the session keyspace's schema metadata, not when the `Statement` is created.
            public static func uuidUDTMap(_ value: [Foundation.UUID : UDT]) -> Value

            /// A map from `UUID` keys to `UUID` values.
            public static func uuidUUIDMap(_ value: [Foundation.UUID : Foundation.UUID]) -> Value
        }
    }
}
````

### Results and data model

#### Swift: Cassandra

````swift
/// Time-based UUID (version 1).
public struct TimeBasedUUID : CustomStringConvertible, Decodable, Encodable, Hashable, Sendable {
    /// Creates a new time-based UUID from the current time.
    public init()

    public var description: String { get }

    /// The UUID as a string in the hyphenated form of `Foundation.UUID.uuidString`.
    public var uuidString: String { get }
}

extension CassandraClient {
    /// A column in a resulting ``Row`` of a Cassandra query.
    ///
    /// Note that the value is only good as long as the iterator it came from hasn't been advanced.
    public struct Column {
        /// Get column value as `Bool`, or `nil` if the value is null or its CQL type is not `boolean`.
        public var bool: Bool? { get }

        /// Get the raw bytes of the column value, whatever its CQL type, or `nil` if the value is null.
        public var bytes: [UInt8]? { get }

        /// Get column value as `UInt32`, or `nil` if the value is null or its CQL type is not `date`.
        public var date: UInt32? { get }

        /// Get column value as `Foundation.Decimal`, or `nil` if the value is null, its CQL type is not `decimal`, or it
        /// does not fit in `Foundation.Decimal`.
        public var decimal: Foundation.Decimal? { get }

        /// Get column value as `[Foundation.Decimal]`, or `nil` if the value is null or not a collection. Elements that do
        /// not decode as `Foundation.Decimal` are skipped.
        public var decimalArray: [Foundation.Decimal]? { get }

        /// Get column value as `Double`, or `nil` if the value is null or its CQL type is not `double`.
        public var double: Double? { get }

        /// Get column value as `[Double]`, or `nil` if the value is null or not a collection. Elements that do not decode
        /// as `Double` are skipped.
        public var doubleArray: [Double]? { get }

        /// Get column value as `Float32`, or `nil` if the value is null or its CQL type is not `float`.
        public var float32: Float32? { get }

        /// Get column value as `[Float32]`, or `nil` if the value is null or not a collection. Elements that do not decode
        /// as `Float32` are skipped.
        public var float32Array: [Float32]? { get }

        /// Get column value as `Int16`, or `nil` if the value is null or its CQL type is not `smallint`.
        public var int16: Int16? { get }

        /// Get column value as `[Int16]`, or `nil` if the value is null or not a collection. Elements that do not decode as
        /// `Int16` are skipped.
        public var int16Array: [Int16]? { get }

        /// Get column value as `[Int16: Bool]`, or `nil` if the value is null, not a map, or has no entry whose key decodes
        /// as `Int16` and value as `Bool`. Entries that do not decode are skipped.
        public var int16BoolMap: [Int16 : Bool]? { get }

        /// Get column value as `[Int16: Double]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `Int16` and value as `Double`. Entries that do not decode are skipped.
        public var int16DoubleMap: [Int16 : Double]? { get }

        /// Get column value as `[Int16: Float32]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `Int16` and value as `Float32`. Entries that do not decode are skipped.
        public var int16Float32Map: [Int16 : Float32]? { get }

        /// Get column value as `[Int16: Int16]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `Int16` and value as `Int16`. Entries that do not decode are skipped.
        public var int16Int16Map: [Int16 : Int16]? { get }

        /// Get column value as `[Int16: Int32]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `Int16` and value as `Int32`. Entries that do not decode are skipped.
        public var int16Int32Map: [Int16 : Int32]? { get }

        /// Get column value as `[Int16: Int64]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `Int16` and value as `Int64`. Entries that do not decode are skipped.
        public var int16Int64Map: [Int16 : Int64]? { get }

        /// Get column value as `[Int16: Int8]`, or `nil` if the value is null, not a map, or has no entry whose key decodes
        /// as `Int16` and value as `Int8`. Entries that do not decode are skipped.
        public var int16Int8Map: [Int16 : Int8]? { get }

        /// Get column value as `[Int16: String]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `Int16` and value as `String`. Entries that do not decode are skipped.
        public var int16StringMap: [Int16 : String]? { get }

        /// Get column value as `[Int16: Foundation.UUID]`, or `nil` if the value is null, not a map, or has no entry whose
        /// key decodes as `Int16` and value as `Foundation.UUID`. Entries that do not decode are skipped.
        public var int16UUIDMap: [Int16 : Foundation.UUID]? { get }

        /// Get column value as `Int32`, or `nil` if the value is null or its CQL type is not `int`.
        public var int32: Int32? { get }

        /// Get column value as `[Int32]`, or `nil` if the value is null or not a collection. Elements that do not decode as
        /// `Int32` are skipped.
        public var int32Array: [Int32]? { get }

        /// Get column value as `[Int32: Bool]`, or `nil` if the value is null, not a map, or has no entry whose key decodes
        /// as `Int32` and value as `Bool`. Entries that do not decode are skipped.
        public var int32BoolMap: [Int32 : Bool]? { get }

        /// Get column value as `[Int32: Double]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `Int32` and value as `Double`. Entries that do not decode are skipped.
        public var int32DoubleMap: [Int32 : Double]? { get }

        /// Get column value as `[Int32: Float32]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `Int32` and value as `Float32`. Entries that do not decode are skipped.
        public var int32Float32Map: [Int32 : Float32]? { get }

        /// Get column value as `[Int32: Int16]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `Int32` and value as `Int16`. Entries that do not decode are skipped.
        public var int32Int16Map: [Int32 : Int16]? { get }

        /// Get column value as `[Int32: Int32]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `Int32` and value as `Int32`. Entries that do not decode are skipped.
        public var int32Int32Map: [Int32 : Int32]? { get }

        /// Get column value as `[Int32: Int64]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `Int32` and value as `Int64`. Entries that do not decode are skipped.
        public var int32Int64Map: [Int32 : Int64]? { get }

        /// Get column value as `[Int32: Int8]`, or `nil` if the value is null, not a map, or has no entry whose key decodes
        /// as `Int32` and value as `Int8`. Entries that do not decode are skipped.
        public var int32Int8Map: [Int32 : Int8]? { get }

        /// Get column value as `[Int32: String]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `Int32` and value as `String`. Entries that do not decode are skipped.
        public var int32StringMap: [Int32 : String]? { get }

        /// Get a `map<int, udt>` column, or `nil` under the conditions of ``CassandraClient/Column/udtMap(keyType:)``.
        public var int32UDTMap: [Int32 : CassandraClient.Column]? { get }

        /// Get column value as `[Int32: Foundation.UUID]`, or `nil` if the value is null, not a map, or has no entry whose
        /// key decodes as `Int32` and value as `Foundation.UUID`. Entries that do not decode are skipped.
        public var int32UUIDMap: [Int32 : Foundation.UUID]? { get }

        /// Get column value as `Int64`, or `nil` if the value is null or its CQL type is not `bigint`, `counter`,
        /// `timestamp` or `time`.
        public var int64: Int64? { get }

        /// Get column value as `[Int64]`, or `nil` if the value is null or not a collection. Elements that do not decode as
        /// `Int64` are skipped.
        public var int64Array: [Int64]? { get }

        /// Get column value as `[Int64: Bool]`, or `nil` if the value is null, not a map, or has no entry whose key decodes
        /// as `Int64` and value as `Bool`. Entries that do not decode are skipped.
        public var int64BoolMap: [Int64 : Bool]? { get }

        /// Get column value as `[Int64: Double]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `Int64` and value as `Double`. Entries that do not decode are skipped.
        public var int64DoubleMap: [Int64 : Double]? { get }

        /// Get column value as `[Int64: Float32]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `Int64` and value as `Float32`. Entries that do not decode are skipped.
        public var int64Float32Map: [Int64 : Float32]? { get }

        /// Get column value as `[Int64: Int16]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `Int64` and value as `Int16`. Entries that do not decode are skipped.
        public var int64Int16Map: [Int64 : Int16]? { get }

        /// Get column value as `[Int64: Int32]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `Int64` and value as `Int32`. Entries that do not decode are skipped.
        public var int64Int32Map: [Int64 : Int32]? { get }

        /// Get column value as `[Int64: Int64]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `Int64` and value as `Int64`. Entries that do not decode are skipped.
        public var int64Int64Map: [Int64 : Int64]? { get }

        /// Get column value as `[Int64: Int8]`, or `nil` if the value is null, not a map, or has no entry whose key decodes
        /// as `Int64` and value as `Int8`. Entries that do not decode are skipped.
        public var int64Int8Map: [Int64 : Int8]? { get }

        /// Get column value as `[Int64: String]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `Int64` and value as `String`. Entries that do not decode are skipped.
        public var int64StringMap: [Int64 : String]? { get }

        /// Get column value as `[Int64: Foundation.UUID]`, or `nil` if the value is null, not a map, or has no entry whose
        /// key decodes as `Int64` and value as `Foundation.UUID`. Entries that do not decode are skipped.
        public var int64UUIDMap: [Int64 : Foundation.UUID]? { get }

        /// Get column value as `Int8`, or `nil` if the value is null or its CQL type is not `tinyint`.
        public var int8: Int8? { get }

        /// Get column value as `[Int8]`, or `nil` if the value is null or not a collection. Elements that do not decode as
        /// `Int8` are skipped.
        public var int8Array: [Int8]? { get }

        /// Get column value as `[Int8: Bool]`, or `nil` if the value is null, not a map, or has no entry whose key decodes
        /// as `Int8` and value as `Bool`. Entries that do not decode are skipped.
        public var int8BoolMap: [Int8 : Bool]? { get }

        /// Get column value as `[Int8: Double]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `Int8` and value as `Double`. Entries that do not decode are skipped.
        public var int8DoubleMap: [Int8 : Double]? { get }

        /// Get column value as `[Int8: Float32]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `Int8` and value as `Float32`. Entries that do not decode are skipped.
        public var int8Float32Map: [Int8 : Float32]? { get }

        /// Get column value as `[Int8: Int16]`, or `nil` if the value is null, not a map, or has no entry whose key decodes
        /// as `Int8` and value as `Int16`. Entries that do not decode are skipped.
        public var int8Int16Map: [Int8 : Int16]? { get }

        /// Get column value as `[Int8: Int32]`, or `nil` if the value is null, not a map, or has no entry whose key decodes
        /// as `Int8` and value as `Int32`. Entries that do not decode are skipped.
        public var int8Int32Map: [Int8 : Int32]? { get }

        /// Get column value as `[Int8: Int64]`, or `nil` if the value is null, not a map, or has no entry whose key decodes
        /// as `Int8` and value as `Int64`. Entries that do not decode are skipped.
        public var int8Int64Map: [Int8 : Int64]? { get }

        /// Get column value as `[Int8: Int8]`, or `nil` if the value is null, not a map, or has no entry whose key decodes
        /// as `Int8` and value as `Int8`. Entries that do not decode are skipped.
        public var int8Int8Map: [Int8 : Int8]? { get }

        /// Get column value as `[Int8: String]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `Int8` and value as `String`. Entries that do not decode are skipped.
        public var int8StringMap: [Int8 : String]? { get }

        /// Get column value as `[Int8: Foundation.UUID]`, or `nil` if the value is null, not a map, or has no entry whose
        /// key decodes as `Int8` and value as `Foundation.UUID`. Entries that do not decode are skipped.
        public var int8UUIDMap: [Int8 : Foundation.UUID]? { get }

        /// Get column value as `String`, or `nil` if the value is null, its CQL type is not `ascii`, `text` or `varchar`,
        /// or its bytes are not valid UTF-8.
        public var string: String? { get }

        /// Get column value as `[String]`, or `nil` if the value is null or not a collection. Elements that do not decode
        /// as `String` are skipped.
        public var stringArray: [String]? { get }

        /// Get column value as `[String: Bool]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `String` and value as `Bool`. Entries that do not decode are skipped.
        public var stringBoolMap: [String : Bool]? { get }

        /// Get column value as `[String: Double]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `String` and value as `Double`. Entries that do not decode are skipped.
        public var stringDoubleMap: [String : Double]? { get }

        /// Get column value as `[String: Float32]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `String` and value as `Float32`. Entries that do not decode are skipped.
        public var stringFloat32Map: [String : Float32]? { get }

        /// Get column value as `[String: Int16]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `String` and value as `Int16`. Entries that do not decode are skipped.
        public var stringInt16Map: [String : Int16]? { get }

        /// Get column value as `[String: Int32]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `String` and value as `Int32`. Entries that do not decode are skipped.
        public var stringInt32Map: [String : Int32]? { get }

        /// Get column value as `[String: Int64]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `String` and value as `Int64`. Entries that do not decode are skipped.
        public var stringInt64Map: [String : Int64]? { get }

        /// Get column value as `[String: Int8]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `String` and value as `Int8`. Entries that do not decode are skipped.
        public var stringInt8Map: [String : Int8]? { get }

        /// Get column value as `[String: String]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `String` and value as `String`. Entries that do not decode are skipped.
        public var stringStringMap: [String : String]? { get }

        /// Get a `map<text, udt>` column, or `nil` under the conditions of ``CassandraClient/Column/udtMap(keyType:)``.
        public var stringUDTMap: [String : CassandraClient.Column]? { get }

        /// Get column value as `[String: Foundation.UUID]`, or `nil` if the value is null, not a map, or has no entry whose
        /// key decodes as `String` and value as `Foundation.UUID`. Entries that do not decode are skipped.
        public var stringUUIDMap: [String : Foundation.UUID]? { get }

        /// Get column value as `Int64`, or `nil` if the value is null or its CQL type is not `bigint`, `counter`,
        /// `timestamp` or `time`.
        public var timestamp: Int64? { get }

        /// Get column value as ``TimeBasedUUID``, or `nil` if the value is null or its CQL type is not `uuid` or
        /// `timeuuid`.
        public var timeuuid: TimeBasedUUID? { get }

        /// Get column value as `[TimeBasedUUID: Bool]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `TimeBasedUUID` and value as `Bool`. Entries that do not decode are skipped.
        public var timeuuidBoolMap: [TimeBasedUUID : Bool]? { get }

        /// Get column value as `[TimeBasedUUID: Double]`, or `nil` if the value is null, not a map, or has no entry whose
        /// key decodes as `TimeBasedUUID` and value as `Double`. Entries that do not decode are skipped.
        public var timeuuidDoubleMap: [TimeBasedUUID : Double]? { get }

        /// Get column value as `[TimeBasedUUID: Float32]`, or `nil` if the value is null, not a map, or has no entry whose
        /// key decodes as `TimeBasedUUID` and value as `Float32`. Entries that do not decode are skipped.
        public var timeuuidFloat32Map: [TimeBasedUUID : Float32]? { get }

        /// Get column value as `[TimeBasedUUID: Int16]`, or `nil` if the value is null, not a map, or has no entry whose
        /// key decodes as `TimeBasedUUID` and value as `Int16`. Entries that do not decode are skipped.
        public var timeuuidInt16Map: [TimeBasedUUID : Int16]? { get }

        /// Get column value as `[TimeBasedUUID: Int32]`, or `nil` if the value is null, not a map, or has no entry whose
        /// key decodes as `TimeBasedUUID` and value as `Int32`. Entries that do not decode are skipped.
        public var timeuuidInt32Map: [TimeBasedUUID : Int32]? { get }

        /// Get column value as `[TimeBasedUUID: Int64]`, or `nil` if the value is null, not a map, or has no entry whose
        /// key decodes as `TimeBasedUUID` and value as `Int64`. Entries that do not decode are skipped.
        public var timeuuidInt64Map: [TimeBasedUUID : Int64]? { get }

        /// Get column value as `[TimeBasedUUID: Int8]`, or `nil` if the value is null, not a map, or has no entry whose key
        /// decodes as `TimeBasedUUID` and value as `Int8`. Entries that do not decode are skipped.
        public var timeuuidInt8Map: [TimeBasedUUID : Int8]? { get }

        /// Get column value as `[TimeBasedUUID: String]`, or `nil` if the value is null, not a map, or has no entry whose
        /// key decodes as `TimeBasedUUID` and value as `String`. Entries that do not decode are skipped.
        public var timeuuidStringMap: [TimeBasedUUID : String]? { get }

        /// Get column value as `[TimeBasedUUID: Foundation.UUID]`, or `nil` if the value is null, not a map, or has no
        /// entry whose key decodes as `TimeBasedUUID` and value as `Foundation.UUID`. Entries that do not decode are
        /// skipped.
        public var timeuuidUUIDMap: [TimeBasedUUID : Foundation.UUID]? { get }

        /// Get a `list<udt>` / `set<udt>` column as an array of UDT ``CassandraClient/Column`` elements.
        ///
        /// Returns `nil` if the value is null, and an empty array if the value is not a collection.
        public var udtArray: [CassandraClient.Column]? { get }

        /// Get column value as `UInt32`, or `nil` if the value is null or its CQL type is not `date`.
        public var uint32: UInt32? { get }

        /// Get column value as `Foundation.UUID`, or `nil` if the value is null or its CQL type is not `uuid` or
        /// `timeuuid`.
        public var uuid: Foundation.UUID? { get }

        /// Get column value as `[Foundation.UUID]`, or `nil` if the value is null or not a collection. Elements that do not
        /// decode as `Foundation.UUID` are skipped.
        public var uuidArray: [Foundation.UUID]? { get }

        /// Get column value as `[Foundation.UUID: Bool]`, or `nil` if the value is null, not a map, or has no entry whose
        /// key decodes as `Foundation.UUID` and value as `Bool`. Entries that do not decode are skipped.
        public var uuidBoolMap: [Foundation.UUID : Bool]? { get }

        /// Get column value as `[Foundation.UUID: Double]`, or `nil` if the value is null, not a map, or has no entry whose
        /// key decodes as `Foundation.UUID` and value as `Double`. Entries that do not decode are skipped.
        public var uuidDoubleMap: [Foundation.UUID : Double]? { get }

        /// Get column value as `[Foundation.UUID: Float32]`, or `nil` if the value is null, not a map, or has no entry
        /// whose key decodes as `Foundation.UUID` and value as `Float32`. Entries that do not decode are skipped.
        public var uuidFloat32Map: [Foundation.UUID : Float32]? { get }

        /// Get column value as `[Foundation.UUID: Int16]`, or `nil` if the value is null, not a map, or has no entry whose
        /// key decodes as `Foundation.UUID` and value as `Int16`. Entries that do not decode are skipped.
        public var uuidInt16Map: [Foundation.UUID : Int16]? { get }

        /// Get column value as `[Foundation.UUID: Int32]`, or `nil` if the value is null, not a map, or has no entry whose
        /// key decodes as `Foundation.UUID` and value as `Int32`. Entries that do not decode are skipped.
        public var uuidInt32Map: [Foundation.UUID : Int32]? { get }

        /// Get column value as `[Foundation.UUID: Int64]`, or `nil` if the value is null, not a map, or has no entry whose
        /// key decodes as `Foundation.UUID` and value as `Int64`. Entries that do not decode are skipped.
        public var uuidInt64Map: [Foundation.UUID : Int64]? { get }

        /// Get column value as `[Foundation.UUID: Int8]`, or `nil` if the value is null, not a map, or has no entry whose
        /// key decodes as `Foundation.UUID` and value as `Int8`. Entries that do not decode are skipped.
        public var uuidInt8Map: [Foundation.UUID : Int8]? { get }

        /// Get column value as `[Foundation.UUID: String]`, or `nil` if the value is null, not a map, or has no entry whose
        /// key decodes as `Foundation.UUID` and value as `String`. Entries that do not decode are skipped.
        public var uuidStringMap: [Foundation.UUID : String]? { get }

        /// Get a `map<uuid, udt>` column, or `nil` under the conditions of ``CassandraClient/Column/udtMap(keyType:)``.
        public var uuidUDTMap: [Foundation.UUID : CassandraClient.Column]? { get }

        /// Get column value as `[Foundation.UUID: Foundation.UUID]`, or `nil` if the value is null, not a map, or has no
        /// entry whose key decodes as `Foundation.UUID` and value as `Foundation.UUID`. Entries that do not decode are
        /// skipped.
        public var uuidUUIDMap: [Foundation.UUID : Foundation.UUID]? { get }

        /// Access a field of a UDT column by name, as a ``CassandraClient/Column``.
        ///
        /// Returns `nil` if the column is null, not a UDT, or has no field with that name.
        /// The returned column exposes the usual scalar getters, e.g. `column.field("a")?.string`.
        public func field(_ name: String) -> CassandraClient.Column?

        /// Whether the column value is null.
        public func isNull() -> Bool

        /// Get a `map<K, udt>` column as a dictionary of keys to UDT ``CassandraClient/Column`` values.
        ///
        /// `K` must be `String`, `Int32` or `Foundation.UUID`. Returns `nil` if the value is null, not a map, or has no
        /// entry whose key decodes as `K`. Entries whose key does not decode are skipped.
        public func udtMap<K>(keyType _: K.Type) -> [K : CassandraClient.Column]? where K : Hashable

        /// Get column value as buffer pointer and pass it to the given closure.
        ///
        /// The closure receives the raw bytes of the value, whatever its CQL type, or `nil` if the value is null.
        public func withUnsafeBuffer<R>(closure: (UnsafeBufferPointer<UInt8>?) throws -> R) rethrows -> R
    }

    /// A reusable page token that can be used by `Statement` to resume querying
    /// at a specific position. Two tokens can be compared for equality.
    ///
    /// - Important: This type has no public initializer and provides no API for reading its
    ///   bytes, so a token can only be vended by ``CassandraClient/Rows/opaquePagingStateToken()``
    ///   and cannot be serialized through this library. Adding a public initializer or a public
    ///   bytes accessor would let a caller move a paging state across a trust boundary.
    public struct OpaquePagingStateToken : Hashable, Sendable {}

    /// Resulting row(s) of a Cassandra query. Data are paginated.
    ///
    /// A class because it holds mutable paging state, behind a `Mutex`.
    public final class PaginatedRows : AsyncSequence, Sendable {
        public typealias Element = CassandraClient.Row

        /// If `true`, calling ``nextPage()`` will return a new set of ``CassandraClient/Rows``.
        /// Otherwise it will throw ``CassandraClient/Error/rowsExhausted`` error.
        public var hasMorePages: Bool { get }

        /// Iterates through all rows in all pages and invokes the given closure on each.
        @available(*, deprecated, message: "Use AsyncSequence APIs instead.")
        public func forEach(_ body: @escaping (Row) throws -> Void) async throws

        /// Make async iterator for the ``PaginatedRows``.
        ///
        /// - Warning:
        ///   This can be called only once for each ``PaginatedRows``,
        ///   Otherwise it will throw ``CassandraClient/Error/rowsExhausted`` error.
        public func makeAsyncIterator() -> AsyncIterator

        /// Iterates through all rows in all pages and applies `transform` on each.
        @available(*, deprecated, message: "Use AsyncSequence APIs instead.")
        public func map<T>(_ transform: @escaping (Row) throws -> T) async throws -> [T]

        /// Fetches next page of rows or throw ``CassandraClient/Error/rowsExhausted`` error if there are no more pages.
        public func nextPage() async throws -> Rows

        public struct AsyncIterator : AsyncIteratorProtocol {
            public mutating func next() async throws -> CassandraClient.Row?
        }
    }

    /// A resulting row of a Cassandra query.
    public struct Row {
        /// Get column value as `Bool`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/bool`` is `nil`.
        public func column(_ index: Int) -> Bool?

        /// Access column with the given `index`.
        public func column(_ index: Int) -> Column?

        /// Get column value as `Double`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/double`` is `nil`.
        public func column(_ index: Int) -> Double?

        /// Get column value as `Float32`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/float32`` is `nil`.
        public func column(_ index: Int) -> Float32?

        /// Get column value as `Foundation.Decimal`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/decimal`` is `nil`.
        public func column(_ index: Int) -> Foundation.Decimal?

        /// Get column value as `Foundation.UUID`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/uuid`` is `nil`.
        public func column(_ index: Int) -> Foundation.UUID?

        /// Get column value as `Int16`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int16`` is `nil`.
        public func column(_ index: Int) -> Int16?

        /// Get column value as `Int32`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int32`` is `nil`.
        public func column(_ index: Int) -> Int32?

        /// Get column value as `Int64`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int64`` is `nil`.
        public func column(_ index: Int) -> Int64?

        /// Get column value as `Int8`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int8`` is `nil`.
        public func column(_ index: Int) -> Int8?

        /// Get column value as `String`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/string`` is `nil`.
        public func column(_ index: Int) -> String?

        /// Get column value as ``TimeBasedUUID``, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/timeuuid`` is `nil`.
        public func column(_ index: Int) -> TimeBasedUUID?

        /// Get column value as `UInt32`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/uint32`` is `nil`.
        public func column(_ index: Int) -> UInt32?

        /// Get column value as `[Double]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/doubleArray`` is `nil`.
        public func column(_ index: Int) -> [Double]?

        /// Get column value as `[Float32]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/float32Array`` is `nil`.
        public func column(_ index: Int) -> [Float32]?

        /// Get column value as `[Foundation.Decimal]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/decimalArray`` is `nil`.
        public func column(_ index: Int) -> [Foundation.Decimal]?

        /// Get column value as `[Foundation.UUID: Bool]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/uuidBoolMap`` is `nil`.
        public func column(_ index: Int) -> [Foundation.UUID : Bool]?

        /// Get column value as `[Foundation.UUID: Double]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/uuidDoubleMap`` is `nil`.
        public func column(_ index: Int) -> [Foundation.UUID : Double]?

        /// Get column value as `[Foundation.UUID: Float32]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/uuidFloat32Map`` is `nil`.
        public func column(_ index: Int) -> [Foundation.UUID : Float32]?

        /// Get column value as `[Foundation.UUID: Foundation.UUID]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/uuidUUIDMap`` is `nil`.
        public func column(_ index: Int) -> [Foundation.UUID : Foundation.UUID]?

        /// Get column value as `[Foundation.UUID: Int16]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/uuidInt16Map`` is `nil`.
        public func column(_ index: Int) -> [Foundation.UUID : Int16]?

        /// Get column value as `[Foundation.UUID: Int32]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/uuidInt32Map`` is `nil`.
        public func column(_ index: Int) -> [Foundation.UUID : Int32]?

        /// Get column value as `[Foundation.UUID: Int64]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/uuidInt64Map`` is `nil`.
        public func column(_ index: Int) -> [Foundation.UUID : Int64]?

        /// Get column value as `[Foundation.UUID: Int8]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/uuidInt8Map`` is `nil`.
        public func column(_ index: Int) -> [Foundation.UUID : Int8]?

        /// Get column value as `[Foundation.UUID: String]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/uuidStringMap`` is `nil`.
        public func column(_ index: Int) -> [Foundation.UUID : String]?

        /// Get column value as `[Foundation.UUID]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/uuidArray`` is `nil`.
        public func column(_ index: Int) -> [Foundation.UUID]?

        /// Get column value as `[Int16: Bool]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int16BoolMap`` is `nil`.
        public func column(_ index: Int) -> [Int16 : Bool]?

        /// Get column value as `[Int16: Double]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int16DoubleMap`` is `nil`.
        public func column(_ index: Int) -> [Int16 : Double]?

        /// Get column value as `[Int16: Float32]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int16Float32Map`` is `nil`.
        public func column(_ index: Int) -> [Int16 : Float32]?

        /// Get column value as `[Int16: Foundation.UUID]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int16UUIDMap`` is `nil`.
        public func column(_ index: Int) -> [Int16 : Foundation.UUID]?

        /// Get column value as `[Int16: Int16]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int16Int16Map`` is `nil`.
        public func column(_ index: Int) -> [Int16 : Int16]?

        /// Get column value as `[Int16: Int32]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int16Int32Map`` is `nil`.
        public func column(_ index: Int) -> [Int16 : Int32]?

        /// Get column value as `[Int16: Int64]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int16Int64Map`` is `nil`.
        public func column(_ index: Int) -> [Int16 : Int64]?

        /// Get column value as `[Int16: Int8]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int16Int8Map`` is `nil`.
        public func column(_ index: Int) -> [Int16 : Int8]?

        /// Get column value as `[Int16: String]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int16StringMap`` is `nil`.
        public func column(_ index: Int) -> [Int16 : String]?

        /// Get column value as `[Int16]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int16Array`` is `nil`.
        public func column(_ index: Int) -> [Int16]?

        /// Get column value as `[Int32: Bool]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int32BoolMap`` is `nil`.
        public func column(_ index: Int) -> [Int32 : Bool]?

        /// Get column value as `[Int32: Double]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int32DoubleMap`` is `nil`.
        public func column(_ index: Int) -> [Int32 : Double]?

        /// Get column value as `[Int32: Float32]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int32Float32Map`` is `nil`.
        public func column(_ index: Int) -> [Int32 : Float32]?

        /// Get column value as `[Int32: Foundation.UUID]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int32UUIDMap`` is `nil`.
        public func column(_ index: Int) -> [Int32 : Foundation.UUID]?

        /// Get column value as `[Int32: Int16]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int32Int16Map`` is `nil`.
        public func column(_ index: Int) -> [Int32 : Int16]?

        /// Get column value as `[Int32: Int32]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int32Int32Map`` is `nil`.
        public func column(_ index: Int) -> [Int32 : Int32]?

        /// Get column value as `[Int32: Int64]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int32Int64Map`` is `nil`.
        public func column(_ index: Int) -> [Int32 : Int64]?

        /// Get column value as `[Int32: Int8]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int32Int8Map`` is `nil`.
        public func column(_ index: Int) -> [Int32 : Int8]?

        /// Get column value as `[Int32: String]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int32StringMap`` is `nil`.
        public func column(_ index: Int) -> [Int32 : String]?

        /// Get column value as `[Int32]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int32Array`` is `nil`.
        public func column(_ index: Int) -> [Int32]?

        /// Get column value as `[Int64: Bool]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int64BoolMap`` is `nil`.
        public func column(_ index: Int) -> [Int64 : Bool]?

        /// Get column value as `[Int64: Double]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int64DoubleMap`` is `nil`.
        public func column(_ index: Int) -> [Int64 : Double]?

        /// Get column value as `[Int64: Float32]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int64Float32Map`` is `nil`.
        public func column(_ index: Int) -> [Int64 : Float32]?

        /// Get column value as `[Int64: Foundation.UUID]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int64UUIDMap`` is `nil`.
        public func column(_ index: Int) -> [Int64 : Foundation.UUID]?

        /// Get column value as `[Int64: Int16]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int64Int16Map`` is `nil`.
        public func column(_ index: Int) -> [Int64 : Int16]?

        /// Get column value as `[Int64: Int32]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int64Int32Map`` is `nil`.
        public func column(_ index: Int) -> [Int64 : Int32]?

        /// Get column value as `[Int64: Int64]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int64Int64Map`` is `nil`.
        public func column(_ index: Int) -> [Int64 : Int64]?

        /// Get column value as `[Int64: Int8]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int64Int8Map`` is `nil`.
        public func column(_ index: Int) -> [Int64 : Int8]?

        /// Get column value as `[Int64: String]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int64StringMap`` is `nil`.
        public func column(_ index: Int) -> [Int64 : String]?

        /// Get column value as `[Int64]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int64Array`` is `nil`.
        public func column(_ index: Int) -> [Int64]?

        /// Get column value as `[Int8: Bool]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int8BoolMap`` is `nil`.
        public func column(_ index: Int) -> [Int8 : Bool]?

        /// Get column value as `[Int8: Double]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int8DoubleMap`` is `nil`.
        public func column(_ index: Int) -> [Int8 : Double]?

        /// Get column value as `[Int8: Float32]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int8Float32Map`` is `nil`.
        public func column(_ index: Int) -> [Int8 : Float32]?

        /// Get column value as `[Int8: Foundation.UUID]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int8UUIDMap`` is `nil`.
        public func column(_ index: Int) -> [Int8 : Foundation.UUID]?

        /// Get column value as `[Int8: Int16]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int8Int16Map`` is `nil`.
        public func column(_ index: Int) -> [Int8 : Int16]?

        /// Get column value as `[Int8: Int32]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int8Int32Map`` is `nil`.
        public func column(_ index: Int) -> [Int8 : Int32]?

        /// Get column value as `[Int8: Int64]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int8Int64Map`` is `nil`.
        public func column(_ index: Int) -> [Int8 : Int64]?

        /// Get column value as `[Int8: Int8]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int8Int8Map`` is `nil`.
        public func column(_ index: Int) -> [Int8 : Int8]?

        /// Get column value as `[Int8: String]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int8StringMap`` is `nil`.
        public func column(_ index: Int) -> [Int8 : String]?

        /// Get column value as `[Int8]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/int8Array`` is `nil`.
        public func column(_ index: Int) -> [Int8]?

        /// Get column value as `[String: Bool]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/stringBoolMap`` is `nil`.
        public func column(_ index: Int) -> [String : Bool]?

        /// Get column value as `[String: Double]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/stringDoubleMap`` is `nil`.
        public func column(_ index: Int) -> [String : Double]?

        /// Get column value as `[String: Float32]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/stringFloat32Map`` is `nil`.
        public func column(_ index: Int) -> [String : Float32]?

        /// Get column value as `[String: Foundation.UUID]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/stringUUIDMap`` is `nil`.
        public func column(_ index: Int) -> [String : Foundation.UUID]?

        /// Get column value as `[String: Int16]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/stringInt16Map`` is `nil`.
        public func column(_ index: Int) -> [String : Int16]?

        /// Get column value as `[String: Int32]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/stringInt32Map`` is `nil`.
        public func column(_ index: Int) -> [String : Int32]?

        /// Get column value as `[String: Int64]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/stringInt64Map`` is `nil`.
        public func column(_ index: Int) -> [String : Int64]?

        /// Get column value as `[String: Int8]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/stringInt8Map`` is `nil`.
        public func column(_ index: Int) -> [String : Int8]?

        /// Get column value as `[String: String]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/stringStringMap`` is `nil`.
        public func column(_ index: Int) -> [String : String]?

        /// Get column value as `[String]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/stringArray`` is `nil`.
        public func column(_ index: Int) -> [String]?

        /// Get column value as `[TimeBasedUUID: Bool]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/timeuuidBoolMap`` is `nil`.
        public func column(_ index: Int) -> [TimeBasedUUID : Bool]?

        /// Get column value as `[TimeBasedUUID: Double]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/timeuuidDoubleMap`` is `nil`.
        public func column(_ index: Int) -> [TimeBasedUUID : Double]?

        /// Get column value as `[TimeBasedUUID: Float32]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/timeuuidFloat32Map`` is `nil`.
        public func column(_ index: Int) -> [TimeBasedUUID : Float32]?

        /// Get column value as `[TimeBasedUUID: Foundation.UUID]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/timeuuidUUIDMap`` is `nil`.
        public func column(_ index: Int) -> [TimeBasedUUID : Foundation.UUID]?

        /// Get column value as `[TimeBasedUUID: Int16]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/timeuuidInt16Map`` is `nil`.
        public func column(_ index: Int) -> [TimeBasedUUID : Int16]?

        /// Get column value as `[TimeBasedUUID: Int32]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/timeuuidInt32Map`` is `nil`.
        public func column(_ index: Int) -> [TimeBasedUUID : Int32]?

        /// Get column value as `[TimeBasedUUID: Int64]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/timeuuidInt64Map`` is `nil`.
        public func column(_ index: Int) -> [TimeBasedUUID : Int64]?

        /// Get column value as `[TimeBasedUUID: Int8]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/timeuuidInt8Map`` is `nil`.
        public func column(_ index: Int) -> [TimeBasedUUID : Int8]?

        /// Get column value as `[TimeBasedUUID: String]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/timeuuidStringMap`` is `nil`.
        public func column(_ index: Int) -> [TimeBasedUUID : String]?

        /// Get column value as `[UInt8]`, or `nil` if the row has no column at this index
        /// or ``CassandraClient/Column/bytes`` is `nil`.
        public func column(_ index: Int) -> [UInt8]?

        /// Get column value as `Bool`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/bool`` is `nil`.
        public func column(_ name: String) -> Bool?

        /// Access column with the given `name`.
        public func column(_ name: String) -> Column?

        /// Get column value as `Double`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/double`` is `nil`.
        public func column(_ name: String) -> Double?

        /// Get column value as `Float32`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/float32`` is `nil`.
        public func column(_ name: String) -> Float32?

        /// Get column value as `Foundation.Decimal`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/decimal`` is `nil`.
        public func column(_ name: String) -> Foundation.Decimal?

        /// Get column value as `Foundation.UUID`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/uuid`` is `nil`.
        public func column(_ name: String) -> Foundation.UUID?

        /// Get column value as `Int16`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int16`` is `nil`.
        public func column(_ name: String) -> Int16?

        /// Get column value as `Int32`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int32`` is `nil`.
        public func column(_ name: String) -> Int32?

        /// Get column value as `Int64`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int64`` is `nil`.
        public func column(_ name: String) -> Int64?

        /// Get column value as `Int8`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int8`` is `nil`.
        public func column(_ name: String) -> Int8?

        /// Get column value as `String`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/string`` is `nil`.
        public func column(_ name: String) -> String?

        /// Get column value as ``TimeBasedUUID``, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/timeuuid`` is `nil`.
        public func column(_ name: String) -> TimeBasedUUID?

        /// Get column value as `UInt32`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/uint32`` is `nil`.
        public func column(_ name: String) -> UInt32?

        /// Get column value as `[Double]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/doubleArray`` is `nil`.
        public func column(_ name: String) -> [Double]?

        /// Get column value as `[Float32]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/float32Array`` is `nil`.
        public func column(_ name: String) -> [Float32]?

        /// Get column value as `[Foundation.Decimal]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/decimalArray`` is `nil`.
        public func column(_ name: String) -> [Foundation.Decimal]?

        /// Get column value as `[Foundation.UUID: Bool]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/uuidBoolMap`` is `nil`.
        public func column(_ name: String) -> [Foundation.UUID : Bool]?

        /// Get column value as `[Foundation.UUID: Double]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/uuidDoubleMap`` is `nil`.
        public func column(_ name: String) -> [Foundation.UUID : Double]?

        /// Get column value as `[Foundation.UUID: Float32]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/uuidFloat32Map`` is `nil`.
        public func column(_ name: String) -> [Foundation.UUID : Float32]?

        /// Get column value as `[Foundation.UUID: Foundation.UUID]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/uuidUUIDMap`` is `nil`.
        public func column(_ name: String) -> [Foundation.UUID : Foundation.UUID]?

        /// Get column value as `[Foundation.UUID: Int16]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/uuidInt16Map`` is `nil`.
        public func column(_ name: String) -> [Foundation.UUID : Int16]?

        /// Get column value as `[Foundation.UUID: Int32]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/uuidInt32Map`` is `nil`.
        public func column(_ name: String) -> [Foundation.UUID : Int32]?

        /// Get column value as `[Foundation.UUID: Int64]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/uuidInt64Map`` is `nil`.
        public func column(_ name: String) -> [Foundation.UUID : Int64]?

        /// Get column value as `[Foundation.UUID: Int8]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/uuidInt8Map`` is `nil`.
        public func column(_ name: String) -> [Foundation.UUID : Int8]?

        /// Get column value as `[Foundation.UUID: String]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/uuidStringMap`` is `nil`.
        public func column(_ name: String) -> [Foundation.UUID : String]?

        /// Get column value as `[Foundation.UUID]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/uuidArray`` is `nil`.
        public func column(_ name: String) -> [Foundation.UUID]?

        /// Get column value as `[Int16: Bool]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int16BoolMap`` is `nil`.
        public func column(_ name: String) -> [Int16 : Bool]?

        /// Get column value as `[Int16: Double]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int16DoubleMap`` is `nil`.
        public func column(_ name: String) -> [Int16 : Double]?

        /// Get column value as `[Int16: Float32]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int16Float32Map`` is `nil`.
        public func column(_ name: String) -> [Int16 : Float32]?

        /// Get column value as `[Int16: Foundation.UUID]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int16UUIDMap`` is `nil`.
        public func column(_ name: String) -> [Int16 : Foundation.UUID]?

        /// Get column value as `[Int16: Int16]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int16Int16Map`` is `nil`.
        public func column(_ name: String) -> [Int16 : Int16]?

        /// Get column value as `[Int16: Int32]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int16Int32Map`` is `nil`.
        public func column(_ name: String) -> [Int16 : Int32]?

        /// Get column value as `[Int16: Int64]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int16Int64Map`` is `nil`.
        public func column(_ name: String) -> [Int16 : Int64]?

        /// Get column value as `[Int16: Int8]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int16Int8Map`` is `nil`.
        public func column(_ name: String) -> [Int16 : Int8]?

        /// Get column value as `[Int16: String]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int16StringMap`` is `nil`.
        public func column(_ name: String) -> [Int16 : String]?

        /// Get column value as `[Int16]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int16Array`` is `nil`.
        public func column(_ name: String) -> [Int16]?

        /// Get column value as `[Int32: Bool]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int32BoolMap`` is `nil`.
        public func column(_ name: String) -> [Int32 : Bool]?

        /// Get column value as `[Int32: Double]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int32DoubleMap`` is `nil`.
        public func column(_ name: String) -> [Int32 : Double]?

        /// Get column value as `[Int32: Float32]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int32Float32Map`` is `nil`.
        public func column(_ name: String) -> [Int32 : Float32]?

        /// Get column value as `[Int32: Foundation.UUID]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int32UUIDMap`` is `nil`.
        public func column(_ name: String) -> [Int32 : Foundation.UUID]?

        /// Get column value as `[Int32: Int16]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int32Int16Map`` is `nil`.
        public func column(_ name: String) -> [Int32 : Int16]?

        /// Get column value as `[Int32: Int32]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int32Int32Map`` is `nil`.
        public func column(_ name: String) -> [Int32 : Int32]?

        /// Get column value as `[Int32: Int64]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int32Int64Map`` is `nil`.
        public func column(_ name: String) -> [Int32 : Int64]?

        /// Get column value as `[Int32: Int8]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int32Int8Map`` is `nil`.
        public func column(_ name: String) -> [Int32 : Int8]?

        /// Get column value as `[Int32: String]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int32StringMap`` is `nil`.
        public func column(_ name: String) -> [Int32 : String]?

        /// Get column value as `[Int32]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int32Array`` is `nil`.
        public func column(_ name: String) -> [Int32]?

        /// Get column value as `[Int64: Bool]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int64BoolMap`` is `nil`.
        public func column(_ name: String) -> [Int64 : Bool]?

        /// Get column value as `[Int64: Double]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int64DoubleMap`` is `nil`.
        public func column(_ name: String) -> [Int64 : Double]?

        /// Get column value as `[Int64: Float32]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int64Float32Map`` is `nil`.
        public func column(_ name: String) -> [Int64 : Float32]?

        /// Get column value as `[Int64: Foundation.UUID]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int64UUIDMap`` is `nil`.
        public func column(_ name: String) -> [Int64 : Foundation.UUID]?

        /// Get column value as `[Int64: Int16]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int64Int16Map`` is `nil`.
        public func column(_ name: String) -> [Int64 : Int16]?

        /// Get column value as `[Int64: Int32]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int64Int32Map`` is `nil`.
        public func column(_ name: String) -> [Int64 : Int32]?

        /// Get column value as `[Int64: Int64]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int64Int64Map`` is `nil`.
        public func column(_ name: String) -> [Int64 : Int64]?

        /// Get column value as `[Int64: Int8]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int64Int8Map`` is `nil`.
        public func column(_ name: String) -> [Int64 : Int8]?

        /// Get column value as `[Int64: String]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int64StringMap`` is `nil`.
        public func column(_ name: String) -> [Int64 : String]?

        /// Get column value as `[Int64]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int64Array`` is `nil`.
        public func column(_ name: String) -> [Int64]?

        /// Get column value as `[Int8: Bool]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int8BoolMap`` is `nil`.
        public func column(_ name: String) -> [Int8 : Bool]?

        /// Get column value as `[Int8: Double]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int8DoubleMap`` is `nil`.
        public func column(_ name: String) -> [Int8 : Double]?

        /// Get column value as `[Int8: Float32]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int8Float32Map`` is `nil`.
        public func column(_ name: String) -> [Int8 : Float32]?

        /// Get column value as `[Int8: Foundation.UUID]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int8UUIDMap`` is `nil`.
        public func column(_ name: String) -> [Int8 : Foundation.UUID]?

        /// Get column value as `[Int8: Int16]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int8Int16Map`` is `nil`.
        public func column(_ name: String) -> [Int8 : Int16]?

        /// Get column value as `[Int8: Int32]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int8Int32Map`` is `nil`.
        public func column(_ name: String) -> [Int8 : Int32]?

        /// Get column value as `[Int8: Int64]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int8Int64Map`` is `nil`.
        public func column(_ name: String) -> [Int8 : Int64]?

        /// Get column value as `[Int8: Int8]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int8Int8Map`` is `nil`.
        public func column(_ name: String) -> [Int8 : Int8]?

        /// Get column value as `[Int8: String]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int8StringMap`` is `nil`.
        public func column(_ name: String) -> [Int8 : String]?

        /// Get column value as `[Int8]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/int8Array`` is `nil`.
        public func column(_ name: String) -> [Int8]?

        /// Get column value as `[String: Bool]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/stringBoolMap`` is `nil`.
        public func column(_ name: String) -> [String : Bool]?

        /// Get column value as `[String: Double]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/stringDoubleMap`` is `nil`.
        public func column(_ name: String) -> [String : Double]?

        /// Get column value as `[String: Float32]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/stringFloat32Map`` is `nil`.
        public func column(_ name: String) -> [String : Float32]?

        /// Get column value as `[String: Foundation.UUID]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/stringUUIDMap`` is `nil`.
        public func column(_ name: String) -> [String : Foundation.UUID]?

        /// Get column value as `[String: Int16]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/stringInt16Map`` is `nil`.
        public func column(_ name: String) -> [String : Int16]?

        /// Get column value as `[String: Int32]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/stringInt32Map`` is `nil`.
        public func column(_ name: String) -> [String : Int32]?

        /// Get column value as `[String: Int64]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/stringInt64Map`` is `nil`.
        public func column(_ name: String) -> [String : Int64]?

        /// Get column value as `[String: Int8]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/stringInt8Map`` is `nil`.
        public func column(_ name: String) -> [String : Int8]?

        /// Get column value as `[String: String]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/stringStringMap`` is `nil`.
        public func column(_ name: String) -> [String : String]?

        /// Get column value as `[String]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/stringArray`` is `nil`.
        public func column(_ name: String) -> [String]?

        /// Get column value as `[TimeBasedUUID: Bool]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/timeuuidBoolMap`` is `nil`.
        public func column(_ name: String) -> [TimeBasedUUID : Bool]?

        /// Get column value as `[TimeBasedUUID: Double]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/timeuuidDoubleMap`` is `nil`.
        public func column(_ name: String) -> [TimeBasedUUID : Double]?

        /// Get column value as `[TimeBasedUUID: Float32]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/timeuuidFloat32Map`` is `nil`.
        public func column(_ name: String) -> [TimeBasedUUID : Float32]?

        /// Get column value as `[TimeBasedUUID: Foundation.UUID]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/timeuuidUUIDMap`` is `nil`.
        public func column(_ name: String) -> [TimeBasedUUID : Foundation.UUID]?

        /// Get column value as `[TimeBasedUUID: Int16]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/timeuuidInt16Map`` is `nil`.
        public func column(_ name: String) -> [TimeBasedUUID : Int16]?

        /// Get column value as `[TimeBasedUUID: Int32]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/timeuuidInt32Map`` is `nil`.
        public func column(_ name: String) -> [TimeBasedUUID : Int32]?

        /// Get column value as `[TimeBasedUUID: Int64]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/timeuuidInt64Map`` is `nil`.
        public func column(_ name: String) -> [TimeBasedUUID : Int64]?

        /// Get column value as `[TimeBasedUUID: Int8]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/timeuuidInt8Map`` is `nil`.
        public func column(_ name: String) -> [TimeBasedUUID : Int8]?

        /// Get column value as `[TimeBasedUUID: String]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/timeuuidStringMap`` is `nil`.
        public func column(_ name: String) -> [TimeBasedUUID : String]?

        /// Get column value as `[UInt8]`, or `nil` if the row has no column with this name
        /// or ``CassandraClient/Column/bytes`` is `nil`.
        public func column(_ name: String) -> [UInt8]?

    }

    /// Resulting row(s) of a Cassandra query. Data are returned all at once.
    ///
    /// A class because it owns the driver result and frees it in `deinit`; iterators and rows keep it alive.
    public final class Rows : Sendable, Sequence {
        /// The number of columns in the result.
        public var columnsCount: Int { get }

        /// The number of rows in the result.
        public var count: Int { get }

        /// The first row of the result, or `nil` if the result has no rows.
        public var first: Row? { get }

        /// Get column name by index
        /// - Parameter index: The column index (0-based)
        /// - Returns: The column name
        /// - Throws: CassandraClient.Error if index is out of bounds or column name cannot be retrieved
        public func columnName(at index: Int) throws -> String

        /// Get all column names
        /// - Returns: Array of column names
        /// - Throws: CassandraClient.Error if any column name cannot be retrieved
        public func columnNames() throws -> [String]

        /// Returns an iterator over the rows of the result.
        public func makeIterator() -> Iterator

        /// Returns a reusable paging token.
        ///
        /// The token is usable only within the process that produced it: the library provides
        /// no API for reading its bytes.
        public func opaquePagingStateToken() throws -> OpaquePagingStateToken

        /// An iterator over the rows of a ``CassandraClient/Rows`` result.
        ///
        /// The iterator keeps its result alive, and each ``CassandraClient/Row`` it returns keeps the iterator alive.
        ///
        /// A class because it owns the driver iterator and frees it in `deinit`.
        public final class Iterator : IteratorProtocol {
            public typealias Element = Row

            /// Advances to the next row and returns it, or returns `nil` if no rows remain.
            public func next() -> Row?
        }
    }

    /// A value for a Cassandra user-defined type (UDT) column.
    ///
    /// Field values reuse ``CassandraClient/Statement/Value``, so scalars, collections, and
    /// nested UDTs all compose. The `typeName` must match a UDT registered in the session's
    /// keyspace; its data type is resolved from schema metadata at execution time.
    public struct UDT {
        /// Creates a value of the UDT `typeName` with the given field names and values.
        public init(typeName: String, fields: [(String, Statement.Value)])

        /// Field names and values. Each value is set on the UDT by field name.
        public let fields: [(name: String, value: Statement.Value)]

        /// Name of the UDT in the session's keyspace.
        public let typeName: String
    }
}
````

### Errors

#### Swift: Cassandra

````swift
extension CassandraClient {
    /// An invalid ``CassandraClient/Configuration`` value, such as an empty contact point list or an
    /// out-of-range port.
    public struct ConfigurationError : CustomStringConvertible, LocalizedError, Sendable, Swift.Error {
        public var description: String { get }

        /// Backs `localizedDescription`, which otherwise reports a generic Foundation message.
        public var errorDescription: String? { get }

        /// What is wrong with the configuration.
        public let message: String
    }

    /// Possible ``CassandraClient`` errors.
    ///
    /// The `description` argument of each factory is the error's detail message, which ``description``
    /// appends to a label for the error.
    public struct Error : CustomStringConvertible, Equatable, LocalizedError, Sendable, Swift.Error {
        /// A `nextPage()` call was made while another was still in flight on the same
        /// `PaginatedRows`. Pagination must be driven sequentially (one page at a time).
        public static let concurrentPaginationUnsupported: CassandraClient.Error

        public var description: String { get }

        /// Unexpected client connection state.
        public static let disconnected: CassandraClient.Error

        /// Backs `localizedDescription`, which otherwise reports a generic Foundation message.
        public var errorDescription: String? { get }

        /// All rows for a query result have been consumed.
        public static let rowsExhausted: CassandraClient.Error

        /// A fixed label for the error, without the detail message that ``description`` appends.
        ///
        /// Request logs and tracing spans record this, since the detail message can echo server text.
        public var shortDescription: String { get }

        /// The coordinator rejected the request before execution began, so the statement had no
        /// effect and is always safe to retry on another coordinator — even when the statement is
        /// not idempotent.
        ///
        /// This is true for a bootstrapping node (which never processes the request), for
        /// `UNAVAILABLE` (the coordinator found too few replicas before contacting any of them), and
        /// for the `OVERLOADED` response a node sends while shutting down (server message
        /// "Server is shutting down"). A genuinely overloaded server is not covered here, since the
        /// request may have been applied before the overload response.
        public var wasRequestUnexecuted: Bool { get }

        /// Driver error `CASS_ERROR_SERVER_ALREADY_EXISTS`: "Already exists".
        public static func alreadyExists(_ description: String) -> Error

        /// Driver error `CASS_ERROR_SERVER_BAD_CREDENTIALS`: "Bad credentials".
        public static func badCredentials(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_BAD_PARAMS`: "Bad parameters".
        public static func badParams(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_CALLBACK_ALREADY_SET`: "Callback already set".
        public static func callbackAlreadySet(_ description: String) -> Error

        /// Decrypting a value failed, or the decrypted bytes do not have the size or encoding the read expects.
        public static func decryptionError(_ description: String) -> Error

        /// The encryption setup is invalid, for example a malformed key, an invalid
        /// `CassandraClient/EncryptionSchema`, or a value with no encryption context.
        public static func encryptionConfigError(_ description: String) -> Error

        /// Encrypting a value failed.
        public static func encryptionError(_ description: String) -> Error

        /// Driver error `CASS_ERROR_SERVER_FUNCTION_FAILURE`: "Function failure".
        public static func functionFailure(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_HOST_RESOLUTION`: "Unable to resolve host".
        public static func hostResolution(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_INDEX_OUT_OF_BOUNDS`: "Index out of bounds".
        public static func indexOutOfBounds(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_INTERNAL_ERROR`: "Internal error".
        public static func internalError(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_INVALID_CUSTOM_TYPE`: "Invalid custom type".
        public static func invalidCustomType(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_INVALID_DATA`: "Invalid data".
        public static func invalidData(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_INVALID_ERROR_RESULT_TYPE`: "Invalid error result type".
        public static func invalidErrorResultType(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_INVALID_FUTURE_TYPE`: "Invalid future type".
        public static func invalidFutureType(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_INVALID_ITEM_COUNT`: "Invalid item count".
        public static func invalidItemCount(_ description: String) -> Error

        /// Driver error `CASS_ERROR_SERVER_INVALID_QUERY`: "Invalid query".
        public static func invalidQuery(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_INVALID_STATE`: "Invalid state".
        public static func invalidState(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_INVALID_STATEMENT_TYPE`: "Invalid statement type".
        public static func invalidStatementType(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_INVALID_VALUE_TYPE`: "Invalid value type".
        public static func invalidValueType(_ description: String) -> Error

        /// A key name is not in the `CassandraClient/Encryptor` key map.
        public static func keyNotFound(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_MESSAGE_ENCODE`: "Unable to encode message".
        public static func messageEncode(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_NAME_DOES_NOT_EXIST`: "No value or column for name".
        public static func nameDoesNotExist(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_NO_AVAILABLE_IO_THREAD`: "No available IO threads".
        public static func noAvailableIOThread(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_NO_CUSTOM_PAYLOAD`: "No custom payload".
        public static func noCustomPayload(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_NO_HOSTS_AVAILABLE`: "No hosts available".
        public static func noHostsAvailable(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_NO_PAGING_STATE`: "No paging state".
        public static func noPagingState(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_NO_STREAMS`: "No streams available".
        public static func noStreams(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_NOT_ENOUGH_DATA`: "Not enough data".
        public static func notEnoughData(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_NOT_IMPLEMENTED`: "Not implemented".
        public static func notImplemented(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_NULL_VALUE`: "NULL value specified".
        public static func nullValue(_ description: String) -> Error

        /// A driver error with no dedicated factory, holding the raw `CassError` `code` and its message.
        /// ``description`` shows `unknown` when the message is `nil`.
        public static func other(code: UInt32, description: String?) -> Error

        /// Driver error `CASS_ERROR_LIB_PARAMETER_UNSET`: "Parameter unset".
        public static func parameterUnset(_ description: String) -> Error

        /// Driver error `CASS_ERROR_SERVER_PROTOCOL_ERROR`: "Protocol error".
        public static func protocolError(_ description: String) -> Error

        /// Driver error `CASS_ERROR_SERVER_READ_FAILURE`: "Read failure".
        public static func readFailure(_ description: String) -> Error

        /// Driver error `CASS_ERROR_SERVER_READ_TIMEOUT`: "Read timeout".
        public static func readTimeout(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_REQUEST_QUEUE_FULL`: "The request queue is full".
        public static func requestQueueFull(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_REQUEST_TIMED_OUT`: "Request timed out".
        public static func requestTimedOut(_ description: String) -> Error

        /// Driver error `CASS_ERROR_SERVER_IS_BOOTSTRAPPING`: "Is bootstrapping".
        public static func serverBootstrapping(_ description: String) -> Error

        /// Driver error `CASS_ERROR_SERVER_CONFIG_ERROR`: "Configuration error".
        public static func serverConfigError(_ description: String) -> Error

        /// Driver error `CASS_ERROR_SERVER_SERVER_ERROR`: "Server error".
        public static func serverError(_ description: String) -> Error

        /// Driver error `CASS_ERROR_SERVER_OVERLOADED`: "Overloaded".
        public static func serverOverloaded(_ description: String) -> Error

        /// Driver error `CASS_ERROR_SERVER_UNAVAILABLE`: "Unavailable".
        public static func serverUnavailable(_ description: String) -> Error

        /// Driver error `CASS_ERROR_SERVER_SYNTAX_ERROR`: "Syntax error".
        public static func syntaxError(_ description: String) -> Error

        /// Driver error `CASS_ERROR_SSL_CLOSED`: "Connection closed".
        public static func tlsClosed(_ description: String) -> Error

        /// Driver error `CASS_ERROR_SSL_IDENTITY_MISMATCH`: "Certificate does not match host or IP address".
        public static func tlsIdentityMismatch(_ description: String) -> Error

        /// Driver error `CASS_ERROR_SSL_INVALID_CERT`: "Unable to load certificate".
        public static func tlsInvalidCert(_ description: String) -> Error

        /// Driver error `CASS_ERROR_SSL_INVALID_PEER_CERT`: "Invalid peer certificate".
        public static func tlsInvalidPeerCert(_ description: String) -> Error

        /// Driver error `CASS_ERROR_SSL_INVALID_PRIVATE_KEY`: "Unable to load private key".
        public static func tlsInvalidPrivateKey(_ description: String) -> Error

        /// Driver error `CASS_ERROR_SSL_NO_PEER_CERT`: "No peer certificate".
        public static func tlsNoPeerCert(_ description: String) -> Error

        /// Driver error `CASS_ERROR_SSL_PROTOCOL_ERROR`: "Protocol error".
        public static func tlsProtocolError(_ description: String) -> Error

        /// Driver error `CASS_ERROR_SERVER_TRUNCATE_ERROR`: "Truncate error".
        public static func truncateError(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_UNABLE_TO_CLOSE`: "Unable to close".
        public static func unableToClose(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_UNABLE_TO_CONNECT`: "Unable to connect".
        public static func unableToConnect(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_UNABLE_TO_DETERMINE_PROTOCOL`: "Unable to find supported protocol version".
        public static func unableToDetermineProtocol(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_UNABLE_TO_INIT`: "Unable to initialize".
        public static func unableToInit(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_UNABLE_TO_SET_KEYSPACE`: "Unable to set keyspace".
        public static func unableToSetKeyspace(_ description: String) -> Error

        /// Driver error `CASS_ERROR_SERVER_UNAUTHORIZED`: "Unauthorized".
        public static func unauthorized(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_UNEXPECTED_RESPONSE`: "Unexpected response from server".
        public static func unexpectedResponse(_ description: String) -> Error

        /// Driver error `CASS_ERROR_SERVER_UNPREPARED`: "Unprepared".
        public static func unprepared(_ description: String) -> Error

        /// Driver error `CASS_ERROR_LIB_WRITE_ERROR`: "Write error".
        public static func writeError(_ description: String) -> Error

        /// Driver error `CASS_ERROR_SERVER_WRITE_FAILURE`: "Write failure".
        public static func writeFailure(_ description: String) -> Error

        /// Driver error `CASS_ERROR_SERVER_WRITE_TIMEOUT`: "Write timeout".
        public static func writeTimeout(_ description: String) -> Error
    }
}
````

### Observability

Observability adds no public declarations. `Configuration.metricsPollInterval` and `Configuration.metricsSessionName`, listed under Client, control the gauges `run()` publishes: `cassandra.requests.latency_us.min`, `.max`, `.mean`, `.stddev`, `.median`, `.p75`, `.p95`, `.p98`, `.p99` and `.p999`, `cassandra.connections.total`, `cassandra.errors.connection_timeouts` and `cassandra.errors.request_timeouts`, each with a `session` dimension when `metricsSessionName` is set.
