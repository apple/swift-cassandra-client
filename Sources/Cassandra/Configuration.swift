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

internal import CDataStaxDriver
internal import SwiftASN1
import X509

// TODO: add more config option per C++ cluster impl
extension CassandraClient {
    /// Configuration for the ``CassandraClient``.
    public struct Configuration: Sendable {
        /// Hostnames or IP addresses of nodes in the cluster.
        public typealias ContactPoints = [String]

        /// Provides the initial `ContactPoints` of the Cassandra cluster.
        /// This can be a subset since each Cassandra instance is capable of discovering its peers.
        ///
        /// Invoked once when ``CassandraClient/run()`` connects. Connecting waits until the provider calls
        /// back.
        public var contactPointsProvider:
            @Sendable (@escaping @Sendable (Result<ContactPoints, Swift.Error>) -> Void) -> Void

        /// The port the cluster listens on.
        public var port: Int32
        /// The native protocol version used to talk to the cluster.
        public var protocolVersion: ProtocolVersion

        /// Authenticates each connection. `nil` connects without authentication.
        ///
        /// Use ``CassandraClient/PasswordAuthenticator`` for username and password authentication, or a
        /// custom ``CassandraClient/Authenticator`` for other SASL mechanisms. The instance is shared across
        /// all connections and invoked concurrently; see ``CassandraClient/Authenticator``.
        public var authenticator: (any CassandraClient.Authenticator)? = nil

        /// Whether and how connections to the cluster are encrypted. Default ``TransportSecurity/plaintext``.
        public var transportSecurity: TransportSecurity = .plaintext
        /// The keyspace the session connects to, used to resolve unqualified table names.
        ///
        /// `nil` connects without a keyspace, so every query must qualify its table names. Binding a
        /// ``CassandraClient/UDT`` parameter, and an encryption table name with no keyspace qualifier, then
        /// throw, because both resolve against this keyspace.
        public var keyspace: String?
        /// Number of driver I/O threads. `nil` leaves the driver's default of 1.
        public var numIOThreads: UInt32?
        /// Timeout for establishing a connection, rounded up to whole milliseconds. `nil` leaves the
        /// driver's default of 5 seconds.
        public var connectTimeout: Duration?
        /// Default timeout for a request, rounded up to whole milliseconds. `nil` leaves the driver's
        /// default of 12 seconds. `.zero` disables the timeout. A statement or batch can override it.
        public var requestTimeout: Duration?
        /// Timeout for resolving a contact point's hostname, rounded up to whole milliseconds. `nil` leaves
        /// the driver's default.
        public var resolveTimeout: Duration?

        /// Logs a successful query at `.debug` when its latency reaches this threshold. `nil` disables the
        /// check; `.zero`, or a negative duration, logs every success.
        public var slowQueryThreshold: Duration? = nil

        /// Includes bound parameter values in request logs when `true`. Off by default — values are potential PII.
        public var logBoundValues: Bool = false

        /// Maximum length of query text in a log record; longer text is truncated.
        internal static let maxLoggedQueryLength = 500
        /// Maximum length of each bound value in a log record when ``logBoundValues`` is set.
        internal static let maxLoggedValueLength = 50

        /// Number of connections kept open to each host by each I/O thread. `nil` leaves the driver's default
        /// of 1.
        public var coreConnectionsPerHost: UInt32?
        /// Whether to disable Nagle's algorithm on each connection. Default `true`.
        public var tcpNodelay: Bool = true
        /// Whether to enable TCP keepalive on each connection. Default `false`.
        public var tcpKeepalive: Bool = false
        /// Delay before the first keepalive probe, rounded up to whole seconds. Used only when
        /// ``tcpKeepalive`` is `true`. Default `.zero`.
        public var tcpKeepaliveDelay: Duration = .zero
        /// Interval between heartbeat messages on an idle connection, rounded up to whole seconds. `.zero`
        /// disables heartbeats. `nil` leaves the driver's default of 30 seconds.
        public var connectionHeartbeatInterval: Duration?
        /// Time without a heartbeat response after which a connection is closed, rounded up to whole
        /// seconds. `nil` leaves the driver's default of 60 seconds.
        public var connectionIdleTimeout: Duration?
        /// Whether the driver retrieves and updates schema metadata. Default `true`.
        ///
        /// Encryption context inference reads primary key columns from this metadata, so turning it off
        /// breaks automatic encryption context resolution for prepared statements.
        public var isSchemaMetadataEnabled: Bool = true
        /// Whether to resolve each cluster host's hostname with a reverse DNS lookup. Default `false`.
        ///
        /// Required by ``TLS/CertificateVerification/fullVerification``, which matches the certificate
        /// against that hostname.
        public var hostnameResolution: Bool = false
        /// Whether to shuffle the resolved contact points before connecting. Default `true`.
        public var randomizedContactPoints: Bool = true
        /// The speculative execution policy. `nil` leaves the driver's default, which starts no speculative
        /// executions, the same as ``SpeculativeExecutionPolicy/disabled``.
        public var speculativeExecutionPolicy: SpeculativeExecutionPolicy?
        /// Whether a statement prepared on one host is then prepared on every other available host. Default
        /// `true`.
        ///
        /// When `false`, the first execution on each other host fails as unprepared, and the driver
        /// prepares the statement and retries it, at the cost of an extra round trip.
        public var prepareOnAllHosts: Bool = true
        /// Whether the driver prepares its cached statements on a host that comes back up or joins the
        /// cluster. Default `true`.
        ///
        /// When `false`, the first execution of each statement on that host fails as unprepared, and the
        /// driver prepares the statement and retries it, at the cost of an extra round trip.
        public var prepareOnUpOrAddHost: Bool = true
        /// Whether to send the `NO_COMPACT` startup option, which puts `COMPACT STORAGE` tables into
        /// compatibility mode. Default `false`.
        public var isNoCompactEnabled: Bool = false

        /// Cadence of the metrics poller, which pushes the driver's snapshot to swift-metrics as gauges.
        /// Default 10 seconds. The poller runs inside `run()` whenever this is a positive duration and a
        /// swift-metrics backend has been bootstrapped. `nil`, `.zero` or a negative duration turns it off.
        public var metricsPollInterval: Duration? = .seconds(10)

        /// Optional session name attached as a `session` dimension on every emitted metric.
        /// Set this to disambiguate metrics when more than one session in a process publishes them,
        /// otherwise their identically-named gauges overwrite each other. `nil` attaches no dimension; an
        /// empty string attaches a `session` dimension with an empty value.
        public var metricsSessionName: String? = nil

        /// Encryptor for transparent column encryption.
        ///
        /// `nil` disables encryption: binding an encrypted ``CassandraClient/Statement/Value`` and decoding an
        /// ``CassandraClient/Encrypted`` property both throw.
        public var encryptor: Encryptor?

        /// Registered encryption schemas.
        public var encryptionSchemas: [String: EncryptionSchema] = [:]

        /// Register an encryption schema for automatic context building during decoding.
        public mutating func registerEncryptionSchema(_ schema: EncryptionSchema) {
            self.encryptionSchemas[schema.registryKey] = schema
        }

        /// The default consistency level of a request. ``CassandraClient/Statement/Options/consistency``
        /// overrides it for a statement.
        ///
        /// `nil` leaves the driver's default, ``CassandraClient/Consistency/localOne``.
        public var consistency: CassandraClient.Consistency?

        /// The default serial consistency level of a request, used by lightweight transactions (LWT).
        ///
        /// `nil` leaves the driver's default.
        public var serialConsistency: CassandraClient.SerialConsistency?

        /// The load balancing strategy to use. `nil` leaves the driver's default, which is
        /// ``LoadBalancingStrategy/dataCenterAware(_:)`` with no local data center set.
        public var loadBalancingStrategy: LoadBalancingStrategy?

        /// A struct representing the load balancing strategy.
        public struct LoadBalancingStrategy: Sendable, Hashable {
            enum Backing: Hashable {
                case roundRobin(RoundRobin)
                case dataCenterAware(DataCenterAware)
            }
            /// Settings for ``roundRobin(_:)``, which routes requests to every host in turn. It has none.
            public struct RoundRobin: Sendable, Hashable {
                /// Creates round robin settings.
                public init() {}
            }
            /// Settings for ``dataCenterAware(_:)``, which routes requests to hosts in the local data center.
            public struct DataCenterAware: Sendable, Hashable {
                /// The local data center, whose hosts are tried for each request. Hosts in other data
                /// centers are not used.
                ///
                /// `nil` takes the data center of the first contact point the driver connects to, so
                /// configure only contact points from the local data center.
                public var localDataCenter: String?

                /// Creates a new data center aware load balancing strategy.
                ///
                /// - Parameters:
                ///   - localDataCenter: The local data center. `nil` takes the data center of the first contact
                ///     point the driver connects to.
                public init(
                    localDataCenter: String? = nil
                ) {
                    self.localDataCenter = localDataCenter
                }
            }

            var backing: Backing

            /// Returns a new round robin load balancing strategy.
            public static func roundRobin(_ roundRobin: RoundRobin = .init()) -> Self {
                .init(backing: .roundRobin(roundRobin))
            }

            /// Returns a new data center aware load balancing strategy.
            public static func dataCenterAware(_ dataCenterAware: DataCenterAware = .init()) -> Self {
                .init(backing: .dataCenterAware(dataCenterAware))
            }

        }

        /// When the driver starts additional executions of an idempotent request that has not yet completed.
        public struct SpeculativeExecutionPolicy: CustomStringConvertible, Sendable, Hashable {
            fileprivate enum Backing: Hashable {
                case constant(delay: Duration, maxExecutions: Int32)
                case disabled
            }

            fileprivate let backing: Backing

            /// Starts up to `maxExecutions` additional executions, each `delay` after the previous one. The
            /// delay is rounded up to whole milliseconds.
            public static func constant(delay: Duration, maxExecutions: Int32) -> Self {
                Self(backing: .constant(delay: delay, maxExecutions: maxExecutions))
            }
            /// Starts no speculative executions.
            public static var disabled: Self { Self(backing: .disabled) }

            public var description: String {
                switch self.backing {
                case .constant(let delay, let maxExecutions):
                    return "constant(delay: \(delay), maxExecutions: \(maxExecutions))"
                case .disabled:
                    return "disabled"
                }
            }

            private init(backing: Backing) {
                self.backing = backing
            }
        }

        /// The native protocol version used to talk to the cluster.
        public struct ProtocolVersion: RawRepresentable, CustomStringConvertible, Sendable, Hashable {
            private enum Backing: Int32, Hashable {
                case v1 = 1
                case v2 = 2
                case v3 = 3
                case v4 = 4
                case v5 = 5
            }

            private let backing: Backing

            /// Native protocol version 1.
            public static var v1: Self { Self(backing: .v1) }
            /// Native protocol version 2.
            public static var v2: Self { Self(backing: .v2) }
            /// Native protocol version 3.
            public static var v3: Self { Self(backing: .v3) }
            /// Native protocol version 4.
            public static var v4: Self { Self(backing: .v4) }
            /// Native protocol version 5.
            public static var v5: Self { Self(backing: .v5) }

            /// The version number, such as `4`.
            public var rawValue: Int32 { self.backing.rawValue }

            public var description: String { "v\(self.rawValue)" }

            /// Creates the version whose number is `rawValue`, or returns `nil` for a number outside 1 through 5.
            public init?(rawValue: Int32) {
                guard let backing = Backing(rawValue: rawValue) else { return nil }
                self.backing = backing
            }

            private init(backing: Backing) {
                self.backing = backing
            }
        }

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
        public init(contactPoints: ContactPoints, port: Int32, protocolVersion: ProtocolVersion) {
            self.init(
                contactPointsProvider: { $0(.success(contactPoints)) },
                port: port,
                protocolVersion: protocolVersion
            )
        }

        /// Creates a configuration whose contact points are supplied by a callback, for example from service
        /// discovery.
        ///
        /// - Parameters:
        ///   - contactPointsProvider: Called when the client connects; passes the contact points, or an error
        ///     that fails the connection, to the callback it is given. See ``contactPointsProvider``.
        ///   - port: The port the cluster listens on.
        ///   - protocolVersion: The native protocol version used to talk to the cluster.
        public init(
            contactPointsProvider:
                @escaping @Sendable (@escaping @Sendable (Result<ContactPoints, Swift.Error>) -> Void) ->
                Void,
            port: Int32,
            protocolVersion: ProtocolVersion
        ) {
            self.contactPointsProvider = contactPointsProvider
            self.port = port
            self.protocolVersion = protocolVersion
        }

        internal func makeCluster() async throws -> Cluster {
            try await withCheckedThrowingContinuation { continuation in
                self.contactPointsProvider { result in
                    switch result {
                    case .success(let contactPoints):
                        do {
                            let cluster = try self.makeCluster(contactPoints: contactPoints)
                            continuation.resume(returning: cluster)
                        } catch {
                            continuation.resume(throwing: error)
                        }
                    case .failure(let error):
                        continuation.resume(throwing: error)
                    }
                }
            }
        }

        private func makeCluster(contactPoints: ContactPoints) throws -> Cluster {
            let cluster = Cluster()

            for contactPoint in contactPoints {
                try cluster.addContactPoint(contactPoint)
            }

            try cluster.setPort(self.port)
            try cluster.setProtocolVersion(self.protocolVersion.rawValue)
            if let authenticator = self.authenticator as? CassandraClient.PasswordAuthenticator {
                try cluster.setCredentials(username: authenticator.username, password: authenticator.password)
            } else if let authenticator = self.authenticator {
                try cluster.setAuthenticator(authenticator)
            }
            if let tls = self.transportSecurity.tls {
                // The driver matches DNS identity against a hostname it only resolves when hostname
                // resolution is on; without it peers reached by IP carry no hostname and every
                // handshake fails the subject match.
                if tls.certificateVerification == .fullVerification, !self.hostnameResolution {
                    throw CassandraClient.Error.badParams(
                        "TLS certificateVerification .fullVerification requires hostnameResolution to be true"
                    )
                }
                try cluster.setTLS(try tls.makeTLSContext())
            }
            if let value = self.numIOThreads {
                try cluster.setNumThreadsIO(value)
            }
            if let value = self.connectTimeout {
                try cluster.setConnectTimeout(try value.driverMilliseconds(UInt32.self, name: "connectTimeout"))
            }
            if let value = self.requestTimeout {
                try cluster.setRequestTimeout(try value.driverMilliseconds(UInt32.self, name: "requestTimeout"))
            }
            if let value = self.resolveTimeout {
                try cluster.setResolveTimeout(try value.driverMilliseconds(UInt32.self, name: "resolveTimeout"))
            }
            if let value = self.coreConnectionsPerHost {
                try cluster.setCoreConnectionsPerHost(value)
            }
            try cluster.setTcpNodelay(self.tcpNodelay)
            try cluster.setTcpKeepalive(
                self.tcpKeepalive,
                delayInSeconds: try self.tcpKeepaliveDelay.driverSeconds(name: "tcpKeepaliveDelay")
            )
            if let value = self.connectionHeartbeatInterval {
                try cluster.setConnectionHeartbeatInterval(try value.driverSeconds(name: "connectionHeartbeatInterval"))
            }
            if let value = self.connectionIdleTimeout {
                try cluster.setConnectionIdleTimeout(try value.driverSeconds(name: "connectionIdleTimeout"))
            }
            try cluster.setUseSchema(self.isSchemaMetadataEnabled)
            try cluster.setUseHostnameResolution(self.hostnameResolution)
            if let loadBalancingStrategy = self.loadBalancingStrategy {
                try cluster.setLoadBalancingStrategy(loadBalancingStrategy)
            }
            try cluster.setUseRandomizedContactPoints(self.randomizedContactPoints)
            switch self.speculativeExecutionPolicy?.backing {
            case .constant(let delay, let maxExecutions):
                try cluster.setConstantSpeculativeExecutionPolicy(
                    delayInMilliseconds: try delay.driverMilliseconds(
                        Int64.self,
                        name: "speculativeExecutionPolicy delay"
                    ),
                    maxExecutions: maxExecutions
                )
            case .disabled:
                try cluster.setNoSpeculativeExecutionPolicy()
            case .none:
                break
            }
            try cluster.setPrepareOnAllHosts(self.prepareOnAllHosts)
            try cluster.setPrepareOnUpOrAddHost(self.prepareOnUpOrAddHost)
            try cluster.setNoCompact(self.isNoCompactEnabled)
            if let value = self.consistency {
                try cluster.setConsistency(value.cassConsistency)
            }
            if let value = self.serialConsistency {
                try cluster.setSerialConsistency(value.cassConsistency)
            }
            return cluster
        }

        /// A warning to log when TLS is enabled but the peer's identity is not verified, otherwise
        /// `nil`. The driver raises its own anti-pattern warning for this, but only for the
        /// no-verification case and only from a startup message a non-DSE cluster never triggers.
        internal var insecureTLSWarning: String? {
            guard let tls = self.transportSecurity.tls else { return nil }
            switch tls.certificateVerification.backing {
            case .none:
                return
                    "TLS is enabled with certificateVerification .none: the peer's certificate is not "
                    + "checked at all, leaving the connection open to interception"
            case .noHostnameVerification:
                return
                    "TLS is enabled with certificateVerification .noHostnameVerification: the peer's "
                    + "identity is not verified, so any certificate chaining to trustedCertificates is "
                    + "accepted for any host"
            case .ipAddressVerification, .fullVerification:
                return nil
            }
        }
    }
}

// Redact secrets from every string form. The authenticator typically holds credentials and the TLS
// configuration holds a private key and its password; default reflection would print them through any
// interpolation, `dump(_:)` or `Mirror` of a configuration. Same approach as `Encrypted<T>`.
extension CassandraClient.Configuration: CustomStringConvertible, CustomDebugStringConvertible, CustomReflectable {
    public var description: String {
        """
        [\(CassandraClient.Configuration.self):
        port: \(self.port),
        protocolVersion: \(self.protocolVersion),
        keyspace: \(self.keyspace ?? "none"),
        authenticator: \(self.authenticator == nil ? "none" : "<redacted>"),
        transportSecurity: \(self.transportSecurity.tls.map(\.description) ?? "plaintext")]
        """
    }

    public var debugDescription: String { self.description }

    public var customMirror: Mirror {
        Mirror(
            self,
            children: [
                "port": self.port,
                "protocolVersion": self.protocolVersion,
                "keyspace": self.keyspace as Any,
                "authenticator": self.authenticator == nil ? "none" : "<redacted>",
                "transportSecurity": self.transportSecurity.tls.map { $0 as Any } ?? "plaintext",
            ]
        )
    }
}

// MARK: - Cluster

internal final class Cluster {
    let rawPointer: OpaquePointer

    init() {
        self.rawPointer = cass_cluster_new()
    }

    deinit {
        cass_cluster_free(self.rawPointer)
    }

    func addContactPoint(_ contactPoint: String) throws {
        try self.checkResult { cass_cluster_set_contact_points(self.rawPointer, contactPoint) }
    }

    func setPort(_ port: Int32) throws {
        try self.checkResult { cass_cluster_set_port(self.rawPointer, port) }
    }

    func setProtocolVersion(_ protocolVersion: Int32) throws {
        try self.checkResult { cass_cluster_set_protocol_version(self.rawPointer, protocolVersion) }
    }

    func setCredentials(username: String, password: String) throws {
        cass_cluster_set_credentials(self.rawPointer, username, password)
    }

    func clearContactPointers() throws {
        try self.checkResult { cass_cluster_set_contact_points(self.rawPointer, "") }
    }

    func setNumThreadsIO(_ threads: UInt32) throws {
        try self.checkResult { cass_cluster_set_num_threads_io(self.rawPointer, threads) }
    }

    func setConnectTimeout(_ milliseconds: UInt32) throws {
        cass_cluster_set_connect_timeout(self.rawPointer, milliseconds)
    }

    func setRequestTimeout(_ milliseconds: UInt32) throws {
        cass_cluster_set_request_timeout(self.rawPointer, milliseconds)
    }

    func setResolveTimeout(_ milliseconds: UInt32) throws {
        cass_cluster_set_resolve_timeout(self.rawPointer, milliseconds)
    }

    func setCoreConnectionsPerHost(_ numberOfConnection: UInt32) throws {
        try self.checkResult {
            cass_cluster_set_core_connections_per_host(self.rawPointer, numberOfConnection)
        }
    }

    func setTcpNodelay(_ enabled: Bool) throws {
        cass_cluster_set_tcp_nodelay(self.rawPointer, enabled ? cass_true : cass_false)
    }

    func setTcpKeepalive(_ enabled: Bool, delayInSeconds: UInt32) throws {
        cass_cluster_set_tcp_keepalive(
            self.rawPointer,
            enabled ? cass_true : cass_false,
            delayInSeconds
        )
    }

    func setConnectionHeartbeatInterval(_ seconds: UInt32) throws {
        cass_cluster_set_connection_heartbeat_interval(self.rawPointer, seconds)
    }

    func setConnectionIdleTimeout(_ seconds: UInt32) throws {
        cass_cluster_set_connection_idle_timeout(self.rawPointer, seconds)
    }

    func setUseSchema(_ enabled: Bool) throws {
        cass_cluster_set_use_schema(self.rawPointer, enabled ? cass_true : cass_false)
    }

    func setUseHostnameResolution(_ enabled: Bool) throws {
        try self.checkResult {
            cass_cluster_set_use_hostname_resolution(self.rawPointer, enabled ? cass_true : cass_false)
        }
    }

    func setUseRandomizedContactPoints(_ enabled: Bool) throws {
        try self.checkResult {
            cass_cluster_set_use_randomized_contact_points(
                self.rawPointer,
                enabled ? cass_true : cass_false
            )
        }
    }

    func setConstantSpeculativeExecutionPolicy(delayInMilliseconds: Int64, maxExecutions: Int32) throws {
        try self.checkResult {
            cass_cluster_set_constant_speculative_execution_policy(
                self.rawPointer,
                cass_int64_t(delayInMilliseconds),
                maxExecutions
            )
        }
    }

    func setNoSpeculativeExecutionPolicy() throws {
        try self.checkResult { cass_cluster_set_no_speculative_execution_policy(self.rawPointer) }
    }

    func setPrepareOnAllHosts(_ enabled: Bool) throws {
        try self.checkResult {
            cass_cluster_set_prepare_on_all_hosts(self.rawPointer, enabled ? cass_true : cass_false)
        }
    }

    func setPrepareOnUpOrAddHost(_ enabled: Bool) throws {
        try self.checkResult {
            cass_cluster_set_prepare_on_up_or_add_host(self.rawPointer, enabled ? cass_true : cass_false)
        }
    }

    func setNoCompact(_ enabled: Bool) throws {
        try self.checkResult {
            cass_cluster_set_no_compact(self.rawPointer, enabled ? cass_true : cass_false)
        }
    }

    func setLoadBalancingStrategy(_ strategy: CassandraClient.Configuration.LoadBalancingStrategy) throws {
        switch strategy.backing {
        case .roundRobin:
            cass_cluster_set_load_balance_round_robin(self.rawPointer)
        case .dataCenterAware(let dataCenterAware):
            cass_cluster_set_load_balance_dc_aware(
                self.rawPointer,
                dataCenterAware.localDataCenter,
                0,  // This is deprecated so we are using 0
                cass_false  // This is deprecated so we are using false
            )
        }
    }

    func setConsistency(_ consistency: CassConsistency) throws {
        try self.checkResult { cass_cluster_set_consistency(self.rawPointer, consistency) }
    }

    func setSerialConsistency(_ consistency: CassConsistency) throws {
        try self.checkResult { cass_cluster_set_serial_consistency(self.rawPointer, consistency) }
    }

    func setTLS(_ tls: TLSContext) throws {
        cass_cluster_set_ssl(self.rawPointer, tls.rawPointer)
    }

    private func checkResult(body: () -> CassError) throws {
        let result = body()
        guard result == CASS_OK else {
            throw CassandraClient.Error(result, message: "Failed to configure cluster")
        }
    }
}

// MARK: - Transport security

extension CassandraClient.Configuration {
    /// Whether connections to the cluster are encrypted, and the TLS settings if they are.
    public struct TransportSecurity: Sendable {
        private enum Backing {
            case plaintext
            case tls(TLS)
        }

        private let backing: Backing

        /// Connects in plain text.
        public static var plaintext: Self { Self(backing: .plaintext) }

        /// Connects over TLS with the given settings.
        public static func tls(_ tls: TLS) -> Self { Self(backing: .tls(tls)) }

        /// The TLS settings, or `nil` when connecting in plain text.
        public var tls: TLS? {
            switch self.backing {
            case .plaintext: return nil
            case .tls(let tls): return tls
            }
        }
    }
}

// MARK: - TLS

extension CassandraClient.Configuration {
    /// TLS configuration for connections to the cluster.
    public struct TLS: Sendable {
        /// Certificates the peer's certificate chain is validated against. The driver loads no system trust
        /// anchors, so `nil` or an empty array fails every verification mode except
        /// ``CertificateVerification/none``.
        ///
        /// Certificates must be strict DER encodings, as `X509.Certificate` requires; a certificate that only
        /// looser parsers accept cannot be loaded.
        public var trustedCertificates: [X509.Certificate]?
        /// Verification performed on the peer's certificate. Default ``CertificateVerification/ipAddressVerification``.
        public var certificateVerification: CertificateVerification = .ipAddressVerification
        /// The certificate and private key the client presents to authenticate itself to the server. `nil`
        /// presents none.
        public var clientCredentials: ClientCredentials?

        /// A client certificate chain and the private key that goes with it.
        public struct ClientCredentials: Sendable, CustomStringConvertible, CustomDebugStringConvertible,
            CustomReflectable
        {
            /// The client certificate first, followed by the intermediates that lead to the issuer.
            public private(set) var certificateChain: [X509.Certificate]
            /// The private key for the first certificate in ``certificateChain``.
            ///
            /// The key must not be encrypted: decrypt it before reading it into an `X509.Certificate.PrivateKey`.
            /// A key with no PEM form, such as a Secure Enclave key, fails when the client connects.
            public var privateKey: X509.Certificate.PrivateKey

            /// Creates client credentials.
            ///
            /// - Parameters:
            ///   - certificateChain: The client certificate first, followed by its intermediates.
            ///   - privateKey: The private key for the first certificate.
            /// - Throws: ``CassandraClient/ConfigurationError`` if `certificateChain` is empty.
            public init(certificateChain: [X509.Certificate], privateKey: X509.Certificate.PrivateKey) throws {
                guard !certificateChain.isEmpty else {
                    throw CassandraClient.ConfigurationError(message: "'certificateChain' must not be empty")
                }
                self.certificateChain = certificateChain
                self.privateKey = privateKey
            }

            /// The chain as the single PEM string the driver reads: the client certificate first, each block
            /// ending in a newline.
            internal func certificateChainPEM() throws -> String {
                try self.certificateChain.map { try $0.serializeAsPEM().pemString + "\n" }.joined()
            }

            public var description: String {
                "[\(ClientCredentials.self): \(self.certificateChain.count) certificates, private key <redacted>]"
            }

            public var debugDescription: String { self.description }

            public var customMirror: Mirror {
                Mirror(self, children: ["certificateChain": self.certificateChain.count, "privateKey": "<redacted>"])
            }
        }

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
        public struct CertificateVerification: Sendable, Hashable {
            fileprivate enum Backing: CaseIterable {
                case none
                case noHostnameVerification
                case ipAddressVerification
                case fullVerification
            }

            fileprivate let backing: Backing

            /// No verification is performed
            public static var none: Self { Self(backing: .none) }
            /// Certificate is present and valid. The peer's identity is not checked.
            public static var noHostnameVerification: Self { Self(backing: .noHostnameVerification) }
            /// Certificate is present and valid, and the IP address the driver connected to matches
            /// an `iPAddress` subject alternative name on the certificate. That address is the
            /// resolved contact point for the node the driver reaches directly, and the
            /// `system.peers` `rpc_address` for each node discovered from the cluster, so a peer's
            /// certificate has to name its `rpc_address` even when that is not a configured contact
            /// point. Matching consumes no hostname, so
            /// ``CassandraClient/Configuration/hostnameResolution`` only adds a reverse lookup per
            /// connection here.
            public static var ipAddressVerification: Self { Self(backing: .ipAddressVerification) }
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
            public static var fullVerification: Self { Self(backing: .fullVerification) }

            /// Every mode, for tests.
            internal static var allCases: [Self] { Backing.allCases.map(Self.init(backing:)) }

            private init(backing: Backing) {
                self.backing = backing
            }

            /// The mode's name, for ``CassandraClient/Configuration/TLS``'s description.
            internal var name: String {
                switch self.backing {
                case .none: return "none"
                case .noHostnameVerification: return "noHostnameVerification"
                case .ipAddressVerification: return "ipAddressVerification"
                case .fullVerification: return "fullVerification"
                }
            }
        }

        /// Creates TLS settings with the certificates to trust.
        ///
        /// - Parameters:
        ///   - trustedCertificates: Certificates the peer's certificate chain is validated against. An empty
        ///     array fails every verification mode except ``CertificateVerification/none``.
        ///   - certificateVerification: Verification performed on the peer's certificate.
        ///   - clientCredentials: The certificate and private key the client presents. `nil` presents none.
        public init(
            trustedCertificates: [X509.Certificate],
            certificateVerification: CertificateVerification = .ipAddressVerification,
            clientCredentials: ClientCredentials? = nil
        ) {
            self.trustedCertificates = trustedCertificates
            self.certificateVerification = certificateVerification
            self.clientCredentials = clientCredentials
        }

        /// The driver verify flags for ``certificateVerification``. The driver reads these as a bitmask and
        /// runs `SSL_get_verify_result` only when `CASS_SSL_VERIFY_PEER_CERT` is set, so the identity
        /// cases set it alongside the subject-match bit; setting a subject-match bit alone would
        /// match the subject without validating the chain.
        internal var cassVerifyFlags: Int32 {
            switch self.certificateVerification.backing {
            case .none:
                return Int32(CASS_SSL_VERIFY_NONE.rawValue)
            case .noHostnameVerification:
                return Int32(CASS_SSL_VERIFY_PEER_CERT.rawValue)
            case .ipAddressVerification:
                return Int32(
                    CASS_SSL_VERIFY_PEER_CERT.rawValue | CASS_SSL_VERIFY_PEER_IDENTITY.rawValue
                )
            case .fullVerification:
                return Int32(
                    CASS_SSL_VERIFY_PEER_CERT.rawValue | CASS_SSL_VERIFY_PEER_IDENTITY_DNS.rawValue
                )
            }
        }

        func makeTLSContext() throws -> TLSContext {
            let tlsContext = TLSContext()

            if let trustedCerts = trustedCertificates {
                for cert in trustedCerts {
                    try tlsContext.addTrustedCert(try cert.serializeAsPEM().pemString + "\n")
                }
            }

            tlsContext.setVerifyFlags(self.cassVerifyFlags)

            if let credentials = self.clientCredentials {
                try tlsContext.setCert(try credentials.certificateChainPEM())
                try tlsContext.setPrivateKey(try credentials.privateKey.serializeAsPEM().pemString + "\n", password: "")
            }

            return tlsContext
        }
    }
}

extension CassandraClient.Configuration.TLS: CustomStringConvertible, CustomDebugStringConvertible,
    CustomReflectable
{
    public var description: String {
        """
        [\(CassandraClient.Configuration.TLS.self):
        certificateVerification: \(self.certificateVerification.name),
        trustedCertificates: \(self.trustedCertificates?.count ?? 0),
        clientCredentials: \(self.clientCredentials == nil ? "none" : "set, private key <redacted>")]
        """
    }

    public var debugDescription: String { self.description }

    public var customMirror: Mirror {
        Mirror(
            self,
            children: [
                "trustedCertificates": self.trustedCertificates?.count ?? 0,
                "certificateVerification": self.certificateVerification.name,
                "clientCredentials": self.clientCredentials == nil ? "none" : "<redacted>",
            ]
        )
    }
}

internal final class TLSContext {
    let rawPointer: OpaquePointer

    /// The verify flags last applied through ``setVerifyFlags(_:)``.
    private(set) var verifyFlags: Int32 = Int32(CASS_SSL_VERIFY_PEER_CERT.rawValue)

    init() {
        self.rawPointer = cass_ssl_new()
    }

    deinit {
        cass_ssl_free(self.rawPointer)
    }

    /// Adds a trusted certificate. This is used to verify the peer's certificate.
    func addTrustedCert(_ cert: String) throws {
        try self.checkResult { cass_ssl_add_trusted_cert(self.rawPointer, cert) }
    }

    /// Sets verification performed on the peer's certificate. `flags` is a bitwise OR of
    /// `CassSslVerifyFlags` values. The C API offers no readback, so the mask is retained here.
    func setVerifyFlags(_ flags: Int32) {
        self.verifyFlags = flags
        cass_ssl_set_verify_flags(self.rawPointer, flags)
    }

    /// Sets client-side certificate chain. This is used to authenticate the client on the server-side.
    /// This should contain the entire certificate chain starting with the certificate itself.
    func setCert(_ cert: String) throws {
        try self.checkResult { cass_ssl_set_cert(self.rawPointer, cert) }
    }

    /// Set client-side private key. This is used to authenticate the client on the server-side.
    func setPrivateKey(_ key: String, password: String) throws {
        try self.checkResult { cass_ssl_set_private_key(self.rawPointer, key, password) }
    }

    private func checkResult(body: () -> CassError) throws {
        let result = body()
        guard result == CASS_OK else {
            throw CassandraClient.Error(result, message: "Failed to configure TLS")
        }
    }
}

// MARK: - Duration conversion

extension Duration {
    /// Whole milliseconds for a driver parameter, rounded up so a nonzero duration never becomes zero.
    ///
    /// - Throws: ``CassandraClient/Error/badParams(_:)`` if the duration is negative or does not fit `T`.
    internal func driverMilliseconds<T: FixedWidthInteger>(_: T.Type, name: String) throws -> T {
        try self.roundedUp(unitsPerSecond: 1000, attosecondsPerUnit: 1_000_000_000_000_000, as: T.self, name: name)
    }

    /// Whole seconds for a driver parameter, rounded up so a nonzero duration never becomes zero.
    ///
    /// - Throws: ``CassandraClient/Error/badParams(_:)`` if the duration is negative or does not fit `UInt32`.
    internal func driverSeconds(name: String) throws -> UInt32 {
        try self.roundedUp(
            unitsPerSecond: 1,
            attosecondsPerUnit: 1_000_000_000_000_000_000,
            as: UInt32.self,
            name: name
        )
    }

    private func roundedUp<T: FixedWidthInteger>(
        unitsPerSecond: Int64,
        attosecondsPerUnit: Int64,
        as: T.Type,
        name: String
    ) throws -> T {
        let (seconds, attoseconds) = self.components
        guard self >= .zero else {
            throw CassandraClient.Error.badParams("'\(name)' must not be negative, got \(self)")
        }
        var (units, overflow) = seconds.multipliedReportingOverflow(by: unitsPerSecond)
        let partial = attoseconds / attosecondsPerUnit + (attoseconds % attosecondsPerUnit == 0 ? 0 : 1)
        if !overflow {
            (units, overflow) = units.addingReportingOverflow(partial)
        }
        guard !overflow, let value = T(exactly: units) else {
            throw CassandraClient.Error.badParams("'\(name)' is out of range, got \(self)")
        }
        return value
    }
}

// MARK: - Renamed

extension CassandraClient.Configuration {
    @available(*, unavailable, message: "Use 'transportSecurity' with '.tls(_:)' instead.")
    public var ssl: TLS? {
        get { fatalError("unavailable") }
        set { fatalError("unavailable") }
    }

    @available(*, unavailable, renamed: "TLS")
    public typealias SSL = TLS

    @available(*, unavailable, renamed: "isSchemaMetadataEnabled")
    public var schema: Bool {
        get { fatalError("unavailable") }
        set { fatalError("unavailable") }
    }

    @available(*, unavailable, message: "Use 'prepareOnAllHosts' and 'prepareOnUpOrAddHost' instead.")
    public var prepareStrategy: Never? {
        get { fatalError("unavailable") }
        set { fatalError("unavailable") }
    }
}

extension CassandraClient.Configuration.TLS {
    @available(*, unavailable, renamed: "CertificateVerification")
    public typealias VerifyFlag = CertificateVerification

    @available(*, unavailable, renamed: "certificateVerification")
    public var verifyFlag: CertificateVerification {
        get { fatalError("unavailable") }
        set { fatalError("unavailable") }
    }

    @available(*, unavailable, message: "Use 'clientCredentials' instead.")
    public var cert: String? {
        get { fatalError("unavailable") }
        set { fatalError("unavailable") }
    }

    @available(*, unavailable, message: "Use 'clientCredentials' instead.")
    public var certificate: String? {
        get { fatalError("unavailable") }
        set { fatalError("unavailable") }
    }

    @available(*, unavailable, message: "Use 'clientCredentials' instead.")
    public var privateKey: (key: String, password: String)? {
        get { fatalError("unavailable") }
        set { fatalError("unavailable") }
    }
}

extension CassandraClient.Configuration.TLS.CertificateVerification {
    @available(*, unavailable, renamed: "noHostnameVerification")
    public static var peerCert: Self { fatalError("unavailable") }

    @available(*, unavailable, renamed: "ipAddressVerification")
    public static var peerIdentity: Self { fatalError("unavailable") }

    @available(*, unavailable, renamed: "fullVerification")
    public static var peerIdentityDNS: Self { fatalError("unavailable") }
}

extension CassandraClient {
    @available(*, unavailable, renamed: "CassandraClient.Batch.Kind")
    public typealias BatchType = Batch.Kind
}
