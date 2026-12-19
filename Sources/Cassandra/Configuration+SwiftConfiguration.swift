//===----------------------------------------------------------------------===//
//
// This source file is part of the Swift Cassandra Client open source project
//
// Copyright (c) 2026 Apple Inc. and the Swift Cassandra Client project authors
// Licensed under Apache License v2.0
//
// See LICENSE.txt for license information
// See CONTRIBUTORS.txt for the list of Swift Cassandra Client project authors
//
// SPDX-License-Identifier: Apache-2.0
//
//===----------------------------------------------------------------------===//

import Configuration
import Logging
internal import SwiftASN1
import X509

extension CassandraClient.Configuration {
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
    /// A custom ``authenticator``, ``encryptor`` and ``encryptionSchemas`` cannot be expressed in
    /// configuration and must be set in code.
    ///
    /// - Throws: If a value is out of range or is not one of the accepted values for its key, a required key is
    ///   missing, or a replaced key is set. `contactPoints` is
    ///   validated here too, but because it is re-read it can also fail later, via the callback passed to ``contactPointsProvider``.
    ///
    /// - Parameters:
    ///   - configReader: The reader to read configuration from.
    public init(configReader: ConfigReader) throws {
        // Read once here so a malformed list is a configuration error at init rather than a connect-time
        // failure. The value is deliberately discarded: the provider below re-reads on every cluster
        // creation so that a reloading provider's new seeds take effect without a process restart.
        _ = try Self.contactPoints(from: configReader)

        let (port, protocolVersion) = try Self.portAndProtocolVersion(from: configReader)
        self.init(
            contactPointsProvider: { callback in
                // A re-read that no longer validates fails the connection rather than falling back to the
                // seeds from init: silently connecting with stale seeds is far harder to diagnose.
                callback(Result { try Self.contactPoints(from: configReader) })
            },
            port: port,
            protocolVersion: protocolVersion
        )

        try self.read(from: configReader, logger: Logger.current)
    }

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
    public init(
        configReader: ConfigReader,
        contactPointsProvider:
            @escaping @Sendable (@escaping @Sendable (Result<ContactPoints, Swift.Error>) -> Void) ->
            Void
    ) throws {
        let logger = Logger.current
        if configReader.stringArray(forKey: "contactPoints") != nil {
            logger.warning(
                "'contactPoints' is set but the contact points are supplied in code, so the key is ignored.",
                metadata: [
                    CassandraClient.ConfigurationLogKey.ignoredKeys: .string("contactPoints")
                ]
            )
        }

        let (port, protocolVersion) = try Self.portAndProtocolVersion(from: configReader)
        self.init(
            contactPointsProvider: contactPointsProvider,
            port: port,
            protocolVersion: protocolVersion
        )

        try self.read(from: configReader, logger: logger)
    }

    /// Reads and validates `port` and `protocolVersion`, which the designated initializer requires up front.
    ///
    /// - Throws: If either value is out of range, or `protocolVersion` is one the driver rejects.
    private static func portAndProtocolVersion(
        from configReader: ConfigReader
    ) throws -> (port: Int32, protocolVersion: ProtocolVersion) {
        let rawPort = configReader.int(forKey: "port", default: 9042)
        guard let port = Int32(exactly: rawPort), (1...65535).contains(port) else {
            throw CassandraClient.ConfigurationError(
                message: "'port' must be between 1 and 65535, got \(rawPort)"
            )
        }

        // The driver accepts only these two: 1 and 2 are below its lowest supported version and 5 is
        // beta-only, so all three would fail at cluster creation.
        let supportedProtocolVersions: [ProtocolVersion] = [.v3, .v4]
        let rawProtocolVersion = configReader.int(forKey: "protocolVersion", default: 4)
        guard let protocolVersion = Int32(exactly: rawProtocolVersion).flatMap(ProtocolVersion.init(rawValue:)),
            supportedProtocolVersions.contains(protocolVersion)
        else {
            let valids = supportedProtocolVersions.map(\.rawValue.description).joined(separator: ", ")
            throw CassandraClient.ConfigurationError(
                message: "'protocolVersion' \(rawProtocolVersion) is invalid. Valid values: \(valids)"
            )
        }

        return (port, protocolVersion)
    }

    /// Reads every property other than the contact points, `port` and `protocolVersion`, which each
    /// initializer handles itself.
    private mutating func read(from configReader: ConfigReader, logger: Logger) throws {
        try Self.rejectReplacedKeys(in: configReader)

        let username = configReader.string(forKey: "username")
        let password = configReader.string(forKey: "password", isSecret: true)
        switch (username, password) {
        case (let username?, let password?):
            self.authenticator = CassandraClient.PasswordAuthenticator(username: username, password: password)
        case (nil, nil):
            break
        default:
            throw CassandraClient.ConfigurationError(message: "'username' and 'password' must be set together")
        }
        self.keyspace = configReader.string(forKey: "keyspace")

        self.numIOThreads = try configReader.uint32(forKey: "numIOThreads")
        self.connectTimeout = try configReader.milliseconds(forKey: "connectTimeoutMillis")
        self.requestTimeout = try configReader.milliseconds(forKey: "requestTimeoutMillis")
        self.resolveTimeout = try configReader.milliseconds(forKey: "resolveTimeoutMillis")

        self.slowQueryThreshold = try configReader.milliseconds(forKey: "slowQueryThresholdMillis")
        if let value = configReader.bool(forKey: "logBoundValues") {
            self.logBoundValues = value
        }

        self.coreConnectionsPerHost = try configReader.uint32(forKey: "coreConnectionsPerHost")
        if let value = configReader.bool(forKey: "tcpNodelay") {
            self.tcpNodelay = value
        }
        if let value = configReader.bool(forKey: "tcpKeepalive") {
            self.tcpKeepalive = value
        }
        if let value = try configReader.seconds(forKey: "tcpKeepaliveDelaySeconds") {
            self.tcpKeepaliveDelay = value
        }
        self.connectionHeartbeatInterval = try configReader.seconds(forKey: "connectionHeartbeatIntervalSeconds")
        self.connectionIdleTimeout = try configReader.seconds(forKey: "connectionIdleTimeoutSeconds")

        if let value = configReader.bool(forKey: "isSchemaMetadataEnabled") {
            self.isSchemaMetadataEnabled = value
        }
        if let value = configReader.bool(forKey: "hostnameResolution") {
            self.hostnameResolution = value
        }
        if let value = configReader.bool(forKey: "randomizedContactPoints") {
            self.randomizedContactPoints = value
        }
        if let value = configReader.bool(forKey: "isNoCompactEnabled") {
            self.isNoCompactEnabled = value
        }
        if let value = configReader.bool(forKey: "prepareOnAllHosts") {
            self.prepareOnAllHosts = value
        }
        if let value = configReader.bool(forKey: "prepareOnUpOrAddHost") {
            self.prepareOnUpOrAddHost = value
        }

        self.consistency = try configReader.string(forKey: "consistency")
        self.serialConsistency = try configReader.string(forKey: "serialConsistency")

        if let value = try configReader.milliseconds(forKey: "metricsPollIntervalMillis") {
            self.metricsPollInterval = value
        }
        self.metricsSessionName = configReader.string(forKey: "metricsSessionName")

        let tlsConfigReader = configReader.scoped(to: "tls")
        if let tls = try TLS(configReader: tlsConfigReader) {
            self.transportSecurity = .tls(tls)
        } else {
            TLS.warnAboutIgnoredKeys(
                configReader: tlsConfigReader,
                logger: logger
            )
        }
        if let strategy = try LoadBalancingStrategy(
            configReader: configReader.scoped(to: "loadBalancingStrategy")
        ) {
            self.loadBalancingStrategy = strategy
        }
        if let policy = try SpeculativeExecutionPolicy(
            configReader: configReader.scoped(to: "speculativeExecutionPolicy")
        ) {
            self.speculativeExecutionPolicy = policy
        }
    }

    /// Throws if a replaced key is set, naming its replacement. Reading it as unset instead would
    /// change behaviour without notice — an old `compact` value, for one, now means the opposite.
    private static func rejectReplacedKeys(in configReader: ConfigReader) throws {
        let replaced: [(key: ConfigKey, isSecret: Bool, message: String)] = [
            ("schema", false, "'schema' was renamed to 'isSchemaMetadataEnabled'"),
            (
                "compact", false,
                "'compact' was replaced by 'isNoCompactEnabled', which takes the opposite value"
            ),
            (
                "connectionHeartbeatInterval", false,
                "'connectionHeartbeatInterval' was renamed to 'connectionHeartbeatIntervalSeconds'"
            ),
            (
                "connectionIdleTimeout", false,
                "'connectionIdleTimeout' was renamed to 'connectionIdleTimeoutSeconds'"
            ),
            ("ssl.enabled", false, "'ssl.enabled' was renamed to 'tls.enabled'"),
            ("ssl.trustedCertificates", false, "'ssl.trustedCertificates' was renamed to 'tls.trustedCertificates'"),
            (
                "ssl.certificateVerification", false,
                "'ssl.certificateVerification' was renamed to 'tls.certificateVerification'"
            ),
            ("ssl.certificate", false, "'ssl.certificate' was renamed to 'tls.certificate'"),
            ("ssl.privateKey", true, "'ssl.privateKey' was renamed to 'tls.privateKey'"),
            (
                "ssl.privateKeyPassword", true,
                "'ssl.privateKeyPassword' is not supported; decrypt 'tls.privateKey' and set only that"
            ),
            (
                "ssl.verifyFlag", false,
                "'ssl.verifyFlag' was renamed to 'tls.certificateVerification', with renamed values"
            ),
            ("ssl.cert", false, "'ssl.cert' was renamed to 'tls.certificate'"),
            (
                "prepareStrategy", false,
                "'prepareStrategy' was replaced by the bool keys 'prepareOnAllHosts' and 'prepareOnUpOrAddHost'"
            ),
            (
                "metricsEnabled", false,
                "'metricsEnabled' was removed; the poller runs when a metrics backend is bootstrapped, and 'metricsPollIntervalMillis' set to 0 turns it off"
            ),
        ]
        for entry in replaced where configReader.hasValue(forKey: entry.key, isSecret: entry.isSecret) {
            throw CassandraClient.ConfigurationError(message: entry.message)
        }
    }

    /// Reads and validates `contactPoints`.
    ///
    /// - Throws: If the list is empty or holds a blank entry, or the key is missing.
    private static func contactPoints(from configReader: ConfigReader) throws -> ContactPoints {
        let contactPoints = try configReader.requiredStringArray(forKey: "contactPoints")
        guard !contactPoints.isEmpty else {
            throw CassandraClient.ConfigurationError(message: "'contactPoints' must not be empty")
        }
        // A blank contact point is how the driver is told to *clear* its contact points, so it would
        // silently discard the rest of the list rather than fail.
        if let index = contactPoints.firstIndex(where: { $0.allSatisfy(\.isWhitespace) }) {
            throw CassandraClient.ConfigurationError(
                message: "'contactPoints' entry at index \(index) must not be blank"
            )
        }
        return contactPoints
    }
}

extension CassandraClient.Configuration.TLS {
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
    public init?(configReader: ConfigReader) throws {
        guard configReader.bool(forKey: "enabled", default: false) else {
            return nil
        }
        var trustedCertificates: [X509.Certificate] = []
        if let entries = configReader.stringArray(forKey: "trustedCertificates") {
            trustedCertificates = try entries.enumerated().flatMap { index, entry in
                try Self.certificates(fromPEM: entry, key: "trustedCertificates[\(index)]")
            }
        }
        var certificateVerification = CertificateVerification.ipAddressVerification
        if let name = configReader.string(forKey: "certificateVerification") {
            guard let verification = CertificateVerificationName(rawValue: name) else {
                let valids = CertificateVerificationName.allCases.map(\.rawValue).joined(separator: ", ")
                throw CassandraClient.ConfigurationError(
                    message: "'certificateVerification' \(name) is invalid. Valid values: \(valids)"
                )
            }
            certificateVerification = CertificateVerification(verification)
        }

        if configReader.string(forKey: "privateKeyPassword", isSecret: true) != nil {
            throw CassandraClient.ConfigurationError(
                message: "'privateKeyPassword' is not supported; decrypt 'privateKey' and set only that"
            )
        }
        let certificate = configReader.string(forKey: "certificate")
        let privateKey = configReader.string(forKey: "privateKey", isSecret: true)
        let clientCredentials: ClientCredentials?
        switch (certificate, privateKey) {
        case (let certificate?, let privateKey?):
            clientCredentials = try ClientCredentials(
                certificateChain: try Self.certificates(fromPEM: certificate, key: "certificate"),
                privateKey: try Self.privateKey(fromPEM: privateKey)
            )
        case (nil, nil):
            clientCredentials = nil
        default:
            throw CassandraClient.ConfigurationError(
                message: "'certificate' and 'privateKey' must be set together"
            )
        }
        self.init(
            trustedCertificates: trustedCertificates,
            certificateVerification: certificateVerification,
            clientCredentials: clientCredentials
        )
    }

    /// Whether a PEM private key is encrypted, from its first line or its `Proc-Type` header. Only whole lines
    /// are matched, so a header value that merely contains the word does not count.
    private static func isEncryptedPEM(_ pem: String) -> Bool {
        pem.split(whereSeparator: \.isNewline).contains {
            let line = $0.drop(while: { $0 == " " || $0 == "\t" })
            return line.hasPrefix("-----BEGIN ENCRYPTED PRIVATE KEY-----")
                || (line.hasPrefix("Proc-Type:") && line.contains("ENCRYPTED"))
        }
    }

    /// Reads the private key in a PEM string.
    ///
    /// The error never includes the parser's message, which could echo key material.
    private static func privateKey(fromPEM pem: String) throws -> X509.Certificate.PrivateKey {
        if Self.isEncryptedPEM(pem) {
            throw CassandraClient.ConfigurationError(
                message: "'privateKey' is encrypted; decrypt it first, because a password is not supported"
            )
        }
        do {
            return try X509.Certificate.PrivateKey(pemEncoded: Self.normalizedPEM(pem))
        } catch {
            throw CassandraClient.ConfigurationError(message: "'privateKey' is not a valid PEM encoded private key")
        }
    }

    /// The text with trailing whitespace trimmed from each line. The driver ignores it, and the PEM parser
    /// does not. CRLF endings are trimmed the same way.
    private static func normalizedPEM(_ pem: String) -> String {
        pem.split(omittingEmptySubsequences: false, whereSeparator: \.isNewline)
            .map { line in String(line.reversed().drop(while: { $0 == " " || $0 == "\t" || $0 == "\r" }).reversed()) }
            .joined(separator: "\n")
    }

    /// Reads every certificate in a PEM string, in order.
    private static func certificates(fromPEM pem: String, key: String) throws -> [X509.Certificate] {
        do {
            let certificates = try PEMDocument.parseMultiple(pemString: Self.normalizedPEM(pem)).map {
                try X509.Certificate(pemDocument: $0)
            }
            guard !certificates.isEmpty else {
                throw CassandraClient.ConfigurationError(message: "'\(key)' holds no valid PEM encoded certificate")
            }
            return certificates
        } catch let error as CassandraClient.ConfigurationError {
            throw error
        } catch {
            throw CassandraClient.ConfigurationError(
                message: "'\(key)' is not a valid PEM encoded certificate: \(error)"
            )
        }
    }

    /// Warns about TLS keys that are set but ignored because TLS is not enabled.
    ///
    /// Configuring certificates and then connecting in plain text is potentially a mistake, so we should make the user aware
    internal static func warnAboutIgnoredKeys(configReader: ConfigReader, logger: Logger) {
        var ignoredKeys: [String] = []
        if configReader.stringArray(forKey: "trustedCertificates") != nil {
            ignoredKeys.append("trustedCertificates")
        }
        if configReader.string(forKey: "certificateVerification") != nil {
            ignoredKeys.append("certificateVerification")
        }
        if configReader.string(forKey: "certificate") != nil {
            ignoredKeys.append("certificate")
        }
        if configReader.string(forKey: "privateKey", isSecret: true) != nil {
            ignoredKeys.append("privateKey")
        }
        if configReader.string(forKey: "privateKeyPassword", isSecret: true) != nil {
            ignoredKeys.append("privateKeyPassword")
        }
        guard !ignoredKeys.isEmpty else {
            return
        }
        logger.warning(
            "TLS properties are set but 'tls.enabled' is not true, so they are ignored.",
            metadata: [
                CassandraClient.ConfigurationLogKey.ignoredKeys: .string(
                    ignoredKeys.map { "tls.\($0)" }.joined(separator: ", ")
                )
            ]
        )
    }
}

extension CassandraClient.Configuration.TLS {
    /// The accepted values of the `certificateVerification` key.
    fileprivate enum CertificateVerificationName: String, CaseIterable {
        case none
        case noHostnameVerification
        case ipAddressVerification
        case fullVerification
    }
}

extension CassandraClient.Configuration.TLS.CertificateVerification {
    fileprivate init(_ name: CassandraClient.Configuration.TLS.CertificateVerificationName) {
        switch name {
        case .none: self = .none
        case .noHostnameVerification: self = .noHostnameVerification
        case .ipAddressVerification: self = .ipAddressVerification
        case .fullVerification: self = .fullVerification
        }
    }
}

extension CassandraClient.Configuration.LoadBalancingStrategy {
    /// Initializes a load balancing strategy from a `ConfigReader`.
    ///
    /// ## Configuration keys:
    /// - `strategy` (string, optional): The strategy to use, either "roundRobin" or "dataCenterAware". If
    ///   absent, the initializer returns `nil`.
    /// - `localDataCenter` (string, optional): Local data center name. Only supported by the "dataCenterAware" strategy.
    ///
    /// - Throws: If `strategy` is not one of the accepted values, or `localDataCenter` is set for the "roundRobin" strategy.
    public init?(configReader: ConfigReader) throws {
        guard let strategy = configReader.string(forKey: "strategy") else {
            return nil
        }
        let localDataCenter = configReader.string(forKey: "localDataCenter")
        switch strategy {
        case "roundRobin":
            guard localDataCenter == nil else {
                throw CassandraClient.ConfigurationError(
                    message:
                        "'loadBalancingStrategy.localDataCenter' is not supported by the roundRobin strategy"
                )
            }
            self = .roundRobin()
        case "dataCenterAware":
            self = .dataCenterAware(.init(localDataCenter: localDataCenter))
        default:
            throw CassandraClient.ConfigurationError(
                message: "'loadBalancingStrategy.strategy' is not a valid strategy: \(strategy)"
            )
        }
    }
}

extension CassandraClient.Configuration.SpeculativeExecutionPolicy {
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
    public init?(configReader: ConfigReader) throws {
        guard let policy = configReader.string(forKey: "policy") else {
            return nil
        }
        switch policy {
        case "constant":
            let delayMillis = try configReader.requiredInt(forKey: "delayMillis")
            guard delayMillis >= 0 else {
                throw CassandraClient.ConfigurationError(
                    message:
                        "'speculativeExecutionPolicy.delayMillis' must not be negative, got \(delayMillis)"
                )
            }
            let maxExecutions = try configReader.requiredInt32(forKey: "maxExecutions")
            guard maxExecutions >= 0 else {
                throw CassandraClient.ConfigurationError(
                    message: "'speculativeExecutionPolicy.maxExecutions' must not be negative, got \(maxExecutions)"
                )
            }
            self = .constant(delay: .milliseconds(delayMillis), maxExecutions: maxExecutions)
        case "disabled":
            self = .disabled
        default:
            throw CassandraClient.ConfigurationError(
                message: "'speculativeExecutionPolicy.policy' is not a valid policy: \(policy)"
            )
        }
    }
}

extension ConfigReader {
    fileprivate func uint32(forKey key: ConfigKey) throws -> UInt32? {
        guard let value = self.int(forKey: key) else {
            return nil
        }
        return try Self.narrow(value, to: UInt32.self, forKey: key)
    }

    fileprivate func milliseconds(forKey key: ConfigKey) throws -> Duration? {
        try self.uint32(forKey: key).map { .milliseconds($0) }
    }

    fileprivate func seconds(forKey key: ConfigKey) throws -> Duration? {
        try self.uint32(forKey: key).map { .seconds($0) }
    }

    /// Whether the key holds a value of any type this package reads.
    fileprivate func hasValue(forKey key: ConfigKey, isSecret: Bool) -> Bool {
        self.string(forKey: key, isSecret: isSecret) != nil || self.bool(forKey: key, isSecret: isSecret) != nil
            || self.int(forKey: key, isSecret: isSecret) != nil
            || self.stringArray(forKey: key, isSecret: isSecret) != nil
    }

    fileprivate func requiredInt32(forKey key: ConfigKey) throws -> Int32 {
        try Self.narrow(self.requiredInt(forKey: key), to: Int32.self, forKey: key)
    }

    private static func narrow<Value: FixedWidthInteger>(
        _ value: Int,
        to: Value.Type,
        forKey key: ConfigKey
    ) throws -> Value {
        guard let narrowed = Value(exactly: value) else {
            throw CassandraClient.ConfigurationError(
                message: "'\(key)' must be between \(Value.min) and \(Value.max), got \(value)"
            )
        }
        return narrowed
    }

    fileprivate func string<T: RawRepresentable>(
        forKey key: ConfigKey,
        asOrThrow: T.Type = T.self
    ) throws -> T? where T.RawValue == String {
        guard let string = self.string(forKey: key) else {
            return nil  // Value doesn't exist, fine
        }
        // Value does exist, must be valid
        guard let value = T(rawValue: string) else {
            throw CassandraClient.ConfigurationError(
                message: "'\(key)' is not a valid \(T.self): \(string)"
            )
        }
        return value
    }
}
