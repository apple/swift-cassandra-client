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

import Foundation
import SwiftASN1
import Testing
import X509

@testable import Cassandra

struct ConfigurationRedactionTests {
    /// The password and the private key's DER bytes, as base64 and hex: the forms a reflection of the key
    /// would print.
    private static func secrets(for identity: TLSTestIdentity) throws -> [String] {
        let der = try identity.privateKey.serializeAsPEM().derBytes
        return [
            "user-password",
            Data(der).base64EncodedString(),
            der.map { String(format: "%02x", $0) }.joined(),
        ]
    }

    private func makeConfiguration(identity: TLSTestIdentity) throws -> CassandraClient.Configuration {
        var configuration = CassandraClient.Configuration(
            contactPointsProvider: { $0(.success(["localhost"])) },
            port: 9042,
            protocolVersion: .v4
        )
        configuration.authenticator = CassandraClient.PasswordAuthenticator(
            username: "user",
            password: "user-password"
        )
        configuration.transportSecurity = .tls(
            CassandraClient.Configuration.TLS(
                trustedCertificates: [],
                clientCredentials: try .init(
                    certificateChain: [identity.certificate],
                    privateKey: identity.privateKey
                )
            )
        )
        return configuration
    }

    /// Every printing path — `description`, `debugDescription` and the `Mirror` that `dump(_:)` walks —
    /// leaves out the passwords and the private key.
    @Test
    func configurationRedactsSecrets() throws {
        let identity = try TLSTestIdentity()
        let configuration = try self.makeConfiguration(identity: identity)
        var dumped = ""
        dump(configuration, to: &dumped)
        for rendered in [String(describing: configuration), String(reflecting: configuration), dumped] {
            for secret in try Self.secrets(for: identity) {
                #expect(!rendered.contains(secret), "\(secret) in \(rendered)")
            }
        }
    }

    @Test
    func valuesPrintByName() {
        let configuration = CassandraClient.Configuration(
            contactPoints: ["localhost"],
            port: 9042,
            protocolVersion: .v4
        )
        var dumped = ""
        dump(configuration, to: &dumped)
        #expect(String(describing: configuration).contains("protocolVersion: v4"))
        #expect(dumped.contains("protocolVersion: v4"))
        #expect(CassandraClient.Configuration.SpeculativeExecutionPolicy.disabled.description == "disabled")
    }

    @Test
    func tlsRedactsSecrets() throws {
        let identity = try TLSTestIdentity()
        let tls = try #require(try self.makeConfiguration(identity: identity).transportSecurity.tls)
        var dumped = ""
        dump(tls, to: &dumped)
        for rendered in [String(describing: tls), String(reflecting: tls), dumped] {
            for secret in try Self.secrets(for: identity) {
                #expect(!rendered.contains(secret), "\(secret) in \(rendered)")
            }
        }
    }

    @Test
    func clientCredentialsRedactSecrets() throws {
        let identity = try TLSTestIdentity()
        let credentials = try #require(
            try self.makeConfiguration(identity: identity).transportSecurity.tls?.clientCredentials
        )
        var dumped = ""
        dump(credentials, to: &dumped)
        for rendered in [String(describing: credentials), String(reflecting: credentials), dumped] {
            for secret in try Self.secrets(for: identity) {
                #expect(!rendered.contains(secret), "\(secret) in \(rendered)")
            }
        }
    }

    @Test
    func passwordAuthenticatorRedactsPassword() {
        let authenticator = CassandraClient.PasswordAuthenticator(username: "user", password: "user-password")
        var dumped = ""
        dump(authenticator, to: &dumped)
        for rendered in [String(describing: authenticator), String(reflecting: authenticator), dumped] {
            #expect(!rendered.contains("user-password"), "password in \(rendered)")
            #expect(rendered.contains("user"))
        }
    }

    /// The built-in authenticator still answers the SASL PLAIN handshake if driven through the callbacks.
    @Test
    func passwordAuthenticatorInitialResponseIsSASLPlain() throws {
        let authenticator = CassandraClient.PasswordAuthenticator(username: "u", password: "p")
        #expect(try authenticator.initialResponse() == [0x00, UInt8(ascii: "u"), 0x00, UInt8(ascii: "p")])
    }
}
