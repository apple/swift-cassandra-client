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

import Crypto
import Foundation
import SwiftASN1
import X509

/// A self-signed certificate and its private key, generated per call so no key material is committed.
struct TLSTestIdentity {
    let certificate: X509.Certificate
    let certificatePEM: String
    let privateKey: X509.Certificate.PrivateKey
    /// PKCS#8 PEM, not encrypted.
    let privateKeyPEM: String

    init(commonName: String = "test") throws {
        let key = P256.Signing.PrivateKey()
        let certificateKey = Certificate.PrivateKey(key)
        let name = try DistinguishedName { CommonName(commonName) }
        let now = Date()
        self.certificate = try Certificate(
            version: .v3,
            serialNumber: Certificate.SerialNumber(),
            publicKey: certificateKey.publicKey,
            notValidBefore: now.addingTimeInterval(-3600),
            notValidAfter: now.addingTimeInterval(3600),
            issuer: name,
            subject: name,
            signatureAlgorithm: .ecdsaWithSHA256,
            extensions: Certificate.Extensions(),
            issuerPrivateKey: certificateKey
        )
        self.privateKey = certificateKey
        self.certificatePEM = try self.certificate.serializeAsPEM().pemString
        self.privateKeyPEM = key.pemRepresentation
    }
}
