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

import XCTest

@testable import CassandraClient

/// Runs without a Cassandra server: UDT parameters are only bound by a session, so a batch
/// must reject them up front rather than send them unbound.
final class UDTBatchGuardTests: XCTestCase {
    func testBatchRejectsStatementWithUDTParameter() throws {
        let udt = CassandraClient.UDT(typeName: "address", fields: [("city", .string("Cupertino"))])
        let statement = try CassandraClient.Statement(
            query: "INSERT INTO people (id, address) VALUES (?, ?)",
            parameters: [.int32(1), .udt(udt)],
            options: .init(),
            encryptor: nil
        )
        var batch = try CassandraClient.Batch(configuration: .init(), resolver: nil)

        do {
            try batch.add(statement: statement)
            XCTFail("Expected badParams for a UDT parameter in a batch")
        } catch let error as CassandraClient.Error {
            XCTAssertEqual(error, CassandraClient.Error.badParams("UDT parameters are not supported in batches"))
        }
    }

    func testBatchRejectsStatementWithUDTSetParameter() throws {
        let udt = CassandraClient.UDT(typeName: "address", fields: [("city", .string("Cupertino"))])
        let statement = try CassandraClient.Statement(
            query: "INSERT INTO people (id, addresses) VALUES (?, ?)",
            parameters: [.int32(1), .udtSet([udt])],
            options: .init(),
            encryptor: nil
        )
        var batch = try CassandraClient.Batch(configuration: .init(), resolver: nil)

        do {
            try batch.add(statement: statement)
            XCTFail("Expected badParams for a UDT set parameter in a batch")
        } catch let error as CassandraClient.Error {
            XCTAssertEqual(error, CassandraClient.Error.badParams("UDT parameters are not supported in batches"))
        }
    }
}
