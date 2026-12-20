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

import CassandraClient
import Foundation
import XCTest

final class StatementSetValueTests: XCTestCase {
    func testStatementAcceptsAllSetValueTypes() throws {
        let uuid = UUID()
        let statement = try CassandraClient.Statement(
            query: "INSERT INTO sets (a, b, c, d, e, f, g, h, i) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            parameters: [
                .int8Set([1, 2]),
                .int16Set([10, 20]),
                .int32Set([100, 200]),
                .int64Set([1000, 2000]),
                .float32Set([1.5, 2.5]),
                .doubleSet([3.5, 4.5]),
                .stringSet(["alpha", "beta"]),
                .uuidSet([uuid]),
                .decimalSet([Decimal(string: "12.34")!]),
            ]
        )
        XCTAssertTrue(statement.description.contains("stringSet"))
    }

    func testStatementAcceptsEmptySets() throws {
        _ = try CassandraClient.Statement(
            query: "INSERT INTO sets (a, b) VALUES (?, ?)",
            parameters: [
                .stringSet([]),
                .uuidSet([]),
            ]
        )
    }
}
