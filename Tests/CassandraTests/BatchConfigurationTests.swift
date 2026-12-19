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

import Cassandra
import Foundation
import XCTest

final class BatchConfigurationTests: XCTestCase {
    func testInitializerCarriesEachOption() {
        let timestamp = Date(timeIntervalSince1970: 1_700_000_000)
        let configuration = CassandraClient.Batch.Configuration(
            type: .unlogged,
            consistency: .quorum,
            serialConsistency: .localSerial,
            timestamp: timestamp,
            requestTimeout: .seconds(2),
            isIdempotent: true,
            tracing: true,
            keyspace: "other_keyspace"
        )
        XCTAssertEqual(configuration.type, .unlogged)
        XCTAssertEqual(configuration.consistency, .quorum)
        XCTAssertEqual(configuration.serialConsistency, .localSerial)
        XCTAssertEqual(configuration.timestamp, timestamp)
        XCTAssertEqual(configuration.requestTimeout, .seconds(2))
        XCTAssertTrue(configuration.isIdempotent)
        XCTAssertTrue(configuration.tracing)
        XCTAssertEqual(configuration.keyspace, "other_keyspace")
    }

    func testInitializerDefaults() {
        let configuration = CassandraClient.Batch.Configuration()
        XCTAssertEqual(configuration.type, .logged)
        XCTAssertNil(configuration.consistency)
        XCTAssertNil(configuration.serialConsistency)
        XCTAssertNil(configuration.timestamp)
        XCTAssertNil(configuration.requestTimeout)
        XCTAssertFalse(configuration.isIdempotent)
        XCTAssertFalse(configuration.tracing)
        XCTAssertNil(configuration.keyspace)
    }

    func testInitializerWithTypeKeepsOtherDefaults() {
        let configuration = CassandraClient.Batch.Configuration(type: .counter)
        XCTAssertEqual(configuration.type, .counter)
        XCTAssertNil(configuration.consistency)
        XCTAssertNil(configuration.serialConsistency)
        XCTAssertNil(configuration.timestamp)
        XCTAssertNil(configuration.requestTimeout)
        XCTAssertFalse(configuration.isIdempotent)
        XCTAssertFalse(configuration.tracing)
        XCTAssertNil(configuration.keyspace)
    }
}
