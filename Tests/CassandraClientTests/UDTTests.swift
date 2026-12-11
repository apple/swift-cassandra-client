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

import Foundation
import XCTest

@testable import CassandraClient

final class UDTTests: XCTestCase {
    var running: RunningClient!
    var cassandraClient: CassandraClient { self.running.client }

    override func setUp() async throws {
        try await super.setUp()

        let env = ProcessInfo.processInfo.environment
        let keyspace = env["CASSANDRA_KEYSPACE"] ?? "test"
        var configuration = CassandraClient.Configuration(
            contactPointsProvider: { callback in
                callback(.success([env["CASSANDRA_HOST"] ?? "127.0.0.1"]))
            },
            port: env["CASSANDRA_CQL_PORT"].flatMap(Int32.init) ?? 9042,
            protocolVersion: .v3
        )
        if let username = env["CASSANDRA_USER"], let password = env["CASSANDRA_PASSWORD"] {
            configuration.authenticator = CassandraClient.PasswordAuthenticator(
                username: username,
                password: password
            )
        }
        configuration.keyspace = keyspace
        configuration.requestTimeout = .milliseconds(24_000)
        configuration.connectTimeout = .milliseconds(10_000)

        try await createKeyspace(keyspace, configuration: configuration)
        self.running = RunningClient(configuration: configuration)
    }

    override func tearDown() async throws {
        try await super.tearDown()
        try await self.running?.stop()
        self.running = nil
    }

    private func uniqueSuffix() -> String {
        "\(DispatchTime.now().uptimeNanoseconds)"
    }

    private func makeType() async throws -> String {
        let typeName = "udt_test_\(self.uniqueSuffix())"
        try await self.cassandraClient.execute(
            "create type \(typeName) (a text, b int, c double, d boolean)"
        )
        return typeName
    }

    private static func value(a: String?, b: Int32, c: Double, d: Bool, typeName: String) -> CassandraClient.UDT {
        CassandraClient.UDT(
            typeName: typeName,
            fields: [
                ("a", a.map { .string($0) } ?? .null),
                ("b", .int32(b)),
                ("c", .double(c)),
                ("d", .bool(d)),
            ]
        )
    }

    func testListRoundtrip() async throws {
        let typeName = try await self.makeType()
        let tableName = "test_\(self.uniqueSuffix())"
        try await self.cassandraClient.execute(
            "create table \(tableName) (id uuid primary key, items list<frozen<\(typeName)>>)"
        )

        let id = UUID()
        let items = [
            Self.value(a: "first", b: 1, c: 1.5, d: true, typeName: typeName),
            Self.value(a: nil, b: 2, c: 2.5, d: false, typeName: typeName),
        ]
        try await self.cassandraClient.execute(
            "insert into \(tableName) (id, items) values (?, ?)",
            parameters: [.uuid(id), .udtArray(items)]
        )

        let rows = try await self.cassandraClient.query(
            "select items from \(tableName) where id = ?",
            parameters: [.uuid(id)]
        )
        let row = try XCTUnwrap(rows.first)
        let read = try XCTUnwrap(row.column("items")?.udtArray)

        XCTAssertEqual(read.count, 2)
        XCTAssertEqual(read[0].field("a")?.string, "first")
        XCTAssertEqual(read[0].field("b")?.int32, 1)
        XCTAssertEqual(read[0].field("c")?.double, 1.5)
        XCTAssertEqual(read[0].field("d")?.bool, true)
        XCTAssertNil(read[1].field("a")?.string)
        XCTAssertEqual(read[1].field("b")?.int32, 2)
    }

    func testScalarRoundtrip() async throws {
        let typeName = try await self.makeType()
        let tableName = "test_\(self.uniqueSuffix())"
        try await self.cassandraClient.execute(
            "create table \(tableName) (id uuid primary key, item frozen<\(typeName)>)"
        )

        let id = UUID()
        try await self.cassandraClient.execute(
            "insert into \(tableName) (id, item) values (?, ?)",
            parameters: [.uuid(id), .udt(Self.value(a: "solo", b: 7, c: 3.25, d: true, typeName: typeName))]
        )

        let rows = try await self.cassandraClient.query(
            "select item from \(tableName) where id = ?",
            parameters: [.uuid(id)]
        )
        let row = try XCTUnwrap(rows.first)

        XCTAssertEqual(row.column("item")?.field("a")?.string, "solo")
        XCTAssertEqual(row.column("item")?.field("b")?.int32, 7)
        XCTAssertEqual(row.column("item")?.field("c")?.double, 3.25)
        XCTAssertEqual(row.column("item")?.field("d")?.bool, true)
    }

    func testNullHandling() async throws {
        let typeName = try await self.makeType()
        let tableName = "test_\(self.uniqueSuffix())"
        try await self.cassandraClient.execute(
            "create table \(tableName) (id uuid primary key, item frozen<\(typeName)>, items list<frozen<\(typeName)>>)"
        )

        let id = UUID()
        try await self.cassandraClient.execute(
            "insert into \(tableName) (id) values (?)",
            parameters: [.uuid(id)]
        )

        let rows = try await self.cassandraClient.query(
            "select item, items from \(tableName) where id = ?",
            parameters: [.uuid(id)]
        )
        let row = try XCTUnwrap(rows.first)

        XCTAssertNil(row.column("item")?.field("a"))
        XCTAssertNil(row.column("items")?.udtArray)
    }

    func testMapRoundtrip() async throws {
        let typeName = try await self.makeType()
        let tableName = "test_\(self.uniqueSuffix())"
        try await self.cassandraClient.execute(
            "create table \(tableName) (id uuid primary key, items map<text, frozen<\(typeName)>>)"
        )

        let id = UUID()
        let items = [
            "one": Self.value(a: "x", b: 10, c: 1.0, d: false, typeName: typeName)
        ]
        try await self.cassandraClient.execute(
            "insert into \(tableName) (id, items) values (?, ?)",
            parameters: [.uuid(id), .stringUDTMap(items)]
        )

        let rows = try await self.cassandraClient.query(
            "select items from \(tableName) where id = ?",
            parameters: [.uuid(id)]
        )
        let row = try XCTUnwrap(rows.first)
        let read = try XCTUnwrap(row.column("items")?.stringUDTMap)

        XCTAssertEqual(read["one"]?.field("a")?.string, "x")
        XCTAssertEqual(read["one"]?.field("b")?.int32, 10)
    }

    func testUnknownTypeNameThrows() async throws {
        let typeName = try await self.makeType()
        let tableName = "test_\(self.uniqueSuffix())"
        try await self.cassandraClient.execute(
            "create table \(tableName) (id uuid primary key, items list<frozen<\(typeName)>>)"
        )

        // Built inside the autoclosure: a captured non-Sendable value can't be passed as `sending`.
        await assertThrowsErrorAsync(
            try await self.cassandraClient.execute(
                "insert into \(tableName) (id, items) values (?, ?)",
                parameters: [
                    .uuid(UUID()),
                    .udtArray([CassandraClient.UDT(typeName: "does_not_exist", fields: [("a", .string("x"))])]),
                ]
            )
        )
    }

    func testCodableDecode() async throws {
        struct Item: Codable, Equatable {
            let a: String?
            let b: Int32
            let c: Double
            let d: Bool
        }
        struct Model: Codable, Equatable {
            let id: UUID
            let items: [Item]
        }

        let typeName = try await self.makeType()
        let tableName = "test_\(self.uniqueSuffix())"
        try await self.cassandraClient.execute(
            "create table \(tableName) (id uuid primary key, items list<frozen<\(typeName)>>)"
        )

        let id = UUID()
        try await self.cassandraClient.execute(
            "insert into \(tableName) (id, items) values (?, ?)",
            parameters: [
                .uuid(id),
                .udtArray([
                    Self.value(a: "alpha", b: 1, c: 1.5, d: true, typeName: typeName),
                    Self.value(a: nil, b: 2, c: 2.5, d: false, typeName: typeName),
                ]),
            ]
        )

        let result: [Model] = try await self.cassandraClient.query(
            "select id, items from \(tableName) where id = ?",
            parameters: [.uuid(id)]
        )

        XCTAssertEqual(
            result,
            [
                Model(
                    id: id,
                    items: [
                        Item(a: "alpha", b: 1, c: 1.5, d: true),
                        Item(a: nil, b: 2, c: 2.5, d: false),
                    ]
                )
            ]
        )
    }

    func testDateFieldRoundtrip() async throws {
        let typeName = "udt_date_\(self.uniqueSuffix())"
        try await self.cassandraClient.execute(
            "create type \(typeName) (a text, when timestamp)"
        )
        let tableName = "test_\(self.uniqueSuffix())"
        try await self.cassandraClient.execute(
            "create table \(tableName) (id uuid primary key, item frozen<\(typeName)>)"
        )

        let id = UUID()
        let millis: Int64 = 1_700_000_000_000
        let when = Date(timeIntervalSince1970: Double(millis) / 1000.0)
        let udt = CassandraClient.UDT(
            typeName: typeName,
            fields: [("a", .string("dated")), ("when", .date(when))]
        )
        try await self.cassandraClient.execute(
            "insert into \(tableName) (id, item) values (?, ?)",
            parameters: [.uuid(id), .udt(udt)]
        )

        let rows = try await self.cassandraClient.query(
            "select item from \(tableName) where id = ?",
            parameters: [.uuid(id)]
        )
        let row = try XCTUnwrap(rows.first)

        XCTAssertEqual(row.column("item")?.field("a")?.string, "dated")
        XCTAssertEqual(row.column("item")?.field("when")?.timestamp, millis)
    }

    func testDecimalFieldRoundtrip() async throws {
        let typeName = "udt_decimal_\(self.uniqueSuffix())"
        try await self.cassandraClient.execute(
            "create type \(typeName) (a text, price decimal)"
        )
        let tableName = "test_\(self.uniqueSuffix())"
        try await self.cassandraClient.execute(
            "create table \(tableName) (id uuid primary key, item frozen<\(typeName)>)"
        )

        let id = UUID()
        let price = Decimal(string: "-12345.6789")!
        let udt = CassandraClient.UDT(
            typeName: typeName,
            fields: [("a", .string("priced")), ("price", .decimal(price))]
        )
        try await self.cassandraClient.execute(
            "insert into \(tableName) (id, item) values (?, ?)",
            parameters: [.uuid(id), .udt(udt)]
        )

        struct Item: Decodable {
            let a: String
            let price: Decimal
        }
        struct Row: Decodable {
            let item: Item
        }

        let rows = try await self.cassandraClient.query(
            "select item from \(tableName) where id = ?",
            parameters: [.uuid(id)]
        )
        let row = try XCTUnwrap(rows.first)
        XCTAssertEqual(row.column("item")?.field("price")?.decimal, price)

        let decoded: [Row] = try await self.cassandraClient.query(
            "select item from \(tableName) where id = ?",
            parameters: [.uuid(id)]
        )
        XCTAssertEqual(decoded.first?.item.price, price)
    }

    func testPreparedRoundtrip() async throws {
        let typeName = try await self.makeType()
        let tableName = "test_\(self.uniqueSuffix())"
        try await self.cassandraClient.execute(
            "create table \(tableName) (id uuid primary key, items list<frozen<\(typeName)>>)"
        )

        let id = UUID()
        let prepared = try await self.cassandraClient.prepare(
            "insert into \(tableName) (id, items) values (?, ?)"
        )
        _ = try await self.cassandraClient.execute(
            prepared: prepared,
            parameters: [.uuid(id), .udtArray([Self.value(a: "p", b: 9, c: 9.5, d: true, typeName: typeName)])]
        )

        let rows = try await self.cassandraClient.query(
            "select items from \(tableName) where id = ?",
            parameters: [.uuid(id)]
        )
        let read = try XCTUnwrap(try XCTUnwrap(rows.first).column("items")?.udtArray)
        XCTAssertEqual(read.first?.field("a")?.string, "p")
        XCTAssertEqual(read.first?.field("b")?.int32, 9)
    }

    /// `UDT` and `Statement.Value` are `Sendable`: built on one task, bound on another. This only
    /// compiles because both types are `Sendable`.
    func testUDTSentAcrossTasks() async throws {
        let typeName = try await self.makeType()
        let tableName = "test_\(self.uniqueSuffix())"
        try await self.cassandraClient.execute(
            "create table \(tableName) (id uuid primary key, item frozen<\(typeName)>)"
        )

        let id = UUID()
        let parameters: [CassandraClient.Statement.Value] = [
            .uuid(id), .udt(Self.value(a: "sent", b: 3, c: 0.5, d: false, typeName: typeName)),
        ]
        // Local snapshot: the test case itself is not `Sendable`.
        let client = self.cassandraClient
        try await Task.detached {
            try await client.execute("insert into \(tableName) (id, item) values (?, ?)", parameters: parameters)
        }.value

        let rows = try await self.cassandraClient.query(
            "select item from \(tableName) where id = ?",
            parameters: [.uuid(id)]
        )
        let row = try XCTUnwrap(rows.first)
        XCTAssertEqual(row.column("item")?.field("a")?.string, "sent")
        XCTAssertEqual(row.column("item")?.field("b")?.int32, 3)
    }

    /// `bytesUnsafe` copies the buffer when the `Value` is created, so the buffer may be
    /// overwritten and freed before the statement runs.
    func testBytesUnsafeCopiesAtCreation() async throws {
        let typeName = "udt_test_\(self.uniqueSuffix())"
        try await self.cassandraClient.execute("create type \(typeName) (data blob)")
        let tableName = "test_\(self.uniqueSuffix())"
        try await self.cassandraClient.execute(
            "create table \(tableName) (id uuid primary key, item frozen<\(typeName)>)"
        )

        let expected: [UInt8] = [0xDE, 0xAD, 0xBE, 0xEF]
        let buffer = UnsafeMutableBufferPointer<UInt8>.allocate(capacity: expected.count)
        _ = buffer.initialize(from: expected)
        let data = CassandraClient.Statement.Value.bytesUnsafe(UnsafeBufferPointer(buffer))
        buffer.update(repeating: 0)
        buffer.deallocate()

        let id = UUID()
        try await self.cassandraClient.execute(
            "insert into \(tableName) (id, item) values (?, ?)",
            parameters: [.uuid(id), .udt(CassandraClient.UDT(typeName: typeName, fields: [("data", data)]))]
        )

        let rows = try await self.cassandraClient.query(
            "select item from \(tableName) where id = ?",
            parameters: [.uuid(id)]
        )
        XCTAssertEqual(try XCTUnwrap(rows.first).column("item")?.field("data")?.bytes, expected)
    }
}
