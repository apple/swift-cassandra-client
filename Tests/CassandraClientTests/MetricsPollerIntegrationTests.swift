//===----------------------------------------------------------------------===//
//
// This source file is part of the Swift Cassandra Client open source project
//
// Copyright (c) 2022-2025 Apple Inc. and the Swift Cassandra Client project authors
// Licensed under Apache License v2.0
//
// See LICENSE.txt for license information
// See CONTRIBUTORS.txt for the list of Swift Cassandra Client project authors
//
// SPDX-License-Identifier: Apache-2.0
//
//===----------------------------------------------------------------------===//

import Foundation
import Metrics
import MetricsTestKit
import XCTest

@testable import CassandraClient

/// Integration tests for the metrics poller. Require a live cluster (`CASSANDRA_HOST`).
final class MetricsPollerIntegrationTests: XCTestCase {
    private var testMetrics: TestMetrics { MetricsTestSupport.testMetrics }
    private let connectionsTotal = "cassandra.connections.total"

    override func setUp() {
        super.setUp()
        MetricsTestSupport.bootstrap()
        self.testMetrics.reset()
    }

    /// Base configuration pointed at the test cluster; callers set the metrics knobs.
    private func makeConfiguration() -> CassandraClient.Configuration {
        let env = ProcessInfo.processInfo.environment
        var configuration = CassandraClient.Configuration(
            contactPointsProvider: { callback in
                callback(.success([env["CASSANDRA_HOST"] ?? "127.0.0.1"]))
            },
            port: env["CASSANDRA_CQL_PORT"].flatMap(Int32.init) ?? 9042,
            protocolVersion: .v3
        )
        if let username = env["CASSANDRA_USER"], let password = env["CASSANDRA_PASSWORD"] {
            configuration.authenticator = CassandraClient.PasswordAuthenticator(username: username, password: password)
        }
        configuration.connectTimeout = .milliseconds(10_000)
        configuration.requestTimeout = .milliseconds(24_000)
        return configuration
    }

    /// Poll `testMetrics` until the named meter has a recorded value (i.e. the poller ticked), or
    /// time out. Waiting for a value — not merely the handle — matters because `SnapshotGauges`
    /// pre-creates every `Meter` at poller start, so the handle exists before the first tick's `set`.
    private func waitForMeter(
        _ label: String,
        dimensions: [(String, String)],
        timeout: TimeInterval = 5
    ) async throws -> TestMeter? {
        let deadline = Date().addingTimeInterval(timeout)
        while Date() < deadline {
            if let meter = try? self.testMetrics.expectMeter(label, dimensions),
                meter.lastValue != nil
            {
                return meter
            }
            try await Task.sleep(for: .milliseconds(20))
        }
        return nil
    }

    // The poller ticks and bridges the driver snapshot onto the gauges.
    func testPollerRecordsSnapshotGauges() async throws {
        let session = "v2"
        let dims = [("session", session)]
        var configuration = self.makeConfiguration()
        configuration.metricsPollInterval = .milliseconds(100)
        configuration.metricsSessionName = session

        try await CassandraClient.withClient(configuration: configuration) { client in
            // Force a connect + a real request so the driver has latency to report.
            _ = try await client.query("select release_version from system.local")

            // Wait until the poller has ticked at least once.
            let meter = try await self.waitForMeter(self.connectionsTotal, dimensions: dims)
            let total = try XCTUnwrap(meter)
            XCTAssertGreaterThan(try XCTUnwrap(total.lastValue), 0)

            // Gauges must match a same-moment snapshot; retry to skip a request landing between reads.
            let deadline = Date().addingTimeInterval(5)
            var lastMismatch: String?
            repeat {
                let snapshot = client.defaultSession.getMetrics()
                let expected = CassandraClient.MetricsMapping.gaugeValues(from: snapshot)
                lastMismatch =
                    expected.first { pair in
                        let recorded = (try? self.testMetrics.expectMeter(pair.name, dims))?.lastValue
                        return recorded.map { UInt($0) } != pair.value
                    }?.name
                if lastMismatch == nil { return }
                try await Task.sleep(for: .milliseconds(20))
            } while Date() < deadline
            XCTFail(
                "gauges never matched a same-moment session snapshot; last mismatch: \(lastMismatch ?? "?")"
            )
        }
    }

    // No gauge is recorded once `run()` has shut the client down.
    func testShutdownStopsPoller() async throws {
        let session = "v3"
        let dims = [("session", session)]
        var configuration = self.makeConfiguration()
        configuration.metricsPollInterval = .milliseconds(50)
        configuration.metricsSessionName = session

        let running = RunningClient(configuration: configuration)
        do {
            _ = try await running.client.query("select release_version from system.local")
            let polled = try await self.waitForMeter(self.connectionsTotal, dimensions: dims)
            let meter = try XCTUnwrap(polled)

            // `run()` returns only after the client has shut down, so no request is left to race the close.
            try await running.stop()

            // No tick after shutdown: the recorded-values count must stay put across several intervals.
            let countAfterShutdown = meter.values.count
            try await Task.sleep(for: .milliseconds(500))
            XCTAssertEqual(meter.values.count, countAfterShutdown)
        } catch {
            try? await running.stop()
            throw error
        }
    }

    // With a nil interval the poller is off and no gauge series are created for the session.
    func testNilIntervalDisablesPoller() async throws {
        try await self.assertIntervalDisablesPoller(nil, session: "v4")
    }

    // A zero or negative interval turns the poller off too.
    func testZeroAndNegativeIntervalDisablePoller() async throws {
        try await self.assertIntervalDisablesPoller(.zero, session: "v5")
        try await self.assertIntervalDisablesPoller(.milliseconds(-1), session: "v6")
    }

    private func assertIntervalDisablesPoller(_ interval: Duration?, session: String) async throws {
        var configuration = self.makeConfiguration()
        configuration.metricsPollInterval = interval
        configuration.metricsSessionName = session

        try await CassandraClient.withClient(configuration: configuration) { client in
            _ = try await client.query("select release_version from system.local")
            try await Task.sleep(for: .milliseconds(300))  // several would-be intervals
        }

        // The test backend is process-wide and other clients may publish, so only this session's series count.
        XCTAssertTrue(
            self.testMetrics.meters.allSatisfy { meter in
                meter.label != self.connectionsTotal
                    || !meter.dimensions.contains { $0.0 == "session" && $0.1 == session }
            },
            "interval \(String(describing: interval)) should not schedule the poller"
        )
    }

}
