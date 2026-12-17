//===----------------------------------------------------------------------===//
//
// This source file is part of the Swift Cassandra Client open source project
//
// Copyright (c) 2022-2023 Apple Inc. and the Swift Cassandra Client project authors
// Licensed under Apache License v2.0
//
// See LICENSE.txt for license information
// See CONTRIBUTORS.txt for the list of Swift Cassandra Client project authors
//
// SPDX-License-Identifier: Apache-2.0
//
//===----------------------------------------------------------------------===//

internal import CDataStaxDriver
import Foundation
import Logging

// MARK: - Safe big-endian parsing helpers

extension Data {
    internal func parseInt32BigEndian() -> Int32? {
        guard self.count >= 4 else { return nil }
        var value = UInt32(0)
        for byte in self.prefix(4) {
            value = (value << 8) | UInt32(byte)
        }
        return Int32(bitPattern: value)
    }

    internal func parseInt64BigEndian() -> Int64? {
        guard self.count >= 8 else { return nil }
        var value = UInt64(0)
        for byte in self.prefix(8) {
            value = (value << 8) | UInt64(byte)
        }
        return Int64(bitPattern: value)
    }

    internal func parseUInt64BigEndian() -> UInt64? {
        guard self.count >= 8 else { return nil }
        var value = UInt64(0)
        for byte in self.prefix(8) {
            value = (value << 8) | UInt64(byte)
        }
        return value
    }
}

extension CassandraClient {
    /// Resulting row(s) of a Cassandra query. Data are returned all at once.
    ///
    /// A class because it owns the driver result and frees it in `deinit`; iterators and rows keep it alive.
    public final class Rows: Sequence, Sendable {
        /// This can be `nonisolated(unsafe)` because the docs state a result is read-only and "thread-safe to read or iterate over concurrently".
        /// See Sources/CDataStaxDriver/datastax-cpp-driver/include/cassandra.h
        nonisolated(unsafe) internal let rawPointer: OpaquePointer

        internal init(_ resultRawPointer: OpaquePointer) {
            self.rawPointer = resultRawPointer
        }

        deinit {
            cass_result_free(self.rawPointer)
        }

        /// The first row of the result, or `nil` if the result has no rows.
        public var first: Row? {
            self.makeIterator().next()
        }

        /// The number of rows in the result.
        public var count: Int {
            cass_result_row_count(self.rawPointer)
        }

        /// The number of columns in the result.
        public var columnsCount: Int {
            cass_result_column_count(self.rawPointer)
        }

        /// Get column name by index
        /// - Parameter index: The column index (0-based)
        /// - Returns: The column name
        /// - Throws: CassandraClient.Error if index is out of bounds or column name cannot be retrieved
        public func columnName(at index: Int) throws -> String {
            guard index >= 0 && index < self.columnsCount else {
                throw CassandraClient.Error(CASS_ERROR_LIB_INDEX_OUT_OF_BOUNDS)
            }

            var namePtr: UnsafePointer<CChar>?
            var nameLength: Int = 0

            let result = cass_result_column_name(self.rawPointer, index, &namePtr, &nameLength)
            guard result == CASS_OK, let name = namePtr else {
                throw CassandraClient.Error(result)
            }

            let nameBuffer = UnsafeBufferPointer(start: name, count: nameLength)
            return nameBuffer.withMemoryRebound(to: UInt8.self) {
                String(decoding: $0, as: UTF8.self)
            }
        }

        /// Get all column names
        /// - Returns: Array of column names
        /// - Throws: CassandraClient.Error if any column name cannot be retrieved
        public func columnNames() throws -> [String] {
            try (0..<self.columnsCount).map { try columnName(at: $0) }
        }

        /// Returns an iterator over the rows of the result.
        public func makeIterator() -> Iterator {
            Iterator(rows: self)
        }

        /// Returns a reusable paging token.
        ///
        /// The token is usable only within the process that produced it: the library provides
        /// no API for reading its bytes.
        public func opaquePagingStateToken() throws -> OpaquePagingStateToken {
            try OpaquePagingStateToken(token: self.rawPagingStateToken())
        }

        private func rawPagingStateToken() throws -> [UInt8] {
            var buffer: UnsafePointer<CChar>?
            var length = 0

            // The underlying memory is freed with the Rows result
            let result = cass_result_paging_state_token(self.rawPointer, &buffer, &length)
            guard result == CASS_OK, let bytesPointer = buffer else {
                throw CassandraClient.Error(result)
            }

            let tokenBytes: [UInt8] = bytesPointer.withMemoryRebound(to: UInt8.self, capacity: length) {
                let bufferPointer = UnsafeBufferPointer(start: $0, count: length)
                return Array(unsafeUninitializedCapacity: length) { storagePointer, storageCount in
                    var (unwritten, endIndex) = storagePointer.initialize(from: bufferPointer)
                    precondition(unwritten.next() == nil)
                    storageCount = storagePointer.distance(from: storagePointer.startIndex, to: endIndex)
                }
            }

            return tokenBytes
        }

        /// An iterator over the rows of a ``CassandraClient/Rows`` result.
        ///
        /// The iterator keeps its result alive, and each ``CassandraClient/Row`` it returns keeps the iterator alive.
        ///
        /// A class because it owns the driver iterator and frees it in `deinit`.
        public final class Iterator: IteratorProtocol {
            public typealias Element = Row

            internal let rawPointer: OpaquePointer
            // Used to make sure the result isn't freed while a reference to one
            // of its rows still exists
            private let parent: Rows

            internal init(rows: Rows) {
                self.rawPointer = cass_iterator_from_result(rows.rawPointer)
                self.parent = rows
            }

            deinit {
                cass_iterator_free(self.rawPointer)
            }

            /// Advances to the next row and returns it, or returns `nil` if no rows remain.
            public func next() -> Row? {
                guard cass_iterator_next(self.rawPointer) == cass_true else {
                    return nil
                }

                return Row(iterator: self)
            }
        }
    }

    /// A resulting row of a Cassandra query.
    public struct Row {
        internal let rawPointer: OpaquePointer
        // Used to make sure the iterator isn't freed while a reference to one
        // of its rows still exists
        private let parent: Rows.Iterator

        internal init(iterator: Rows.Iterator) {
            self.rawPointer = cass_iterator_get_row(iterator.rawPointer)
            self.parent = iterator
        }

        /// Access column with the given `index`.
        public func column(_ index: Int) -> Column? {
            Column(row: self, index: index)
        }

        /// Access column with the given `name`.
        public func column(_ name: String) -> Column? {
            Column(row: self, name: name)
        }
    }

    /// A column in a resulting ``Row`` of a Cassandra query.
    ///
    /// Note that the value is only good as long as the iterator it came from hasn't been advanced.
    public struct Column {
        let rawPointer: OpaquePointer
        // Used to make sure the row isn't freed while a reference to one
        // of its columns still exists
        private let parent: Row
        // For sub-values (UDT fields, collection/map values), the driver returns a pointer that
        // lives inside the iterator it came from. Retaining the iterator keeps that pointer valid.
        private let iterator: CassIteratorBox?

        internal init?(row: Row, index: Int) {
            guard let rawPointer = cass_row_get_column(row.rawPointer, index) else {
                return nil
            }
            self.rawPointer = rawPointer
            self.parent = row
            self.iterator = nil
        }

        internal init?(row: Row, name: String) {
            guard let rawPointer = cass_row_get_column_by_name(row.rawPointer, name) else {
                return nil
            }
            self.rawPointer = rawPointer
            self.parent = row
            self.iterator = nil
        }

        /// Wrap a sub-value (UDT field, collection element, or map value). Retains the originating
        /// `Row` so the result data stays alive, and the `iterator` whose internal value it points to.
        internal init(rawPointer: OpaquePointer, parent: Row, iterator: CassIteratorBox) {
            self.rawPointer = rawPointer
            self.parent = parent
            self.iterator = iterator
        }

        /// Whether the column value is null.
        public func isNull() -> Bool {
            cass_value_is_null(self.rawPointer) == cass_true
        }

        /// Whether this column's CQL type is textual, so a `nil` from ``string`` means the stored bytes
        /// are not valid UTF-8 rather than that the column holds another type.
        internal var isTextType: Bool {
            isTextValueType(cassValue: self.rawPointer)
        }
    }

    /// Owns a `CassIterator` and frees it on deinit, keeping the values it yields alive while a
    /// ``Column`` derived from it is in use.
    internal final class CassIteratorBox {
        let rawPointer: OpaquePointer

        init(_ rawPointer: OpaquePointer) {
            self.rawPointer = rawPointer
        }

        deinit {
            cass_iterator_free(self.rawPointer)
        }
    }

    /// A reusable page token that can be used by `Statement` to resume querying
    /// at a specific position. Two tokens can be compared for equality.
    ///
    /// - Important: This type has no public initializer and provides no API for reading its
    ///   bytes, so a token can only be vended by ``CassandraClient/Rows/opaquePagingStateToken()``
    ///   and cannot be serialized through this library. Adding a public initializer or a public
    ///   bytes accessor would let a caller move a paging state across a trust boundary.
    public struct OpaquePagingStateToken: Sendable, Hashable {
        let token: [UInt8]

        func withUnsafeBytes<R>(_ body: (UnsafeRawBufferPointer) throws -> R) rethrows -> R {
            try self.token.withUnsafeBytes(body)
        }
    }
}

// MARK: - Utils

func toString(cassValue: OpaquePointer) -> String? {
    guard isTextValueType(cassValue: cassValue) else {
        return nil
    }
    var value: UnsafePointer<CChar>?
    var valueSize = 0
    let error = cass_value_get_string(cassValue, &value, &valueSize)
    guard let definiteValue = value, error == CASS_OK else {
        return nil
    }
    let stringBuffer = UnsafeBufferPointer(start: definiteValue, count: valueSize)
    return stringBuffer.withMemoryRebound(to: UInt8.self) {
        String(bytes: $0, encoding: .utf8)
    }
}

private func isTextValueType(cassValue: OpaquePointer) -> Bool {
    let valueType = cass_value_type(cassValue)
    return valueType == CASS_VALUE_TYPE_ASCII
        || valueType == CASS_VALUE_TYPE_TEXT
        || valueType == CASS_VALUE_TYPE_VARCHAR
}

// MARK: - Int8

extension CassandraClient.Column {
    /// Get column value as `Int8`, or `nil` if the value is null or its CQL type is not `tinyint`.
    public var int8: Int8? {
        var value: Int8 = 0
        let error = cass_value_get_int8(self.rawPointer, &value)
        return error == CASS_OK ? value : nil
    }
}

extension CassandraClient.Row {
    /// Get column value as `Int8`, or `nil` if the row has no column with this name
    /// or ``CassandraClient/Column/int8`` is `nil`.
    public func column(_ name: String) -> Int8? {
        self.column(name)?.int8
    }

    /// Get column value as `Int8`, or `nil` if the row has no column at this index
    /// or ``CassandraClient/Column/int8`` is `nil`.
    public func column(_ index: Int) -> Int8? {
        self.column(index)?.int8
    }
}

// MARK: - Int16

extension CassandraClient.Column {
    /// Get column value as `Int16`, or `nil` if the value is null or its CQL type is not `smallint`.
    public var int16: Int16? {
        var value: Int16 = 0
        let error = cass_value_get_int16(self.rawPointer, &value)
        return error == CASS_OK ? value : nil
    }
}

extension CassandraClient.Row {
    /// Get column value as `Int16`, or `nil` if the row has no column with this name
    /// or ``CassandraClient/Column/int16`` is `nil`.
    public func column(_ name: String) -> Int16? {
        self.column(name)?.int16
    }

    /// Get column value as `Int16`, or `nil` if the row has no column at this index
    /// or ``CassandraClient/Column/int16`` is `nil`.
    public func column(_ index: Int) -> Int16? {
        self.column(index)?.int16
    }
}

// MARK: - Int32

extension CassandraClient.Column {
    /// Get column value as `Int32`, or `nil` if the value is null or its CQL type is not `int`.
    public var int32: Int32? {
        var value: Int32 = 0
        let error = cass_value_get_int32(self.rawPointer, &value)
        return error == CASS_OK ? value : nil
    }
}

extension CassandraClient.Row {
    /// Get column value as `Int32`, or `nil` if the row has no column with this name
    /// or ``CassandraClient/Column/int32`` is `nil`.
    public func column(_ name: String) -> Int32? {
        self.column(name)?.int32
    }

    /// Get column value as `Int32`, or `nil` if the row has no column at this index
    /// or ``CassandraClient/Column/int32`` is `nil`.
    public func column(_ index: Int) -> Int32? {
        self.column(index)?.int32
    }
}

// MARK: - UInt32

extension CassandraClient.Column {
    /// Get column value as `UInt32`, or `nil` if the value is null or its CQL type is not `date`.
    public var uint32: UInt32? {
        var value: UInt32 = 0
        let error = cass_value_get_uint32(self.rawPointer, &value)
        return error == CASS_OK ? value : nil
    }
}

extension CassandraClient.Row {
    /// Get column value as `UInt32`, or `nil` if the row has no column with this name
    /// or ``CassandraClient/Column/uint32`` is `nil`.
    public func column(_ name: String) -> UInt32? {
        self.column(name)?.uint32
    }

    /// Get column value as `UInt32`, or `nil` if the row has no column at this index
    /// or ``CassandraClient/Column/uint32`` is `nil`.
    public func column(_ index: Int) -> UInt32? {
        self.column(index)?.uint32
    }
}

// MARK: - Int64

extension CassandraClient.Column {
    /// Get column value as `Int64`, or `nil` if the value is null or its CQL type is not `bigint`, `counter`,
    /// `timestamp` or `time`.
    public var int64: Int64? {
        var value: cass_int64_t = 0
        let error = cass_value_get_int64(self.rawPointer, &value)
        return error == CASS_OK ? Int64(value) : nil
    }
}

extension CassandraClient.Row {
    /// Get column value as `Int64`, or `nil` if the row has no column with this name
    /// or ``CassandraClient/Column/int64`` is `nil`.
    public func column(_ name: String) -> Int64? {
        self.column(name)?.int64
    }

    /// Get column value as `Int64`, or `nil` if the row has no column at this index
    /// or ``CassandraClient/Column/int64`` is `nil`.
    public func column(_ index: Int) -> Int64? {
        self.column(index)?.int64
    }
}

// MARK: - Float32

extension CassandraClient.Column {
    /// Get column value as `Float32`, or `nil` if the value is null or its CQL type is not `float`.
    public var float32: Float32? {
        var value: Float32 = 0
        let error = cass_value_get_float(self.rawPointer, &value)
        return error == CASS_OK ? value : nil
    }
}

extension CassandraClient.Row {
    /// Get column value as `Float32`, or `nil` if the row has no column with this name
    /// or ``CassandraClient/Column/float32`` is `nil`.
    public func column(_ name: String) -> Float32? {
        self.column(name)?.float32
    }

    /// Get column value as `Float32`, or `nil` if the row has no column at this index
    /// or ``CassandraClient/Column/float32`` is `nil`.
    public func column(_ index: Int) -> Float32? {
        self.column(index)?.float32
    }
}

// MARK: - Double

extension CassandraClient.Column {
    /// Get column value as `Double`, or `nil` if the value is null or its CQL type is not `double`.
    public var double: Double? {
        var value: Double = 0
        let error = cass_value_get_double(self.rawPointer, &value)
        return error == CASS_OK ? value : nil
    }
}

extension CassandraClient.Row {
    /// Get column value as `Double`, or `nil` if the row has no column with this name
    /// or ``CassandraClient/Column/double`` is `nil`.
    public func column(_ name: String) -> Double? {
        self.column(name)?.double
    }

    /// Get column value as `Double`, or `nil` if the row has no column at this index
    /// or ``CassandraClient/Column/double`` is `nil`.
    public func column(_ index: Int) -> Double? {
        self.column(index)?.double
    }
}

// MARK: - Bool

extension CassandraClient.Column {
    /// Get column value as `Bool`, or `nil` if the value is null or its CQL type is not `boolean`.
    public var bool: Bool? {
        var value = cass_bool_t(0)
        let error = cass_value_get_bool(self.rawPointer, &value)
        return error == CASS_OK ? value == cass_true : nil
    }
}

extension CassandraClient.Row {
    /// Get column value as `Bool`, or `nil` if the row has no column with this name
    /// or ``CassandraClient/Column/bool`` is `nil`.
    public func column(_ name: String) -> Bool? {
        self.column(name)?.bool
    }

    /// Get column value as `Bool`, or `nil` if the row has no column at this index
    /// or ``CassandraClient/Column/bool`` is `nil`.
    public func column(_ index: Int) -> Bool? {
        self.column(index)?.bool
    }
}

// MARK: - String

extension CassandraClient.Column {
    /// Get column value as `String`, or `nil` if the value is null, its CQL type is not `ascii`, `text` or `varchar`,
    /// or its bytes are not valid UTF-8.
    public var string: String? {
        toString(cassValue: self.rawPointer)
    }
}

extension CassandraClient.Row {
    /// Get column value as `String`, or `nil` if the row has no column with this name
    /// or ``CassandraClient/Column/string`` is `nil`.
    public func column(_ name: String) -> String? {
        self.column(name)?.string
    }

    /// Get column value as `String`, or `nil` if the row has no column at this index
    /// or ``CassandraClient/Column/string`` is `nil`.
    public func column(_ index: Int) -> String? {
        self.column(index)?.string
    }
}

// MARK: - UUID

/// Time-based UUID (version 1).
public struct TimeBasedUUID: Sendable, Codable, Hashable, Equatable, CustomStringConvertible {
    private let underlying: Foundation.UUID

    internal var uuid: uuid_t {
        self.underlying.uuid
    }

    /// The UUID as a string in the hyphenated form of `Foundation.UUID.uuidString`.
    public var uuidString: String {
        self.underlying.uuidString
    }

    /// Creates a new time-based UUID from the current time.
    public init() {
        self.underlying = UUIDGenerator.instance.generateTimeBased()
    }

    internal init(uuid: CassUuid) {
        self.underlying = uuid.uuid()
    }

    public var description: String {
        self.underlying.description
    }

    /// Wrapper around `CassUuidGen` for generating time-based UUID.
    ///
    /// - SeeAlso: https://docs.datastax.com/en/developer/cpp-driver/2.15/topics/basics/uuids/
    private final class UUIDGenerator: Sendable {
        static let instance = UUIDGenerator()

        // Docs state "Instances of the UUID generator object are thread-safe to generate UUIDs."
        nonisolated(unsafe) let rawPointer: OpaquePointer

        init() {
            self.rawPointer = cass_uuid_gen_new()
        }

        deinit {
            cass_uuid_gen_free(self.rawPointer)
        }

        func generateTimeBased() -> Foundation.UUID {
            var value = CassUuid()
            cass_uuid_gen_time(self.rawPointer, &value)
            return value.uuid()
        }
    }
}

extension CassandraClient.Column {
    /// Get column value as `Foundation.UUID`, or `nil` if the value is null or its CQL type is not `uuid` or
    /// `timeuuid`.
    public var uuid: Foundation.UUID? {
        var value = CassUuid()
        let error = cass_value_get_uuid(self.rawPointer, &value)
        guard error == CASS_OK else {
            return nil
        }
        return value.uuid()
    }

    /// Get column value as ``TimeBasedUUID``, or `nil` if the value is null or its CQL type is not `uuid` or
    /// `timeuuid`.
    public var timeuuid: TimeBasedUUID? {
        var value = CassUuid()
        let error = cass_value_get_uuid(self.rawPointer, &value)
        guard error == CASS_OK else {
            return nil
        }
        return TimeBasedUUID(uuid: value)
    }
}

extension CassandraClient.Row {
    /// Get column value as `Foundation.UUID`, or `nil` if the row has no column with this name
    /// or ``CassandraClient/Column/uuid`` is `nil`.
    public func column(_ name: String) -> Foundation.UUID? {
        self.column(name)?.uuid
    }

    /// Get column value as `Foundation.UUID`, or `nil` if the row has no column at this index
    /// or ``CassandraClient/Column/uuid`` is `nil`.
    public func column(_ index: Int) -> Foundation.UUID? {
        self.column(index)?.uuid
    }

    /// Get column value as ``TimeBasedUUID``, or `nil` if the row has no column with this name
    /// or ``CassandraClient/Column/timeuuid`` is `nil`.
    public func column(_ name: String) -> TimeBasedUUID? {
        self.column(name)?.timeuuid
    }

    /// Get column value as ``TimeBasedUUID``, or `nil` if the row has no column at this index
    /// or ``CassandraClient/Column/timeuuid`` is `nil`.
    public func column(_ index: Int) -> TimeBasedUUID? {
        self.column(index)?.timeuuid
    }
}

extension CassUuid {
    internal init(_ uuid: uuid_t) {
        self.init()

        let timeHi: UInt64 =
            (UInt64(uuid.6) << 56) | (UInt64(uuid.7) << 48)
            | (UInt64(uuid.4) << 40) | (UInt64(uuid.5) << 32)
        let timeLo: UInt64 =
            (UInt64(uuid.0) << 24) | (UInt64(uuid.1) << 16)
            | (UInt64(uuid.2) << 8) | UInt64(uuid.3)
        time_and_version = cass_uint64_t(timeHi | timeLo)

        let clockHi: UInt64 =
            (UInt64(uuid.8) << 56) | (UInt64(uuid.9) << 48)
            | (UInt64(uuid.10) << 40) | (UInt64(uuid.11) << 32)
        let clockLo: UInt64 =
            (UInt64(uuid.12) << 24) | (UInt64(uuid.13) << 16)
            | (UInt64(uuid.14) << 8) | UInt64(uuid.15)
        clock_seq_and_node = cass_uint64_t(clockHi | clockLo)
    }

    internal func uuid() -> Foundation.UUID {
        var buffer: uuid_t

        let timeAndVersion = withUnsafeBytes(of: time_and_version.bigEndian) { Array($0) }
        buffer.0 = timeAndVersion[4]
        buffer.1 = timeAndVersion[5]
        buffer.2 = timeAndVersion[6]
        buffer.3 = timeAndVersion[7]
        buffer.4 = timeAndVersion[2]
        buffer.5 = timeAndVersion[3]
        buffer.6 = timeAndVersion[0]
        buffer.7 = timeAndVersion[1]

        let clockSeqAndNode = withUnsafeBytes(of: clock_seq_and_node.bigEndian) { Array($0) }
        buffer.8 = clockSeqAndNode[0]
        buffer.9 = clockSeqAndNode[1]
        buffer.10 = clockSeqAndNode[2]
        buffer.11 = clockSeqAndNode[3]
        buffer.12 = clockSeqAndNode[4]
        buffer.13 = clockSeqAndNode[5]
        buffer.14 = clockSeqAndNode[6]
        buffer.15 = clockSeqAndNode[7]

        return Foundation.UUID(uuid: buffer)
    }
}

// MARK: - Date

extension CassandraClient.Column {
    /// Get column value as `UInt32`, or `nil` if the value is null or its CQL type is not `date`.
    public var date: UInt32? {
        var value: UInt32 = 0
        let error = cass_value_get_uint32(self.rawPointer, &value)
        return error == CASS_OK ? value : nil
    }
}

// MARK: - Timestamp

extension CassandraClient.Column {
    /// Get column value as `Int64`, or `nil` if the value is null or its CQL type is not `bigint`, `counter`,
    /// `timestamp` or `time`.
    public var timestamp: Int64? {
        self.int64
    }
}

// MARK: - Bytes

extension CassandraClient.Column {
    /// Get the raw bytes of the column value, whatever its CQL type, or `nil` if the value is null.
    public var bytes: [UInt8]? {
        var value: UnsafePointer<UInt8>?
        var size = 0
        let error = cass_value_get_bytes(self.rawPointer, &value, &size)
        return error == CASS_OK ? Array(UnsafeBufferPointer(start: value, count: size)) : nil
    }

    func decryptedData(
        encryptor: CassandraClient.Encryptor,
        context: CassandraClient.EncryptionContext
    ) throws -> Data? {
        guard !self.isNull() else { return nil }
        guard let rawBytes = self.bytes else { return nil }
        let envelope = Data(rawBytes)
        return try encryptor.decrypt(envelope, context: context)
    }
}

extension CassandraClient.Row {
    /// Get column value as `[UInt8]`, or `nil` if the row has no column with this name
    /// or ``CassandraClient/Column/bytes`` is `nil`.
    public func column(_ name: String) -> [UInt8]? {
        self.column(name)?.bytes
    }

    /// Get column value as `[UInt8]`, or `nil` if the row has no column at this index
    /// or ``CassandraClient/Column/bytes`` is `nil`.
    public func column(_ index: Int) -> [UInt8]? {
        self.column(index)?.bytes
    }
}

// MARK: - Decimal

extension CassandraClient.Column {
    /// Get column value as `Foundation.Decimal`, or `nil` if the value is null, its CQL type is not `decimal`, or it
    /// does not fit in `Foundation.Decimal`.
    public var decimal: Foundation.Decimal? {
        decimalValue(from: self.rawPointer)
    }
}

/// Read a DECIMAL value from any `CassValue` pointer (a column, or a collection element).
private func decimalValue(from pointer: OpaquePointer?) -> Foundation.Decimal? {
    var varint: UnsafePointer<UInt8>?
    var varintSize = 0
    var scale: Int32 = 0
    guard cass_value_get_decimal(pointer, &varint, &varintSize, &scale) == CASS_OK, let varint = varint else {
        return nil
    }
    let bytes = Array(UnsafeBufferPointer(start: varint, count: varintSize))
    return CassandraClient.varintToDecimal(varint: bytes, scale: scale)
}

extension CassandraClient.Row {
    /// Get column value as `Foundation.Decimal`, or `nil` if the row has no column with this name
    /// or ``CassandraClient/Column/decimal`` is `nil`.
    public func column(_ name: String) -> Foundation.Decimal? {
        self.column(name)?.decimal
    }

    /// Get column value as `Foundation.Decimal`, or `nil` if the row has no column at this index
    /// or ``CassandraClient/Column/decimal`` is `nil`.
    public func column(_ index: Int) -> Foundation.Decimal? {
        self.column(index)?.decimal
    }
}

// MARK: - Unsafe bytes

extension CassandraClient.Column {
    /// Get column value as buffer pointer and pass it to the given closure.
    ///
    /// The closure receives the raw bytes of the value, whatever its CQL type, or `nil` if the value is null.
    public func withUnsafeBuffer<R>(closure: (UnsafeBufferPointer<UInt8>?) throws -> R) rethrows -> R {
        var value: UnsafePointer<UInt8>?
        var valueSize = Int()
        let error = cass_value_get_bytes(self.rawPointer, &value, &valueSize)
        if error == CASS_OK {
            return try closure(UnsafeBufferPointer(start: value, count: valueSize))
        } else {
            return try closure(nil)
        }
    }
}

// MARK: - Arrays

extension CassandraClient.Column {
    /// Get column value as `[Int8]`, or `nil` if the value is null or not a collection. Elements that do not decode as
    /// `Int8` are skipped.
    public var int8Array: [Int8]? {
        self.toArray(type: Int8.self)
    }

    /// Get column value as `[Int16]`, or `nil` if the value is null or not a collection. Elements that do not decode as
    /// `Int16` are skipped.
    public var int16Array: [Int16]? {
        self.toArray(type: Int16.self)
    }

    /// Get column value as `[Int32]`, or `nil` if the value is null or not a collection. Elements that do not decode as
    /// `Int32` are skipped.
    public var int32Array: [Int32]? {
        self.toArray(type: Int32.self)
    }

    /// Get column value as `[Int64]`, or `nil` if the value is null or not a collection. Elements that do not decode as
    /// `Int64` are skipped.
    public var int64Array: [Int64]? {
        self.toArray(type: Int64.self)
    }

    /// Get column value as `[Float32]`, or `nil` if the value is null or not a collection. Elements that do not decode
    /// as `Float32` are skipped.
    public var float32Array: [Float32]? {
        self.toArray(type: Float32.self)
    }

    /// Get column value as `[Double]`, or `nil` if the value is null or not a collection. Elements that do not decode
    /// as `Double` are skipped.
    public var doubleArray: [Double]? {
        self.toArray(type: Double.self)
    }

    /// Get column value as `[String]`, or `nil` if the value is null or not a collection. Elements that do not decode
    /// as `String` are skipped.
    public var stringArray: [String]? {
        self.toArray(type: String.self)
    }

    /// Get column value as `[Foundation.UUID]`, or `nil` if the value is null or not a collection. Elements that do not
    /// decode as `Foundation.UUID` are skipped.
    public var uuidArray: [Foundation.UUID]? {
        self.toArray(type: Foundation.UUID.self)
    }

    /// Get column value as `[Foundation.Decimal]`, or `nil` if the value is null or not a collection. Elements that do
    /// not decode as `Foundation.Decimal` are skipped.
    public var decimalArray: [Foundation.Decimal]? {
        self.toArray(type: Foundation.Decimal.self)
    }

    private func toArray<T>(type: T.Type) -> [T]? {
        guard cass_value_is_null(self.rawPointer) == cass_false else {
            return nil
        }

        var array: [T] = []

        guard let iterator = cass_iterator_from_collection(self.rawPointer) else {
            return nil
        }
        defer { cass_iterator_free(iterator) }

        while cass_iterator_next(iterator) == cass_true {
            let valuePointer = cass_iterator_get_value(iterator)
            let value: T?
            switch type {
            case is Int8.Type:
                var v: Int8 = 0
                let error = cass_value_get_int8(valuePointer, &v)
                value = error == CASS_OK ? v as? T : nil
            case is Int16.Type:
                var v: Int16 = 0
                let error = cass_value_get_int16(valuePointer, &v)
                value = error == CASS_OK ? v as? T : nil
            case is Int32.Type:
                var v: Int32 = 0
                let error = cass_value_get_int32(valuePointer, &v)
                value = error == CASS_OK ? v as? T : nil
            case is Int64.Type:
                var v: Int64 = 0
                let error = cass_value_get_int64(valuePointer, &v)
                value = error == CASS_OK ? v as? T : nil
            case is Float32.Type:
                var v: Float32 = 0
                let error = cass_value_get_float(valuePointer, &v)
                value = error == CASS_OK ? v as? T : nil
            case is Double.Type:
                var v: Double = 0
                let error = cass_value_get_double(valuePointer, &v)
                value = error == CASS_OK ? v as? T : nil
            case is String.Type:
                value = valuePointer.flatMap { toString(cassValue: $0) as? T }
            case is Foundation.UUID.Type:
                var v = CassUuid()
                let error = cass_value_get_uuid(valuePointer, &v)
                value = error == CASS_OK ? v.uuid() as? T : nil
            case is Foundation.Decimal.Type:
                value = decimalValue(from: valuePointer) as? T
            default:
                value = nil
            }
            guard let value = value else {
                continue
            }
            array.append(value)
        }

        return array
    }
}

// MARK: - UDT

extension CassandraClient.Column {
    /// Access a field of a UDT column by name, as a ``CassandraClient/Column``.
    ///
    /// Returns `nil` if the column is null, not a UDT, or has no field with that name.
    /// The returned column exposes the usual scalar getters, e.g. `column.field("a")?.string`.
    public func field(_ name: String) -> CassandraClient.Column? {
        guard cass_value_is_null(self.rawPointer) == cass_false else {
            return nil
        }
        // The driver stores unquoted field names lowercased and matches them case-insensitively,
        // so prefer an exact match and fall back to a case-insensitive one.
        return self.findField(name, caseInsensitive: false) ?? self.findField(name, caseInsensitive: true)
    }

    private func findField(_ name: String, caseInsensitive: Bool) -> CassandraClient.Column? {
        guard let iterator = cass_iterator_fields_from_user_type(self.rawPointer) else {
            return nil
        }
        let box = CassandraClient.CassIteratorBox(iterator)

        while cass_iterator_next(iterator) == cass_true {
            var fieldNamePointer: UnsafePointer<CChar>?
            var fieldNameSize = 0
            guard
                cass_iterator_get_user_type_field_name(iterator, &fieldNamePointer, &fieldNameSize) == CASS_OK,
                let fieldNamePointer = fieldNamePointer
            else {
                continue
            }
            let fieldName = UnsafeBufferPointer(start: fieldNamePointer, count: fieldNameSize)
                .withMemoryRebound(to: UInt8.self) { String(decoding: $0, as: UTF8.self) }
            let matches = caseInsensitive ? fieldName.lowercased() == name.lowercased() : fieldName == name
            guard matches, let valuePointer = cass_iterator_get_user_type_field_value(iterator)
            else {
                continue
            }
            return CassandraClient.Column(rawPointer: valuePointer, parent: self.parent, iterator: box)
        }
        return nil
    }

    /// Get a `list<udt>` / `set<udt>` column as an array of UDT ``CassandraClient/Column`` elements.
    ///
    /// Returns `nil` if the value is null, and an empty array if the value is not a collection.
    public var udtArray: [CassandraClient.Column]? {
        guard cass_value_is_null(self.rawPointer) == cass_false else {
            return nil
        }
        let count = self.collectionCount()
        var elements: [CassandraClient.Column] = []
        elements.reserveCapacity(count)
        for index in 0..<count {
            guard let column = self.collectionElement(at: index) else {
                return nil
            }
            elements.append(column)
        }
        return elements
    }

    /// Get a `map<K, udt>` column as a dictionary of keys to UDT ``CassandraClient/Column`` values.
    ///
    /// `K` must be `String`, `Int32` or `Foundation.UUID`. Returns `nil` if the value is null, not a map, or has no
    /// entry whose key decodes as `K`. Entries whose key does not decode are skipped.
    public func udtMap<K: Hashable>(keyType _: K.Type) -> [K: CassandraClient.Column]? {
        guard cass_value_is_null(self.rawPointer) == cass_false else {
            return nil
        }
        var map: [K: CassandraClient.Column] = [:]
        for index in 0..<self.mapCount() {
            guard let entry: (key: K, value: CassandraClient.Column) = self.mapEntry(at: index) else {
                continue
            }
            map[entry.key] = entry.value
        }
        return map.isEmpty ? nil : map
    }

    /// Get a `map<text, udt>` column, or `nil` under the conditions of ``CassandraClient/Column/udtMap(keyType:)``.
    public var stringUDTMap: [String: CassandraClient.Column]? {
        self.udtMap(keyType: String.self)
    }

    /// Get a `map<int, udt>` column, or `nil` under the conditions of ``CassandraClient/Column/udtMap(keyType:)``.
    public var int32UDTMap: [Int32: CassandraClient.Column]? {
        self.udtMap(keyType: Int32.self)
    }

    /// Get a `map<uuid, udt>` column, or `nil` under the conditions of ``CassandraClient/Column/udtMap(keyType:)``.
    public var uuidUDTMap: [Foundation.UUID: CassandraClient.Column]? {
        self.udtMap(keyType: Foundation.UUID.self)
    }

    private func collectionCount() -> Int {
        guard let iterator = cass_iterator_from_collection(self.rawPointer) else {
            return 0
        }
        defer { cass_iterator_free(iterator) }
        var count = 0
        while cass_iterator_next(iterator) == cass_true {
            count += 1
        }
        return count
    }

    // Each element gets its own iterator positioned at its value, since the driver invalidates an
    // iterator's value when it advances. Collections are small, so the repeated scan is acceptable.
    private func collectionElement(at index: Int) -> CassandraClient.Column? {
        guard let iterator = cass_iterator_from_collection(self.rawPointer) else {
            return nil
        }
        let box = CassandraClient.CassIteratorBox(iterator)
        var position = 0
        while cass_iterator_next(iterator) == cass_true {
            if position == index {
                guard let value = cass_iterator_get_value(iterator) else { return nil }
                return CassandraClient.Column(rawPointer: value, parent: self.parent, iterator: box)
            }
            position += 1
        }
        return nil
    }

    private func mapCount() -> Int {
        guard let iterator = cass_iterator_from_map(self.rawPointer) else {
            return 0
        }
        defer { cass_iterator_free(iterator) }
        var count = 0
        while cass_iterator_next(iterator) == cass_true {
            count += 1
        }
        return count
    }

    private func mapEntry<K>(at index: Int) -> (key: K, value: CassandraClient.Column)? {
        guard let iterator = cass_iterator_from_map(self.rawPointer) else {
            return nil
        }
        let box = CassandraClient.CassIteratorBox(iterator)
        var position = 0
        while cass_iterator_next(iterator) == cass_true {
            if position == index {
                guard let key = self.extractUDTMapKey(cass_iterator_get_map_key(iterator), as: K.self),
                    let value = cass_iterator_get_map_value(iterator)
                else {
                    return nil
                }
                return (key, CassandraClient.Column(rawPointer: value, parent: self.parent, iterator: box))
            }
            position += 1
        }
        return nil
    }

    private func extractUDTMapKey<K>(_ pointer: OpaquePointer?, as type: K.Type) -> K? {
        guard let pointer = pointer else {
            return nil
        }
        switch type {
        case is String.Type:
            return toString(cassValue: pointer) as? K
        case is Int32.Type:
            var value: Int32 = 0
            return cass_value_get_int32(pointer, &value) == CASS_OK ? value as? K : nil
        case is Foundation.UUID.Type:
            var value = CassUuid()
            return cass_value_get_uuid(pointer, &value) == CASS_OK ? value.uuid() as? K : nil
        default:
            return nil
        }
    }

    /// Whether this column's value is a UDT.
    internal var valueIsUDT: Bool {
        cass_value_type(self.rawPointer) == CASS_VALUE_TYPE_UDT
    }

    /// Whether this column's value is a list or set.
    internal var valueIsList: Bool {
        let type = cass_value_type(self.rawPointer)
        return type == CASS_VALUE_TYPE_LIST || type == CASS_VALUE_TYPE_SET
    }
}

extension CassandraClient.Row {
    /// Get column value as `[Int8]`, or `nil` if the row has no column with this name
    /// or ``CassandraClient/Column/int8Array`` is `nil`.
    public func column(_ name: String) -> [Int8]? {
        self.column(name)?.int8Array
    }

    /// Get column value as `[Int8]`, or `nil` if the row has no column at this index
    /// or ``CassandraClient/Column/int8Array`` is `nil`.
    public func column(_ index: Int) -> [Int8]? {
        self.column(index)?.int8Array
    }

    /// Get column value as `[Int16]`, or `nil` if the row has no column with this name
    /// or ``CassandraClient/Column/int16Array`` is `nil`.
    public func column(_ name: String) -> [Int16]? {
        self.column(name)?.int16Array
    }

    /// Get column value as `[Int16]`, or `nil` if the row has no column at this index
    /// or ``CassandraClient/Column/int16Array`` is `nil`.
    public func column(_ index: Int) -> [Int16]? {
        self.column(index)?.int16Array
    }

    /// Get column value as `[Int32]`, or `nil` if the row has no column with this name
    /// or ``CassandraClient/Column/int32Array`` is `nil`.
    public func column(_ name: String) -> [Int32]? {
        self.column(name)?.int32Array
    }

    /// Get column value as `[Int32]`, or `nil` if the row has no column at this index
    /// or ``CassandraClient/Column/int32Array`` is `nil`.
    public func column(_ index: Int) -> [Int32]? {
        self.column(index)?.int32Array
    }

    /// Get column value as `[Int64]`, or `nil` if the row has no column with this name
    /// or ``CassandraClient/Column/int64Array`` is `nil`.
    public func column(_ name: String) -> [Int64]? {
        self.column(name)?.int64Array
    }

    /// Get column value as `[Int64]`, or `nil` if the row has no column at this index
    /// or ``CassandraClient/Column/int64Array`` is `nil`.
    public func column(_ index: Int) -> [Int64]? {
        self.column(index)?.int64Array
    }

    /// Get column value as `[Float32]`, or `nil` if the row has no column with this name
    /// or ``CassandraClient/Column/float32Array`` is `nil`.
    public func column(_ name: String) -> [Float32]? {
        self.column(name)?.float32Array
    }

    /// Get column value as `[Float32]`, or `nil` if the row has no column at this index
    /// or ``CassandraClient/Column/float32Array`` is `nil`.
    public func column(_ index: Int) -> [Float32]? {
        self.column(index)?.float32Array
    }

    /// Get column value as `[Double]`, or `nil` if the row has no column with this name
    /// or ``CassandraClient/Column/doubleArray`` is `nil`.
    public func column(_ name: String) -> [Double]? {
        self.column(name)?.doubleArray
    }

    /// Get column value as `[Double]`, or `nil` if the row has no column at this index
    /// or ``CassandraClient/Column/doubleArray`` is `nil`.
    public func column(_ index: Int) -> [Double]? {
        self.column(index)?.doubleArray
    }

    /// Get column value as `[String]`, or `nil` if the row has no column with this name
    /// or ``CassandraClient/Column/stringArray`` is `nil`.
    public func column(_ name: String) -> [String]? {
        self.column(name)?.stringArray
    }

    /// Get column value as `[String]`, or `nil` if the row has no column at this index
    /// or ``CassandraClient/Column/stringArray`` is `nil`.
    public func column(_ index: Int) -> [String]? {
        self.column(index)?.stringArray
    }

    /// Get column value as `[Foundation.UUID]`, or `nil` if the row has no column with this name
    /// or ``CassandraClient/Column/uuidArray`` is `nil`.
    public func column(_ name: String) -> [Foundation.UUID]? {
        self.column(name)?.uuidArray
    }

    /// Get column value as `[Foundation.UUID]`, or `nil` if the row has no column at this index
    /// or ``CassandraClient/Column/uuidArray`` is `nil`.
    public func column(_ index: Int) -> [Foundation.UUID]? {
        self.column(index)?.uuidArray
    }

    /// Get column value as `[Foundation.Decimal]`, or `nil` if the row has no column with this name
    /// or ``CassandraClient/Column/decimalArray`` is `nil`.
    public func column(_ name: String) -> [Foundation.Decimal]? {
        self.column(name)?.decimalArray
    }

    /// Get column value as `[Foundation.Decimal]`, or `nil` if the row has no column at this index
    /// or ``CassandraClient/Column/decimalArray`` is `nil`.
    public func column(_ index: Int) -> [Foundation.Decimal]? {
        self.column(index)?.decimalArray
    }
}

// MARK: - Encrypted

extension CassandraClient.Column {
    /// Decrypt column and return as `String`.
    ///
    /// Returns `nil` if the value is null. Throws if decryption fails or the plaintext does not decode as `String`.
    public func decryptedString(
        encryptor: CassandraClient.Encryptor,
        context: CassandraClient.EncryptionContext
    ) throws -> String? {
        guard let data = try self.decryptedData(encryptor: encryptor, context: context) else { return nil }
        guard let string = String(data: data, encoding: .utf8) else {
            throw CassandraClient.Error.decryptionError("Decrypted data is not valid UTF-8")
        }
        return string
    }

    /// Decrypt column and return as `[UInt8]`.
    ///
    /// Returns `nil` if the value is null. Throws if decryption fails.
    public func decryptedBytes(
        encryptor: CassandraClient.Encryptor,
        context: CassandraClient.EncryptionContext
    ) throws -> [UInt8]? {
        guard let data = try self.decryptedData(encryptor: encryptor, context: context) else { return nil }
        return Array(data)
    }

    /// Decrypt column and return as `Int32`.
    ///
    /// Returns `nil` if the value is null. Throws if decryption fails or the plaintext does not decode as `Int32`.
    public func decryptedInt32(
        encryptor: CassandraClient.Encryptor,
        context: CassandraClient.EncryptionContext
    ) throws -> Int32? {
        guard let data = try self.decryptedData(encryptor: encryptor, context: context) else { return nil }
        guard data.count == 4 else {
            throw CassandraClient.Error.decryptionError("Expected 4 bytes for Int32, got \(data.count)")
        }
        guard let value = data.parseInt32BigEndian() else {
            throw CassandraClient.Error.decryptionError("Expected 4 bytes for Int32, got \(data.count)")
        }
        return value
    }

    /// Decrypt column and return as `Int64`.
    ///
    /// Returns `nil` if the value is null. Throws if decryption fails or the plaintext does not decode as `Int64`.
    public func decryptedInt64(
        encryptor: CassandraClient.Encryptor,
        context: CassandraClient.EncryptionContext
    ) throws -> Int64? {
        guard let data = try self.decryptedData(encryptor: encryptor, context: context) else { return nil }
        guard data.count == 8 else {
            throw CassandraClient.Error.decryptionError("Expected 8 bytes for Int64, got \(data.count)")
        }
        guard let value = data.parseInt64BigEndian() else {
            throw CassandraClient.Error.decryptionError("Expected 8 bytes for Int64, got \(data.count)")
        }
        return value
    }

    /// Decrypt column and return as `Double`.
    ///
    /// Returns `nil` if the value is null. Throws if decryption fails or the plaintext does not decode as `Double`.
    public func decryptedDouble(
        encryptor: CassandraClient.Encryptor,
        context: CassandraClient.EncryptionContext
    ) throws -> Double? {
        guard let data = try self.decryptedData(encryptor: encryptor, context: context) else { return nil }
        guard data.count == 8 else {
            throw CassandraClient.Error.decryptionError("Expected 8 bytes for Double, got \(data.count)")
        }
        guard let bits = data.parseUInt64BigEndian() else {
            throw CassandraClient.Error.decryptionError("Expected 8 bytes for Double, got \(data.count)")
        }
        return Double(bitPattern: bits)
    }

    /// Decrypt column and return as `UUID`.
    ///
    /// Returns `nil` if the value is null. Throws if decryption fails or the plaintext does not decode as `UUID`.
    public func decryptedUUID(
        encryptor: CassandraClient.Encryptor,
        context: CassandraClient.EncryptionContext
    ) throws -> Foundation.UUID? {
        guard let data = try self.decryptedData(encryptor: encryptor, context: context) else { return nil }
        guard data.count == 16 else {
            throw CassandraClient.Error.decryptionError("Expected 16 bytes for UUID, got \(data.count)")
        }
        let u: uuid_t = (
            data[0], data[1], data[2], data[3], data[4], data[5], data[6], data[7],
            data[8], data[9], data[10], data[11], data[12], data[13], data[14], data[15]
        )
        return Foundation.UUID(uuid: u)
    }

    /// Decrypt column and return as `Date`.
    ///
    /// Returns `nil` if the value is null. Throws if decryption fails or the plaintext does not decode as `Date`.
    public func decryptedDate(
        encryptor: CassandraClient.Encryptor,
        context: CassandraClient.EncryptionContext
    ) throws -> Foundation.Date? {
        guard let data = try self.decryptedData(encryptor: encryptor, context: context) else { return nil }
        guard data.count == 8 else {
            throw CassandraClient.Error.decryptionError("Expected 8 bytes for Date, got \(data.count)")
        }
        guard let millis = data.parseInt64BigEndian() else {
            throw CassandraClient.Error.decryptionError("Expected 8 bytes for Date, got \(data.count)")
        }
        return Foundation.Date(timeIntervalSince1970: Double(millis) / 1000.0)
    }
}

extension CassandraClient.Row {
    /// Decrypt column by name and return as `String`.
    ///
    /// Returns `nil` if the row has no column with this name or the value is null. Throws as the
    /// ``CassandraClient/Column`` method of the same name does.
    public func decryptedString(
        _ name: String,
        encryptor: CassandraClient.Encryptor,
        context: CassandraClient.EncryptionContext
    ) throws -> String? {
        try self.column(name)?.decryptedString(encryptor: encryptor, context: context)
    }

    /// Decrypt column by index and return as `String`.
    ///
    /// Returns `nil` if the row has no column at this index or the value is null. Throws as the
    /// ``CassandraClient/Column`` method of the same name does.
    public func decryptedString(
        _ index: Int,
        encryptor: CassandraClient.Encryptor,
        context: CassandraClient.EncryptionContext
    ) throws -> String? {
        try self.column(index)?.decryptedString(encryptor: encryptor, context: context)
    }

    /// Decrypt column by name and return as `[UInt8]`.
    ///
    /// Returns `nil` if the row has no column with this name or the value is null. Throws as the
    /// ``CassandraClient/Column`` method of the same name does.
    public func decryptedBytes(
        _ name: String,
        encryptor: CassandraClient.Encryptor,
        context: CassandraClient.EncryptionContext
    ) throws -> [UInt8]? {
        try self.column(name)?.decryptedBytes(encryptor: encryptor, context: context)
    }

    /// Decrypt column by index and return as `[UInt8]`.
    ///
    /// Returns `nil` if the row has no column at this index or the value is null. Throws as the
    /// ``CassandraClient/Column`` method of the same name does.
    public func decryptedBytes(
        _ index: Int,
        encryptor: CassandraClient.Encryptor,
        context: CassandraClient.EncryptionContext
    ) throws -> [UInt8]? {
        try self.column(index)?.decryptedBytes(encryptor: encryptor, context: context)
    }

    /// Decrypt column by name and return as `Int32`.
    ///
    /// Returns `nil` if the row has no column with this name or the value is null. Throws as the
    /// ``CassandraClient/Column`` method of the same name does.
    public func decryptedInt32(
        _ name: String,
        encryptor: CassandraClient.Encryptor,
        context: CassandraClient.EncryptionContext
    ) throws -> Int32? {
        try self.column(name)?.decryptedInt32(encryptor: encryptor, context: context)
    }

    /// Decrypt column by index and return as `Int32`.
    ///
    /// Returns `nil` if the row has no column at this index or the value is null. Throws as the
    /// ``CassandraClient/Column`` method of the same name does.
    public func decryptedInt32(
        _ index: Int,
        encryptor: CassandraClient.Encryptor,
        context: CassandraClient.EncryptionContext
    ) throws -> Int32? {
        try self.column(index)?.decryptedInt32(encryptor: encryptor, context: context)
    }

    /// Decrypt column by name and return as `Int64`.
    ///
    /// Returns `nil` if the row has no column with this name or the value is null. Throws as the
    /// ``CassandraClient/Column`` method of the same name does.
    public func decryptedInt64(
        _ name: String,
        encryptor: CassandraClient.Encryptor,
        context: CassandraClient.EncryptionContext
    ) throws -> Int64? {
        try self.column(name)?.decryptedInt64(encryptor: encryptor, context: context)
    }

    /// Decrypt column by index and return as `Int64`.
    ///
    /// Returns `nil` if the row has no column at this index or the value is null. Throws as the
    /// ``CassandraClient/Column`` method of the same name does.
    public func decryptedInt64(
        _ index: Int,
        encryptor: CassandraClient.Encryptor,
        context: CassandraClient.EncryptionContext
    ) throws -> Int64? {
        try self.column(index)?.decryptedInt64(encryptor: encryptor, context: context)
    }

    /// Decrypt column by name and return as `Double`.
    ///
    /// Returns `nil` if the row has no column with this name or the value is null. Throws as the
    /// ``CassandraClient/Column`` method of the same name does.
    public func decryptedDouble(
        _ name: String,
        encryptor: CassandraClient.Encryptor,
        context: CassandraClient.EncryptionContext
    ) throws -> Double? {
        try self.column(name)?.decryptedDouble(encryptor: encryptor, context: context)
    }

    /// Decrypt column by index and return as `Double`.
    ///
    /// Returns `nil` if the row has no column at this index or the value is null. Throws as the
    /// ``CassandraClient/Column`` method of the same name does.
    public func decryptedDouble(
        _ index: Int,
        encryptor: CassandraClient.Encryptor,
        context: CassandraClient.EncryptionContext
    ) throws -> Double? {
        try self.column(index)?.decryptedDouble(encryptor: encryptor, context: context)
    }

    /// Decrypt column by name and return as `UUID`.
    ///
    /// Returns `nil` if the row has no column with this name or the value is null. Throws as the
    /// ``CassandraClient/Column`` method of the same name does.
    public func decryptedUUID(
        _ name: String,
        encryptor: CassandraClient.Encryptor,
        context: CassandraClient.EncryptionContext
    ) throws -> Foundation.UUID? {
        try self.column(name)?.decryptedUUID(encryptor: encryptor, context: context)
    }

    /// Decrypt column by index and return as `UUID`.
    ///
    /// Returns `nil` if the row has no column at this index or the value is null. Throws as the
    /// ``CassandraClient/Column`` method of the same name does.
    public func decryptedUUID(
        _ index: Int,
        encryptor: CassandraClient.Encryptor,
        context: CassandraClient.EncryptionContext
    ) throws -> Foundation.UUID? {
        try self.column(index)?.decryptedUUID(encryptor: encryptor, context: context)
    }

    /// Decrypt column by name and return as `Date`.
    ///
    /// Returns `nil` if the row has no column with this name or the value is null. Throws as the
    /// ``CassandraClient/Column`` method of the same name does.
    public func decryptedDate(
        _ name: String,
        encryptor: CassandraClient.Encryptor,
        context: CassandraClient.EncryptionContext
    ) throws -> Foundation.Date? {
        try self.column(name)?.decryptedDate(encryptor: encryptor, context: context)
    }

    /// Decrypt column by index and return as `Date`.
    ///
    /// Returns `nil` if the row has no column at this index or the value is null. Throws as the
    /// ``CassandraClient/Column`` method of the same name does.
    public func decryptedDate(
        _ index: Int,
        encryptor: CassandraClient.Encryptor,
        context: CassandraClient.EncryptionContext
    ) throws -> Foundation.Date? {
        try self.column(index)?.decryptedDate(encryptor: encryptor, context: context)
    }
}
