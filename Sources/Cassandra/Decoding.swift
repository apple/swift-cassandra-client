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

import Foundation  // for date and uuid

extension CassandraClient {
    internal struct RowDecoder: Decoder {
        private let row: Row

        var codingPath = [CodingKey]()

        var userInfo = [CodingUserInfoKey: Any]()

        init(row: Row) {
            self.row = row
        }

        /// Create a decoder with encryption support for decoding `Encrypted<T>` fields.
        init(row: Row, encryptor: Encryptor, rowContext: EncryptionContext.Base) {
            self.row = row
            self.userInfo[.cassandraEncryptor] = encryptor
            self.userInfo[.cassandraRowContext] = rowContext
        }

        public func container<Key>(keyedBy _: Key.Type) throws -> KeyedDecodingContainer<Key> {
            KeyedDecodingContainer(RowDecodingContainer<Key>(row: self.row, userInfo: self.userInfo))
        }

        public func unkeyedContainer() throws -> UnkeyedDecodingContainer {
            throw DecodingError.unsupportedOperation("unkeyedContainer not supported", codingPath: self.codingPath)
        }

        public func singleValueContainer() throws -> SingleValueDecodingContainer {
            throw DecodingError.unsupportedOperation(
                "singleValueContainer not supported",
                codingPath: self.codingPath
            )
        }
    }

    private struct RowDecodingContainer<Key: CodingKey>: KeyedDecodingContainerProtocol {
        private let row: Row
        private let userInfo: [CodingUserInfoKey: Any]

        public var codingPath = [CodingKey]()

        init(row: Row, userInfo: [CodingUserInfoKey: Any] = [:]) {
            self.row = row
            self.userInfo = userInfo
        }

        public var allKeys: [Key] {
            []
        }

        public func contains(_ key: Key) -> Bool {
            let column: Column? = self.row.column(key.stringValue)
            return column != nil
        }

        public func decodeNil(forKey key: Key) throws -> Bool {
            guard let column: Column = row.column(key.stringValue) else {
                throw DecodingError.columnMissing(forKey: key, codingPath: self.codingPath)
            }
            return column.isNull()
        }

        /// The error for a typed column read that produced `nil`. The typed accessors collapse four
        /// distinct causes into `nil` — a column the row lacks, a NULL value, a stored type that cannot
        /// convert, and a text column whose bytes are not valid UTF-8 — so probe the untyped accessor
        /// to tell them apart.
        ///
        /// The probe repeats the lookup the caller just made. That is deliberate: it runs only once that
        /// lookup has already returned `nil`, so it never costs the success path, and classifying here
        /// rather than at each call site keeps every one of them a single `throw`.
        private func columnFailure(_ type: Any.Type, forKey key: Key) -> Swift.DecodingError {
            guard let column: Column = self.row.column(key.stringValue) else {
                return .columnMissing(forKey: key, codingPath: self.codingPath)
            }
            guard !column.isNull() else {
                return .columnNull(type, forKey: key, codingPath: self.codingPath)
            }
            // A textual column that cannot produce a `String` holds bytes that are not valid UTF-8. The
            // column type is what the property asked for, so this is corruption, not a mismatch.
            if type == String.self, column.isTextType {
                return .malformedPayload(
                    "value for \(key.stringValue) is not valid UTF-8",
                    forKey: key,
                    codingPath: self.codingPath
                )
            }
            return .columnTypeMismatch(type, forKey: key, codingPath: self.codingPath)
        }

        public func decode(_: Bool.Type, forKey key: Key) throws -> Bool {
            guard let value: Bool = row.column(key.stringValue) else {
                throw self.columnFailure(Bool.self, forKey: key)
            }
            return value
        }

        public func decode(_: Int.Type, forKey key: Key) throws -> Int {
            guard let value: Int32 = row.column(key.stringValue) else {
                throw self.columnFailure(Int.self, forKey: key)
            }
            return Int(value)  // will always fit since storage is 32
        }

        public func decode(_: Int8.Type, forKey key: Key) throws -> Int8 {
            guard let value: Int8 = row.column(key.stringValue) else {
                throw self.columnFailure(Int8.self, forKey: key)
            }
            return value
        }

        public func decode(_: Int16.Type, forKey key: Key) throws -> Int16 {
            guard let value: Int16 = row.column(key.stringValue) else {
                throw self.columnFailure(Int16.self, forKey: key)
            }
            return value
        }

        public func decode(_: Int32.Type, forKey key: Key) throws -> Int32 {
            guard let value: Int32 = row.column(key.stringValue) else {
                throw self.columnFailure(Int32.self, forKey: key)
            }
            return value
        }

        public func decode(_: Int64.Type, forKey key: Key) throws -> Int64 {
            guard let value: Int64 = row.column(key.stringValue) else {
                throw self.columnFailure(Int64.self, forKey: key)
            }
            return value
        }

        public func decode(_: UInt.Type, forKey key: Key) throws -> UInt {
            throw DecodingError.unsupportedType(
                UInt.self,
                forKey: key,
                codingPath: self.codingPath,
                "UInt is not supported"
            )
        }

        public func decode(_: UInt8.Type, forKey key: Key) throws -> UInt8 {
            throw DecodingError.unsupportedType(
                UInt8.self,
                forKey: key,
                codingPath: self.codingPath,
                "UInt8 is not supported"
            )
        }

        public func decode(_: UInt16.Type, forKey key: Key) throws -> UInt16 {
            throw DecodingError.unsupportedType(
                UInt16.self,
                forKey: key,
                codingPath: self.codingPath,
                "UInt16 is not supported"
            )
        }

        public func decode(_: UInt32.Type, forKey key: Key) throws -> UInt32 {
            throw DecodingError.unsupportedType(
                UInt32.self,
                forKey: key,
                codingPath: self.codingPath,
                "UInt32 is not supported"
            )
        }

        public func decode(_: UInt64.Type, forKey key: Key) throws -> UInt64 {
            throw DecodingError.unsupportedType(
                UInt64.self,
                forKey: key,
                codingPath: self.codingPath,
                "UInt64 is not supported"
            )
        }

        public func decode(_: Float.Type, forKey key: Key) throws -> Float {
            guard let value: Float32 = row.column(key.stringValue) else {
                throw self.columnFailure(Float.self, forKey: key)
            }
            return value
        }

        public func decode(_: Double.Type, forKey key: Key) throws -> Double {
            guard let value: Double = row.column(key.stringValue) else {
                throw self.columnFailure(Double.self, forKey: key)
            }
            return value
        }

        public func decode(_: String.Type, forKey key: Key) throws -> String {
            guard let value: String = row.column(key.stringValue) else {
                throw self.columnFailure(String.self, forKey: key)
            }
            return value
        }

        // FIXME: is there a nicer way?
        public func decode<T: Decodable>(_ type: T.Type, forKey key: Key) throws -> T {
            // Encrypted types — decrypt column and deserialize
            if type == Encrypted<String>.self {
                let data = try decryptColumnData(key: key, as: type)
                guard let string = String(data: data, encoding: .utf8) else {
                    throw DecodingError.malformedPayload(
                        "Decrypted data for \(key.stringValue) is not valid UTF-8",
                        forKey: key,
                        codingPath: self.codingPath
                    )
                }
                return Encrypted<String>(string) as! T
            } else if type == Encrypted<Int32>.self {
                let data = try decryptColumnData(key: key, as: type)
                guard data.count == 4 else {
                    throw DecodingError.malformedPayload(
                        "Expected 4 bytes for Int32, got \(data.count)",
                        forKey: key,
                        codingPath: self.codingPath
                    )
                }
                guard let value = data.parseInt32BigEndian() else {
                    throw DecodingError.malformedPayload(
                        "Expected 4 bytes for Int32, got \(data.count)",
                        forKey: key,
                        codingPath: self.codingPath
                    )
                }
                return Encrypted<Int32>(value) as! T
            } else if type == Encrypted<Int64>.self {
                let data = try decryptColumnData(key: key, as: type)
                guard data.count == 8 else {
                    throw DecodingError.malformedPayload(
                        "Expected 8 bytes for Int64, got \(data.count)",
                        forKey: key,
                        codingPath: self.codingPath
                    )
                }
                guard let value = data.parseInt64BigEndian() else {
                    throw DecodingError.malformedPayload(
                        "Expected 8 bytes for Int64, got \(data.count)",
                        forKey: key,
                        codingPath: self.codingPath
                    )
                }
                return Encrypted<Int64>(value) as! T
            } else if type == Encrypted<Double>.self {
                let data = try decryptColumnData(key: key, as: type)
                guard data.count == 8 else {
                    throw DecodingError.malformedPayload(
                        "Expected 8 bytes for Double, got \(data.count)",
                        forKey: key,
                        codingPath: self.codingPath
                    )
                }
                guard let bits = data.parseUInt64BigEndian() else {
                    throw DecodingError.malformedPayload(
                        "Expected 8 bytes for Double, got \(data.count)",
                        forKey: key,
                        codingPath: self.codingPath
                    )
                }
                return Encrypted<Double>(Double(bitPattern: bits)) as! T
            } else if type == Encrypted<Foundation.UUID>.self {
                let data = try decryptColumnData(key: key, as: type)
                guard data.count == 16 else {
                    throw DecodingError.malformedPayload(
                        "Expected 16 bytes for UUID, got \(data.count)",
                        forKey: key,
                        codingPath: self.codingPath
                    )
                }
                let u: uuid_t = (
                    data[0], data[1], data[2], data[3], data[4], data[5], data[6], data[7],
                    data[8], data[9], data[10], data[11], data[12], data[13], data[14], data[15]
                )
                return Encrypted<Foundation.UUID>(Foundation.UUID(uuid: u)) as! T
            } else if type == Encrypted<[UInt8]>.self {
                let data = try decryptColumnData(key: key, as: type)
                return Encrypted<[UInt8]>(Array(data)) as! T
            } else if type == Encrypted<Foundation.Date>.self {
                let data = try decryptColumnData(key: key, as: type)
                guard data.count == 8 else {
                    throw DecodingError.malformedPayload(
                        "Expected 8 bytes for Date, got \(data.count)",
                        forKey: key,
                        codingPath: self.codingPath
                    )
                }
                guard let millis = data.parseInt64BigEndian() else {
                    throw DecodingError.malformedPayload(
                        "Expected 8 bytes for Date, got \(data.count)",
                        forKey: key,
                        codingPath: self.codingPath
                    )
                }
                return Encrypted<Foundation.Date>(Foundation.Date(timeIntervalSince1970: Double(millis) / 1000.0)) as! T
            } else if type == [UInt8].self {
                guard let value: [UInt8] = row.column(key.stringValue) else {
                    throw self.columnFailure(type, forKey: key)
                }
                return value as! T
            } else if type == Foundation.Date.self {
                guard let value: Int64 = row.column(key.stringValue)?.timestamp else {
                    throw self.columnFailure(type, forKey: key)
                }
                return Foundation.Date(timeIntervalSince1970: Double(value) / 1000) as! T
            } else if type == Foundation.UUID.self {
                guard let value: Foundation.UUID = row.column(key.stringValue)?.uuid else {
                    throw self.columnFailure(type, forKey: key)
                }
                return value as! T
            } else if type == TimeBasedUUID.self {
                guard let value: TimeBasedUUID = row.column(key.stringValue)?.timeuuid else {
                    throw self.columnFailure(type, forKey: key)
                }
                return value as! T
            } else if type == [Int8].self {
                guard let value: [Int8] = row.column(key.stringValue) else {
                    throw self.columnFailure(type, forKey: key)
                }
                return value as! T
            } else if type == [Int16].self {
                guard let value: [Int16] = row.column(key.stringValue) else {
                    throw self.columnFailure(type, forKey: key)
                }
                return value as! T
            } else if type == [Int32].self {
                guard let value: [Int32] = row.column(key.stringValue) else {
                    throw self.columnFailure(type, forKey: key)
                }
                return value as! T
            } else if type == [Int64].self {
                guard let value: [Int64] = row.column(key.stringValue) else {
                    throw self.columnFailure(type, forKey: key)
                }
                return value as! T
            } else if type == [Float32].self {
                guard let value: [Float32] = row.column(key.stringValue) else {
                    throw self.columnFailure(type, forKey: key)
                }
                return value as! T
            } else if type == [Double].self {
                guard let value: [Double] = row.column(key.stringValue) else {
                    throw self.columnFailure(type, forKey: key)
                }
                return value as! T
            } else if type == [String].self {
                guard let value: [String] = row.column(key.stringValue) else {
                    throw self.columnFailure(type, forKey: key)
                }
                return value as! T
            } else if type == [Foundation.UUID].self {
                guard let value: [Foundation.UUID] = row.column(key.stringValue) else {
                    throw self.columnFailure(type, forKey: key)
                }
                return value as! T
            } else if type == Foundation.Decimal.self {
                guard let value: Foundation.Decimal = row.column(key.stringValue)?.decimal else {
                    throw self.columnFailure(type, forKey: key)
                }
                return value as! T
            } else if type == [Foundation.Decimal].self {
                guard let value: [Foundation.Decimal] = row.column(key.stringValue) else {
                    throw self.columnFailure(type, forKey: key)
                }
                return value as! T
            } else {
                guard let column: Column = row.column(key.stringValue) else {
                    throw self.columnFailure(type, forKey: key)
                }
                guard column.valueIsUDT || column.valueIsList else {
                    throw DecodingError.unsupportedType(
                        type,
                        forKey: key,
                        codingPath: self.codingPath,
                        "Decoding of \(type) is not supported."
                    )
                }
                return try T(from: CassandraClient.UDTDecoder(column: column))
            }
        }

        public func nestedContainer<NestedKey>(
            keyedBy _: NestedKey.Type,
            forKey key: Key
        ) throws
            -> KeyedDecodingContainer<NestedKey>
        {
            throw DecodingError.unsupportedOperation(
                "nested containers are not supported",
                codingPath: self.codingPath + [key]
            )
        }

        public func nestedUnkeyedContainer(forKey key: Key) throws -> UnkeyedDecodingContainer {
            throw DecodingError.unsupportedOperation(
                "nested unkeyed containers are not supported",
                codingPath: self.codingPath + [key]
            )
        }

        private func _superDecoder(forKey key: __owned CodingKey) throws -> Decoder {
            throw DecodingError.unsupportedOperation(
                "superDecoder is not supported",
                codingPath: self.codingPath + [key]
            )
        }

        public func superDecoder() throws -> Decoder {
            throw DecodingError.unsupportedOperation(
                "superDecoder is not supported",
                codingPath: self.codingPath
            )
        }

        public func superDecoder(forKey key: Key) throws -> Decoder {
            throw DecodingError.unsupportedOperation(
                "superDecoder is not supported",
                codingPath: self.codingPath + [key]
            )
        }

        /// Decrypt column data using encryptor and context from userInfo. `type` is the type the
        /// caller asked for, reported if the column is null.
        private func decryptColumnData(key: Key, as type: Any.Type) throws -> Data {
            guard let encryptor = userInfo[.cassandraEncryptor] as? CassandraClient.Encryptor else {
                throw CassandraClient.Error.encryptionConfigError(
                    "Encryptor not provided in decoder userInfo. Use RowDecoder(row:encryptor:rowContext:)"
                )
            }
            guard let rowContext = userInfo[.cassandraRowContext] as? CassandraClient.EncryptionContext.Base else {
                throw CassandraClient.Error.encryptionConfigError(
                    "EncryptionContext.Base missing from decoder userInfo"
                )
            }
            let context = rowContext.forColumn(key.stringValue)
            guard let column: Column = row.column(key.stringValue) else {
                throw DecodingError.columnMissing(forKey: key, codingPath: self.codingPath)
            }
            guard let data = try column.decryptedData(encryptor: encryptor, context: context) else {
                throw DecodingError.columnNull(type, forKey: key, codingPath: self.codingPath)
            }
            return data
        }
    }
}

extension Swift.DecodingError {
    /// A column the row does not contain.
    fileprivate static func columnMissing(
        forKey key: some CodingKey,
        codingPath: [CodingKey]
    ) -> Swift.DecodingError {
        .keyNotFound(
            key,
            Context(
                codingPath: codingPath,
                debugDescription: "value for \(key.stringValue) not found."
            )
        )
    }

    /// A column holding NULL, read into a non-Optional property. Optionals never reach here: they
    /// route through `decodeIfPresent` to `decodeNil(forKey:)`.
    fileprivate static func columnNull(
        _ type: Any.Type,
        forKey key: some CodingKey,
        codingPath: [CodingKey]
    ) -> Swift.DecodingError {
        .valueNotFound(
            type,
            Context(
                codingPath: codingPath + [key],
                debugDescription: "value for \(key.stringValue) is null; declare the property Optional."
            )
        )
    }

    /// A column present in the row whose stored type cannot produce `type`.
    fileprivate static func columnTypeMismatch(
        _ type: Any.Type,
        forKey key: some CodingKey,
        codingPath: [CodingKey]
    ) -> Swift.DecodingError {
        .typeMismatch(
            type,
            Context(
                codingPath: codingPath + [key],
                debugDescription: "value for \(key.stringValue) is of incorrect data type."
            )
        )
    }

    /// A type this decoder cannot produce, whatever the row holds.
    fileprivate static func unsupportedType(
        _ type: Any.Type,
        forKey key: some CodingKey,
        codingPath: [CodingKey],
        _ description: String
    ) -> Swift.DecodingError {
        .typeMismatch(type, Context(codingPath: codingPath + [key], debugDescription: description))
    }

    /// A container operation this decoder does not implement. A row is flat, so there is no
    /// requested type to report.
    fileprivate static func unsupportedOperation(
        _ description: String,
        codingPath: [CodingKey]
    ) -> Swift.DecodingError {
        .dataCorrupted(Context(codingPath: codingPath, debugDescription: description))
    }

    /// Stored bytes that do not match the shape the requested type needs.
    fileprivate static func malformedPayload(
        _ description: String,
        forKey key: some CodingKey,
        codingPath: [CodingKey]
    ) -> Swift.DecodingError {
        .dataCorrupted(Context(codingPath: codingPath + [key], debugDescription: description))
    }
}

// MARK: - UDT decoding

extension CassandraClient {
    /// Decodes a UDT column (or a `list`/`set` of UDTs) into a `Decodable` value.
    internal struct UDTDecoder: Decoder {
        private let column: Column

        var codingPath = [CodingKey]()
        var userInfo = [CodingUserInfoKey: Any]()

        init(column: Column) {
            self.column = column
        }

        func container<Key>(keyedBy _: Key.Type) throws -> KeyedDecodingContainer<Key> {
            KeyedDecodingContainer(UDTFieldContainer<Key>(column: self.column))
        }

        func unkeyedContainer() throws -> UnkeyedDecodingContainer {
            guard let elements = self.column.udtArray else {
                throw Swift.DecodingError.typeMismatch(
                    [Any].self,
                    .init(codingPath: self.codingPath, debugDescription: "expected a list of UDTs")
                )
            }
            return UDTArrayContainer(elements: elements)
        }

        func singleValueContainer() throws -> SingleValueDecodingContainer {
            throw DecodingError.unsupportedOperation("singleValueContainer not supported", codingPath: self.codingPath)
        }
    }

    private struct UDTFieldContainer<Key: CodingKey>: KeyedDecodingContainerProtocol {
        private let column: Column

        var codingPath = [CodingKey]()
        var allKeys: [Key] { [] }

        init(column: Column) {
            self.column = column
        }

        private func field(_ key: Key) throws -> Column {
            guard let field = self.column.field(key.stringValue) else {
                throw DecodingError.columnMissing(forKey: key, codingPath: self.codingPath)
            }
            return field
        }

        private func unwrap<T>(_ value: T?, _ key: Key) throws -> T {
            guard let value else {
                throw DecodingError.columnTypeMismatch(T.self, forKey: key, codingPath: self.codingPath)
            }
            return value
        }

        private func unsupported(_ type: Any.Type, _ key: Key) -> Swift.DecodingError {
            .unsupportedType(type, forKey: key, codingPath: self.codingPath, "Decoding of \(type) is not supported.")
        }

        func contains(_ key: Key) -> Bool {
            self.column.field(key.stringValue) != nil
        }

        func decodeNil(forKey key: Key) throws -> Bool {
            guard let field = self.column.field(key.stringValue) else { return true }
            return field.isNull()
        }

        func decode(_: Bool.Type, forKey key: Key) throws -> Bool {
            try self.unwrap(try self.field(key).bool, key)
        }

        func decode(_: Int.Type, forKey key: Key) throws -> Int {
            Int(try self.unwrap(try self.field(key).int32, key))
        }

        func decode(_: Int8.Type, forKey key: Key) throws -> Int8 {
            try self.unwrap(try self.field(key).int8, key)
        }

        func decode(_: Int16.Type, forKey key: Key) throws -> Int16 {
            try self.unwrap(try self.field(key).int16, key)
        }

        func decode(_: Int32.Type, forKey key: Key) throws -> Int32 {
            try self.unwrap(try self.field(key).int32, key)
        }

        func decode(_: Int64.Type, forKey key: Key) throws -> Int64 {
            try self.unwrap(try self.field(key).int64, key)
        }

        func decode(_: Float.Type, forKey key: Key) throws -> Float {
            try self.unwrap(try self.field(key).float32, key)
        }

        func decode(_: Double.Type, forKey key: Key) throws -> Double {
            try self.unwrap(try self.field(key).double, key)
        }

        func decode(_: String.Type, forKey key: Key) throws -> String {
            try self.unwrap(try self.field(key).string, key)
        }

        func decode(_: UInt.Type, forKey key: Key) throws -> UInt { throw self.unsupported(UInt.self, key) }
        func decode(_: UInt8.Type, forKey key: Key) throws -> UInt8 { throw self.unsupported(UInt8.self, key) }
        func decode(_: UInt16.Type, forKey key: Key) throws -> UInt16 { throw self.unsupported(UInt16.self, key) }
        func decode(_: UInt32.Type, forKey key: Key) throws -> UInt32 { throw self.unsupported(UInt32.self, key) }
        func decode(_: UInt64.Type, forKey key: Key) throws -> UInt64 { throw self.unsupported(UInt64.self, key) }

        func decode<T: Decodable>(_ type: T.Type, forKey key: Key) throws -> T {
            let field = try self.field(key)
            if let value = decodeKnownType(type, from: field) {
                return value
            }
            guard field.valueIsUDT || field.valueIsList else {
                throw DecodingError.unsupportedType(
                    type,
                    forKey: key,
                    codingPath: self.codingPath,
                    "Decoding of \(type) is not supported."
                )
            }
            return try T(from: UDTDecoder(column: field))
        }

        func nestedContainer<NestedKey>(
            keyedBy _: NestedKey.Type,
            forKey _: Key
        ) throws
            -> KeyedDecodingContainer<NestedKey>
        {
            throw DecodingError.unsupportedOperation("not supported for UDTs", codingPath: self.codingPath)
        }

        func nestedUnkeyedContainer(forKey _: Key) throws -> UnkeyedDecodingContainer {
            throw DecodingError.unsupportedOperation("not supported for UDTs", codingPath: self.codingPath)
        }

        func superDecoder() throws -> Decoder {
            throw DecodingError.unsupportedOperation("not supported for UDTs", codingPath: self.codingPath)
        }
        func superDecoder(forKey _: Key) throws -> Decoder {
            throw DecodingError.unsupportedOperation("not supported for UDTs", codingPath: self.codingPath)
        }
    }

    private struct UDTArrayContainer: UnkeyedDecodingContainer {
        private let elements: [Column]

        var codingPath = [CodingKey]()
        var count: Int? { self.elements.count }
        var isAtEnd: Bool { self.currentIndex >= self.elements.count }
        private(set) var currentIndex = 0

        init(elements: [Column]) {
            self.elements = elements
        }

        private func unsupported(_ type: Any.Type) -> Swift.DecodingError {
            .typeMismatch(
                type,
                .init(codingPath: self.codingPath, debugDescription: "A list element must be a UDT, not \(type).")
            )
        }

        private func atEndError(_ type: Any.Type) -> Swift.DecodingError {
            .valueNotFound(
                type,
                .init(codingPath: self.codingPath, debugDescription: "No more elements in the list.")
            )
        }

        mutating func decodeNil() throws -> Bool {
            guard !self.isAtEnd else { throw self.atEndError(Any?.self) }
            guard self.elements[self.currentIndex].isNull() else { return false }
            self.currentIndex += 1
            return true
        }

        mutating func decode<T: Decodable>(_: T.Type) throws -> T {
            guard !self.isAtEnd else { throw self.atEndError(T.self) }
            let element = self.elements[self.currentIndex]
            self.currentIndex += 1
            return try T(from: UDTDecoder(column: element))
        }

        mutating func decode(_: Bool.Type) throws -> Bool { throw self.unsupported(Bool.self) }
        mutating func decode(_: String.Type) throws -> String { throw self.unsupported(String.self) }
        mutating func decode(_: Double.Type) throws -> Double { throw self.unsupported(Double.self) }
        mutating func decode(_: Float.Type) throws -> Float { throw self.unsupported(Float.self) }
        mutating func decode(_: Int.Type) throws -> Int { throw self.unsupported(Int.self) }
        mutating func decode(_: Int8.Type) throws -> Int8 { throw self.unsupported(Int8.self) }
        mutating func decode(_: Int16.Type) throws -> Int16 { throw self.unsupported(Int16.self) }
        mutating func decode(_: Int32.Type) throws -> Int32 { throw self.unsupported(Int32.self) }
        mutating func decode(_: Int64.Type) throws -> Int64 { throw self.unsupported(Int64.self) }
        mutating func decode(_: UInt.Type) throws -> UInt { throw self.unsupported(UInt.self) }
        mutating func decode(_: UInt8.Type) throws -> UInt8 { throw self.unsupported(UInt8.self) }
        mutating func decode(_: UInt16.Type) throws -> UInt16 { throw self.unsupported(UInt16.self) }
        mutating func decode(_: UInt32.Type) throws -> UInt32 { throw self.unsupported(UInt32.self) }
        mutating func decode(_: UInt64.Type) throws -> UInt64 { throw self.unsupported(UInt64.self) }

        mutating func nestedContainer<NestedKey>(
            keyedBy _: NestedKey.Type
        ) throws
            -> KeyedDecodingContainer<NestedKey>
        {
            throw DecodingError.unsupportedOperation("not supported for UDTs", codingPath: self.codingPath)
        }

        mutating func nestedUnkeyedContainer() throws -> UnkeyedDecodingContainer {
            throw DecodingError.unsupportedOperation("not supported for UDTs", codingPath: self.codingPath)
        }

        mutating func superDecoder() throws -> Decoder {
            throw DecodingError.unsupportedOperation("not supported for UDTs", codingPath: self.codingPath)
        }
    }
}

/// Decode the scalar/array types a UDT field may hold; returns `nil` if `type` is not one of them.
private func decodeKnownType<T: Decodable>(_ type: T.Type, from column: CassandraClient.Column) -> T? {
    switch type {
    case is Foundation.UUID.Type:
        return column.uuid as? T
    case is TimeBasedUUID.Type:
        return column.timeuuid as? T
    case is Foundation.Date.Type:
        return column.timestamp.map { Foundation.Date(timeIntervalSince1970: Double($0) / 1000) } as? T
    case is [UInt8].Type:
        return column.bytes as? T
    case is [Int8].Type:
        return column.int8Array as? T
    case is [Int16].Type:
        return column.int16Array as? T
    case is [Int32].Type:
        return column.int32Array as? T
    case is [Int64].Type:
        return column.int64Array as? T
    case is [Float32].Type:
        return column.float32Array as? T
    case is [Double].Type:
        return column.doubleArray as? T
    case is [String].Type:
        return column.stringArray as? T
    case is [Foundation.UUID].Type:
        return column.uuidArray as? T
    case is Foundation.Decimal.Type:
        return column.decimal as? T
    default:
        return nil
    }
}
