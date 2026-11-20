//===----------------------------------------------------------------------===//
//
// This source file is part of the Swift Cassandra Client open source project
//
// Copyright (c) 2025 Apple Inc. and the Swift Cassandra Client project authors
// Licensed under Apache License v2.0
//
// See LICENSE.txt for license information
// See CONTRIBUTORS.txt for the list of Swift Cassandra Client project authors
//
// SPDX-License-Identifier: Apache-2.0
//
//===----------------------------------------------------------------------===//

import Foundation

extension CassandraClient {
    /// Convert a `Foundation.Decimal` to Cassandra's DECIMAL wire form: a big-endian two's-complement
    /// unscaled integer (`varint`) and an `Int32` `scale`, where value = unscaled * 10^(-scale).
    internal static func decimalToVarint(_ value: Foundation.Decimal) throws -> (varint: [UInt8], scale: Int32) {
        guard !value.isNaN else {
            throw CassandraClient.Error.badParams("NaN cannot be encoded as a DECIMAL")
        }
        if value.isZero {
            return ([0x00], 0)
        }

        let negative = value < 0
        var magnitude = negative ? -value : value

        // Scale up until the magnitude is integer-valued; this avoids relying on the decimal's
        // internal exponent and never yields a negative scale.
        var scale: Int32 = 0
        while !isInteger(magnitude) {
            magnitude *= 10
            scale += 1
        }

        var bytes = magnitudeBytes(magnitude)
        if negative {
            bytes = twosComplement(bytes)
        }
        return (bytes, scale)
    }

    /// Convert Cassandra's DECIMAL wire form back to a `Foundation.Decimal`.
    /// Returns `nil` if the value exceeds `Foundation.Decimal`'s representable range.
    internal static func varintToDecimal(varint: [UInt8], scale: Int32) -> Foundation.Decimal? {
        guard let first = varint.first else {
            return nil
        }

        // Work in decimal digits rather than `Decimal` arithmetic so that every digit is exact.
        // Trailing zeros fold into the exponent, so e.g. 10^55 (24 bytes on the wire) still decodes.
        let negative = (first & 0x80) != 0
        let magnitude = negative ? negated(varint) : varint
        var digits = decimalDigits(bigEndian: magnitude)

        let trailingZeros = digits.reversed().prefix(while: { $0 == 0 }).count
        if trailingZeros == digits.count {
            return Foundation.Decimal(0)
        }
        digits.removeLast(trailingZeros)

        // Decimal's significand is a 128-bit unsigned integer, so it holds at most 2^128 - 1.
        guard digits.count < 39 || (digits.count == 39 && digits.lexicographicallyPrecedes(maxSignificandPlusOne))
        else {
            return nil
        }
        // Decimal's exponent is an Int8.
        let exponent = trailingZeros - Int(scale)
        guard (-128...127).contains(exponent) else {
            return nil
        }

        let text = (negative ? "-" : "") + digits.map { String($0) }.joined() + "e\(exponent)"
        return Foundation.Decimal(string: text)
    }

    /// 2^128 as base-10 digit values, used to bound the significand Decimal can hold.
    private static let maxSignificandPlusOne: [UInt8] =
        "340282366920938463463374607431768211456".utf8.map { $0 - 0x30 }

    /// Whether a non-negative decimal has no fractional part.
    private static func isInteger(_ value: Foundation.Decimal) -> Bool {
        var input = value
        var rounded = Foundation.Decimal()
        NSDecimalRound(&rounded, &input, 0, .down)
        return rounded == input
    }

    /// Big-endian magnitude bytes of a non-negative, integer-valued decimal, with a leading `0x00`
    /// inserted when the high bit is set so the value is not misread as negative two's complement.
    ///
    /// Converts the decimal digits to base 256 directly. `NSDecimalNumber` truncating division
    /// can't be used: swift-corelibs-foundation ignores the handler's rounding scale on Linux.
    private static func magnitudeBytes(_ magnitude: Foundation.Decimal) -> [UInt8] {
        var bytes: [UInt8] = []  // little-endian while accumulating
        for digit in magnitude.description.utf8 {
            precondition((0x30...0x39).contains(digit), "expected an integer-valued decimal")
            var carry = Int(digit - 0x30)
            for index in bytes.indices {
                let value = Int(bytes[index]) * 10 + carry
                bytes[index] = UInt8(value & 0xFF)
                carry = value >> 8
            }
            while carry > 0 {
                bytes.append(UInt8(carry & 0xFF))
                carry >>= 8
            }
        }

        if bytes.isEmpty {
            bytes = [0x00]
        }
        bytes.reverse()
        if bytes[0] & 0x80 != 0 {
            bytes.insert(0x00, at: 0)
        }
        return bytes
    }

    /// Base-10 digit values (most significant first) of an unsigned big-endian byte sequence.
    private static func decimalDigits(bigEndian bytes: [UInt8]) -> [UInt8] {
        var digits: [UInt8] = []  // little-endian while accumulating
        for byte in bytes {
            var carry = Int(byte)
            for index in digits.indices {
                let value = Int(digits[index]) * 256 + carry
                digits[index] = UInt8(value % 10)
                carry = value / 10
            }
            while carry > 0 {
                digits.append(UInt8(carry % 10))
                carry /= 10
            }
        }
        return digits.isEmpty ? [0] : digits.reversed()
    }

    /// Two's complement of big-endian magnitude bytes (invert and add one). The input is guaranteed
    /// to have a clear high bit, so the result's high bit is set, marking it negative.
    private static func twosComplement(_ bytes: [UInt8]) -> [UInt8] {
        var result = negated(bytes)
        if result[0] & 0x80 == 0 {
            result.insert(0xFF, at: 0)
        }
        return result
    }

    /// Invert and add one, keeping the same width. Wraps modulo 2^(8 * count).
    private static func negated(_ bytes: [UInt8]) -> [UInt8] {
        var result = bytes.map { ~$0 }
        var carry: UInt16 = 1
        for index in stride(from: result.count - 1, through: 0, by: -1) {
            let sum = UInt16(result[index]) + carry
            result[index] = UInt8(sum & 0xFF)
            carry = sum >> 8
        }
        return result
    }
}
