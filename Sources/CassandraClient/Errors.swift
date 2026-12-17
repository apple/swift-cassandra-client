//===----------------------------------------------------------------------===//
//
// This source file is part of the Swift Cassandra Client open source project
//
// Copyright (c) 2022 Apple Inc. and the Swift Cassandra Client project authors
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

extension CassandraClient {
    /// Possible ``CassandraClient`` errors.
    ///
    /// The `description` argument of each factory is the error's detail message, which ``description``
    /// appends to a label for the error.
    public struct Error: Swift.Error, Equatable, CustomStringConvertible {
        private enum Code: Equatable {
            case rowsExhausted
            case disconnected
            case concurrentPaginationUnsupported

            // lib errors
            case badParams(String)
            case noStreams(String)
            case unableToInit(String)
            case messageEncode(String)
            case hostResolution(String)
            case unexpectedResponse(String)
            case requestQueueFull(String)
            case noAvailableIOThread(String)
            case writeError(String)
            case noHostsAvailable(String)
            case indexOutOfBounds(String)
            case invalidItemCount(String)
            case invalidValueType(String)
            case requestTimedOut(String)
            case unableToSetKeyspace(String)
            case callbackAlreadySet(String)
            case invalidStatementType(String)
            case nameDoesNotExist(String)
            case unableToDetermineProtocol(String)
            case nullValue(String)
            case notImplemented(String)
            case unableToConnect(String)
            case unableToClose(String)
            case noPagingState(String)
            case parameterUnset(String)
            case invalidErrorResultType(String)
            case invalidFutureType(String)
            case internalError(String)
            case invalidCustomType(String)
            case invalidData(String)
            case notEnoughData(String)
            case invalidState(String)
            case noCustomPayload(String)
            // server errors
            case serverError(String)
            case protocolError(String)
            case badCredentials(String)
            case serverUnavailable(String)
            case serverOverloaded(String)
            case serverBootstrapping(String)
            case truncateError(String)
            case writeTimeout(String)
            case readTimeout(String)
            case readFailure(String)
            case functionFailure(String)
            case writeFailure(String)
            case syntaxError(String)
            case unauthorized(String)
            case invalidQuery(String)
            case serverConfigError(String)
            case alreadyExists(String)
            case unprepared(String)
            // tls errors
            case tlsInvalidCert(String)
            case tlsInvalidPrivateKey(String)
            case tlsNoPeerCert(String)
            case tlsInvalidPeerCert(String)
            case tlsIdentityMismatch(String)
            case tlsProtocolError(String)
            case tlsClosed(String)
            // encryption errors
            case encryptionError(String)
            case decryptionError(String)
            case encryptionConfigError(String)
            case keyNotFound(String)
            // catch all
            case other(code: UInt32, description: String?)
        }

        private var code: Code

        private init(code: Code) {
            self.code = code
        }

        init(_ error: CassError, message: String? = .none) {
            let message = message ?? ""
            switch error {
            case CASS_ERROR_LIB_BAD_PARAMS:
                self = .badParams(message)
            case CASS_ERROR_LIB_NO_STREAMS:
                self = .noStreams(message)
            case CASS_ERROR_LIB_UNABLE_TO_INIT:
                self = .unableToInit(message)
            case CASS_ERROR_LIB_MESSAGE_ENCODE:
                self = .messageEncode(message)
            case CASS_ERROR_LIB_HOST_RESOLUTION:
                self = .hostResolution(message)
            case CASS_ERROR_LIB_UNEXPECTED_RESPONSE:
                self = .unexpectedResponse(message)
            case CASS_ERROR_LIB_REQUEST_QUEUE_FULL:
                self = .requestQueueFull(message)
            case CASS_ERROR_LIB_NO_AVAILABLE_IO_THREAD:
                self = .noAvailableIOThread(message)
            case CASS_ERROR_LIB_WRITE_ERROR:
                self = .writeError(message)
            case CASS_ERROR_LIB_NO_HOSTS_AVAILABLE:
                self = .noHostsAvailable(message)
            case CASS_ERROR_LIB_INDEX_OUT_OF_BOUNDS:
                self = .indexOutOfBounds(message)
            case CASS_ERROR_LIB_INVALID_ITEM_COUNT:
                self = .invalidItemCount(message)
            case CASS_ERROR_LIB_INVALID_VALUE_TYPE:
                self = .invalidValueType(message)
            case CASS_ERROR_LIB_REQUEST_TIMED_OUT:
                self = .requestTimedOut(message)
            case CASS_ERROR_LIB_UNABLE_TO_SET_KEYSPACE:
                self = .unableToSetKeyspace(message)
            case CASS_ERROR_LIB_CALLBACK_ALREADY_SET:
                self = .callbackAlreadySet(message)
            case CASS_ERROR_LIB_INVALID_STATEMENT_TYPE:
                self = .invalidStatementType(message)
            case CASS_ERROR_LIB_NAME_DOES_NOT_EXIST:
                self = .nameDoesNotExist(message)
            case CASS_ERROR_LIB_UNABLE_TO_DETERMINE_PROTOCOL:
                self = .unableToDetermineProtocol(message)
            case CASS_ERROR_LIB_NULL_VALUE:
                self = .nullValue(message)
            case CASS_ERROR_LIB_NOT_IMPLEMENTED:
                self = .notImplemented(message)
            case CASS_ERROR_LIB_UNABLE_TO_CONNECT:
                self = .unableToConnect(message)
            case CASS_ERROR_LIB_UNABLE_TO_CLOSE:
                self = .unableToClose(message)
            case CASS_ERROR_LIB_NO_PAGING_STATE:
                self = .noPagingState(message)
            case CASS_ERROR_LIB_PARAMETER_UNSET:
                self = .parameterUnset(message)
            case CASS_ERROR_LIB_INVALID_ERROR_RESULT_TYPE:
                self = .invalidErrorResultType(message)
            case CASS_ERROR_LIB_INVALID_FUTURE_TYPE:
                self = .invalidFutureType(message)
            case CASS_ERROR_LIB_INTERNAL_ERROR:
                self = .internalError(message)
            case CASS_ERROR_LIB_INVALID_CUSTOM_TYPE:
                self = .invalidCustomType(message)
            case CASS_ERROR_LIB_INVALID_DATA:
                self = .invalidData(message)
            case CASS_ERROR_LIB_NOT_ENOUGH_DATA:
                self = .notEnoughData(message)
            case CASS_ERROR_LIB_INVALID_STATE:
                self = .invalidState(message)
            case CASS_ERROR_LIB_NO_CUSTOM_PAYLOAD:
                self = .noCustomPayload(message)
            case CASS_ERROR_SERVER_SERVER_ERROR:
                self = .serverError(message)
            case CASS_ERROR_SERVER_PROTOCOL_ERROR:
                self = .protocolError(message)
            case CASS_ERROR_SERVER_BAD_CREDENTIALS:
                self = .badCredentials(message)
            case CASS_ERROR_SERVER_UNAVAILABLE:
                self = .serverUnavailable(message)
            case CASS_ERROR_SERVER_OVERLOADED:
                self = .serverOverloaded(message)
            case CASS_ERROR_SERVER_IS_BOOTSTRAPPING:
                self = .serverBootstrapping(message)
            case CASS_ERROR_SERVER_TRUNCATE_ERROR:
                self = .truncateError(message)
            case CASS_ERROR_SERVER_WRITE_TIMEOUT:
                self = .writeTimeout(message)
            case CASS_ERROR_SERVER_READ_TIMEOUT:
                self = .readTimeout(message)
            case CASS_ERROR_SERVER_READ_FAILURE:
                self = .readFailure(message)
            case CASS_ERROR_SERVER_FUNCTION_FAILURE:
                self = .functionFailure(message)
            case CASS_ERROR_SERVER_WRITE_FAILURE:
                self = .writeFailure(message)
            case CASS_ERROR_SERVER_SYNTAX_ERROR:
                self = .syntaxError(message)
            case CASS_ERROR_SERVER_UNAUTHORIZED:
                self = .unauthorized(message)
            case CASS_ERROR_SERVER_INVALID_QUERY:
                self = .invalidQuery(message)
            case CASS_ERROR_SERVER_CONFIG_ERROR:
                self = .serverConfigError(message)
            case CASS_ERROR_SERVER_ALREADY_EXISTS:
                self = .alreadyExists(message)
            case CASS_ERROR_SERVER_UNPREPARED:
                self = .unprepared(message)
            case CASS_ERROR_SSL_INVALID_CERT:
                self = .tlsInvalidCert(message)
            case CASS_ERROR_SSL_INVALID_PRIVATE_KEY:
                self = .tlsInvalidPrivateKey(message)
            case CASS_ERROR_SSL_NO_PEER_CERT:
                self = .tlsNoPeerCert(message)
            case CASS_ERROR_SSL_INVALID_PEER_CERT:
                self = .tlsInvalidPeerCert(message)
            case CASS_ERROR_SSL_IDENTITY_MISMATCH:
                self = .tlsIdentityMismatch(message)
            case CASS_ERROR_SSL_PROTOCOL_ERROR:
                self = .tlsProtocolError(message)
            case CASS_ERROR_SSL_CLOSED:
                self = .tlsClosed(message)
            default:
                self = .other(code: error.rawValue, description: message)
            }
        }

        public var description: String {
            switch self.code {
            case .rowsExhausted:
                return "Rows exhausted"
            case .disconnected:
                return "Disconnected"
            case .concurrentPaginationUnsupported:
                return
                    "Concurrent pagination is not supported: another nextPage() call is in flight on this PaginatedRows. Pagination must be driven sequentially."
            case .badParams(let description):
                return "Bad parameters: \(description)"
            case .noStreams(let description):
                return "No streams available: \(description)"
            case .unableToInit(let description):
                return "Unable to initialize: \(description)"
            case .messageEncode(let description):
                return "Unable to encode message: \(description)"
            case .hostResolution(let description):
                return "Unable to resolve host: \(description)"
            case .unexpectedResponse(let description):
                return "Unexpected response from server: \(description)"
            case .requestQueueFull(let description):
                return "The request queue is full: \(description)"
            case .noAvailableIOThread(let description):
                return "No available IO threads: \(description)"
            case .writeError(let description):
                return "Write error: \(description)"
            case .noHostsAvailable(let description):
                return "No hosts available: \(description)"
            case .indexOutOfBounds(let description):
                return "Index out of bounds: \(description)"
            case .invalidItemCount(let description):
                return "Invalid item count: \(description)"
            case .invalidValueType(let description):
                return "Invalid value type: \(description)"
            case .requestTimedOut(let description):
                return "Request timed out: \(description)"
            case .unableToSetKeyspace(let description):
                return "Unable to set keyspace: \(description)"
            case .callbackAlreadySet(let description):
                return "Callback already set: \(description)"
            case .invalidStatementType(let description):
                return "Invalid statement type: \(description)"
            case .nameDoesNotExist(let description):
                return "No value or column for name: \(description)"
            case .unableToDetermineProtocol(let description):
                return "Unable to find supported protocol version: \(description)"
            case .nullValue(let description):
                return "NULL value specified: \(description)"
            case .notImplemented(let description):
                return "Not implemented: \(description)"
            case .unableToConnect(let description):
                return "Unable to connect: \(description)"
            case .unableToClose(let description):
                return "Unable to close: \(description)"
            case .noPagingState(let description):
                return "No paging state: \(description)"
            case .parameterUnset(let description):
                return "Parameter unset: \(description)"
            case .invalidErrorResultType(let description):
                return "Invalid error result type: \(description)"
            case .invalidFutureType(let description):
                return "Invalid future type: \(description)"
            case .internalError(let description):
                return "Internal error: \(description)"
            case .invalidCustomType(let description):
                return "Invalid custom type: \(description)"
            case .invalidData(let description):
                return "Invalid data: \(description)"
            case .notEnoughData(let description):
                return "Not enough data: \(description)"
            case .invalidState(let description):
                return "Invalid state: \(description)"
            case .noCustomPayload(let description):
                return "No custom payload: \(description)"
            case .serverError(let description):
                return "Server error: \(description)"
            case .protocolError(let description):
                return "Protocol error: \(description)"
            case .badCredentials(let description):
                return "Bad credentials: \(description)"
            case .serverUnavailable(let description):
                return "Server unavailable: \(description)"
            case .serverOverloaded(let description):
                return "Server overloaded: \(description)"
            case .serverBootstrapping(let description):
                return "Server bootstrapping: \(description)"
            case .truncateError(let description):
                return "Truncate error: \(description)"
            case .writeTimeout(let description):
                return "Write timeout: \(description)"
            case .readTimeout(let description):
                return "Read timeout: \(description)"
            case .readFailure(let description):
                return "Read failure: \(description)"
            case .functionFailure(let description):
                return "Function failure: \(description)"
            case .writeFailure(let description):
                return "Write failure: \(description)"
            case .syntaxError(let description):
                return "Syntax error: \(description)"
            case .unauthorized(let description):
                return "Unauthorized: \(description)"
            case .invalidQuery(let description):
                return "Invalid query: \(description)"
            case .serverConfigError(let description):
                return "Server configuration error: \(description)"
            case .alreadyExists(let description):
                return "Already exists: \(description)"
            case .unprepared(let description):
                return "Unprepared: \(description)"
            case .tlsInvalidCert(let description):
                return "Unable to load certificate: \(description)"
            case .tlsInvalidPrivateKey(let description):
                return "Unable to load private key: \(description)"
            case .tlsNoPeerCert(let description):
                return "No peer certificate: \(description)"
            case .tlsInvalidPeerCert(let description):
                return "Invalid peer certificate: \(description)"
            case .tlsIdentityMismatch(let description):
                return "Certificate does not match host or IP address: \(description)"
            case .tlsProtocolError(let description):
                return "Protocol error: \(description)"
            case .tlsClosed(let description):
                return "Connection closed: \(description)"
            case .encryptionError(let description):
                return "Encryption error: \(description)"
            case .decryptionError(let description):
                return "Decryption error: \(description)"
            case .encryptionConfigError(let description):
                return "Encryption configuration error: \(description)"
            case .keyNotFound(let description):
                return "Encryption key not found: \(description)"
            case .other(let code, let description):
                return "Other (\(code)): \(description ?? "unknown")"
            }
        }

        /// A fixed label for the error, without the detail message that ``description`` appends.
        ///
        /// Request logs and tracing spans record this, since the detail message can echo server text.
        public var shortDescription: String {
            switch self.code {
            case .rowsExhausted:
                return "Rows exhausted"
            case .disconnected:
                return "Disconnected"
            case .concurrentPaginationUnsupported:
                return "Concurrent pagination unsupported"
            case .badParams:
                return "Bad parameters"
            case .noStreams:
                return "No streams available"
            case .unableToInit:
                return "Unable to initialize"
            case .messageEncode:
                return "Unable to encode message"
            case .hostResolution:
                return "Unable to resolve host"
            case .unexpectedResponse:
                return "Unexpected response from server"
            case .requestQueueFull:
                return "The request queue is full"
            case .noAvailableIOThread:
                return "No available IO threads"
            case .writeError:
                return "Write error"
            case .noHostsAvailable:
                return "No hosts available"
            case .indexOutOfBounds:
                return "Index out of bounds"
            case .invalidItemCount:
                return "Invalid item count"
            case .invalidValueType:
                return "Invalid value type"
            case .requestTimedOut:
                return "Request timed out"
            case .unableToSetKeyspace:
                return "Unable to set keyspace"
            case .callbackAlreadySet:
                return "Callback already set"
            case .invalidStatementType:
                return "Invalid statement type"
            case .nameDoesNotExist:
                return "No value or column for name"
            case .unableToDetermineProtocol:
                return "Unable to find supported protocol version"
            case .nullValue:
                return "NULL value specified"
            case .notImplemented:
                return "Not implemented"
            case .unableToConnect:
                return "Unable to connect"
            case .unableToClose:
                return "Unable to close"
            case .noPagingState:
                return "No paging state"
            case .parameterUnset:
                return "Parameter unset"
            case .invalidErrorResultType:
                return "Invalid error result type"
            case .invalidFutureType:
                return "Invalid future type"
            case .internalError:
                return "Internal error"
            case .invalidCustomType:
                return "Invalid custom type"
            case .invalidData:
                return "Invalid data"
            case .notEnoughData:
                return "Not enough data"
            case .invalidState:
                return "Invalid state"
            case .noCustomPayload:
                return "No custom payload"
            case .serverError:
                return "Server error"
            case .protocolError:
                return "Protocol error"
            case .badCredentials:
                return "Bad credentials"
            case .serverUnavailable:
                return "Server unavailable"
            case .serverOverloaded:
                return "Server overloaded"
            case .serverBootstrapping:
                return "Server bootstrapping"
            case .truncateError:
                return "Truncate error"
            case .writeTimeout:
                return "Write timeout"
            case .readTimeout:
                return "Read timeout"
            case .readFailure:
                return "Read failure"
            case .functionFailure:
                return "Function failure"
            case .writeFailure:
                return "Write failure"
            case .syntaxError:
                return "Syntax error"
            case .unauthorized:
                return "Unauthorized"
            case .invalidQuery:
                return "Invalid query"
            case .serverConfigError:
                return "Server configuration error"
            case .alreadyExists:
                return "Already exists"
            case .unprepared:
                return "Unprepared"
            case .tlsInvalidCert:
                return "Unable to load certificate"
            case .tlsInvalidPrivateKey:
                return "Unable to load private key"
            case .tlsNoPeerCert:
                return "No peer certificate"
            case .tlsInvalidPeerCert:
                return "Invalid peer certificate"
            case .tlsIdentityMismatch:
                return "Certificate does not match host or IP address"
            case .tlsProtocolError:
                return "Protocol error"
            case .tlsClosed:
                return "Connection closed"
            case .encryptionError:
                return "Encryption error"
            case .decryptionError:
                return "Decryption error"
            case .encryptionConfigError:
                return "Encryption configuration error"
            case .keyNotFound:
                return "Encryption key not found"
            case .other(let code, _):
                return "Other (\(code))"
            }
        }

        /// Coarse failure category, used to choose a log level (and, later, a metric tag).
        /// Total over every case; `server` is the explicit default so no failure is left uncategorized.
        internal var category: CassandraClient.ErrorCategory {
            switch self.code {
            case .requestTimedOut, .readTimeout, .writeTimeout, .serverOverloaded, .serverBootstrapping:
                return .transient
            case .noHostsAvailable, .serverUnavailable, .unableToConnect, .hostResolution:
                return .unavailable
            case .syntaxError, .invalidQuery, .unauthorized, .badCredentials,
                .badParams, .invalidValueType, .invalidItemCount, .parameterUnset,
                .indexOutOfBounds, .nameDoesNotExist, .noPagingState, .nullValue,
                .encryptionConfigError, .keyNotFound:
                return .callerFault
            case .invalidFutureType, .invalidErrorResultType, .callbackAlreadySet, .internalError:
                return .wrapperInternal
            // Explicit `server` bucket (no `default:`) so a newly-added `Error.Code` fails to compile until it
            // is deliberately categorised — this function is the single source of truth reused by metrics.
            case .serverError, .protocolError, .readFailure, .writeFailure, .functionFailure, .truncateError,
                .alreadyExists, .serverConfigError, .requestQueueFull, .unprepared,
                .tlsInvalidCert, .tlsInvalidPrivateKey, .tlsNoPeerCert, .tlsInvalidPeerCert,
                .tlsIdentityMismatch, .tlsProtocolError, .tlsClosed,
                .encryptionError, .decryptionError,
                .noStreams, .unableToInit, .messageEncode, .unexpectedResponse, .noAvailableIOThread,
                .writeError, .unableToSetKeyspace, .invalidStatementType, .unableToDetermineProtocol,
                .notImplemented, .unableToClose, .invalidCustomType, .invalidData, .notEnoughData,
                .invalidState, .noCustomPayload,
                .rowsExhausted, .disconnected, .concurrentPaginationUnsupported,
                .other:
                return .server
            }
        }

        /// All rows for a query result have been consumed.
        public static let rowsExhausted = Error(code: .rowsExhausted)

        /// A `nextPage()` call was made while another was still in flight on the same
        /// `PaginatedRows`. Pagination must be driven sequentially (one page at a time).
        public static let concurrentPaginationUnsupported = Error(code: .concurrentPaginationUnsupported)

        /// Unexpected client connection state.
        public static let disconnected = Error(code: .disconnected)

        // lib errors
        /// Driver error `CASS_ERROR_LIB_BAD_PARAMS`: "Bad parameters".
        public static func badParams(_ description: String) -> Error {
            .init(code: .badParams(description))
        }

        /// Driver error `CASS_ERROR_LIB_NO_STREAMS`: "No streams available".
        public static func noStreams(_ description: String) -> Error {
            .init(code: .noStreams(description))
        }

        /// Driver error `CASS_ERROR_LIB_UNABLE_TO_INIT`: "Unable to initialize".
        public static func unableToInit(_ description: String) -> Error {
            .init(code: .unableToInit(description))
        }

        /// Driver error `CASS_ERROR_LIB_MESSAGE_ENCODE`: "Unable to encode message".
        public static func messageEncode(_ description: String) -> Error {
            .init(code: .messageEncode(description))
        }

        /// Driver error `CASS_ERROR_LIB_HOST_RESOLUTION`: "Unable to resolve host".
        public static func hostResolution(_ description: String) -> Error {
            .init(code: .hostResolution(description))
        }

        /// Driver error `CASS_ERROR_LIB_UNEXPECTED_RESPONSE`: "Unexpected response from server".
        public static func unexpectedResponse(_ description: String) -> Error {
            .init(code: .unexpectedResponse(description))
        }

        /// Driver error `CASS_ERROR_LIB_REQUEST_QUEUE_FULL`: "The request queue is full".
        public static func requestQueueFull(_ description: String) -> Error {
            .init(code: .requestQueueFull(description))
        }

        /// Driver error `CASS_ERROR_LIB_NO_AVAILABLE_IO_THREAD`: "No available IO threads".
        public static func noAvailableIOThread(_ description: String) -> Error {
            .init(code: .noAvailableIOThread(description))
        }

        /// Driver error `CASS_ERROR_LIB_WRITE_ERROR`: "Write error".
        public static func writeError(_ description: String) -> Error {
            .init(code: .writeError(description))
        }

        /// Driver error `CASS_ERROR_LIB_NO_HOSTS_AVAILABLE`: "No hosts available".
        public static func noHostsAvailable(_ description: String) -> Error {
            .init(code: .noHostsAvailable(description))
        }

        /// Driver error `CASS_ERROR_LIB_INDEX_OUT_OF_BOUNDS`: "Index out of bounds".
        public static func indexOutOfBounds(_ description: String) -> Error {
            .init(code: .indexOutOfBounds(description))
        }

        /// Driver error `CASS_ERROR_LIB_INVALID_ITEM_COUNT`: "Invalid item count".
        public static func invalidItemCount(_ description: String) -> Error {
            .init(code: .invalidItemCount(description))
        }

        /// Driver error `CASS_ERROR_LIB_INVALID_VALUE_TYPE`: "Invalid value type".
        public static func invalidValueType(_ description: String) -> Error {
            .init(code: .invalidValueType(description))
        }

        /// Driver error `CASS_ERROR_LIB_REQUEST_TIMED_OUT`: "Request timed out".
        public static func requestTimedOut(_ description: String) -> Error {
            .init(code: .requestTimedOut(description))
        }

        /// Driver error `CASS_ERROR_LIB_UNABLE_TO_SET_KEYSPACE`: "Unable to set keyspace".
        public static func unableToSetKeyspace(_ description: String) -> Error {
            .init(code: .unableToSetKeyspace(description))
        }

        /// Driver error `CASS_ERROR_LIB_CALLBACK_ALREADY_SET`: "Callback already set".
        public static func callbackAlreadySet(_ description: String) -> Error {
            .init(code: .callbackAlreadySet(description))
        }

        /// Driver error `CASS_ERROR_LIB_INVALID_STATEMENT_TYPE`: "Invalid statement type".
        public static func invalidStatementType(_ description: String) -> Error {
            .init(code: .invalidStatementType(description))
        }

        /// Driver error `CASS_ERROR_LIB_NAME_DOES_NOT_EXIST`: "No value or column for name".
        public static func nameDoesNotExist(_ description: String) -> Error {
            .init(code: .nameDoesNotExist(description))
        }

        /// Driver error `CASS_ERROR_LIB_UNABLE_TO_DETERMINE_PROTOCOL`: "Unable to find supported protocol version".
        public static func unableToDetermineProtocol(_ description: String) -> Error {
            .init(code: .unableToDetermineProtocol(description))
        }

        /// Driver error `CASS_ERROR_LIB_NULL_VALUE`: "NULL value specified".
        public static func nullValue(_ description: String) -> Error {
            .init(code: .nullValue(description))
        }

        /// Driver error `CASS_ERROR_LIB_NOT_IMPLEMENTED`: "Not implemented".
        public static func notImplemented(_ description: String) -> Error {
            .init(code: .notImplemented(description))
        }

        /// Driver error `CASS_ERROR_LIB_UNABLE_TO_CONNECT`: "Unable to connect".
        public static func unableToConnect(_ description: String) -> Error {
            .init(code: .unableToConnect(description))
        }

        /// Driver error `CASS_ERROR_LIB_UNABLE_TO_CLOSE`: "Unable to close".
        public static func unableToClose(_ description: String) -> Error {
            .init(code: .unableToClose(description))
        }

        /// Driver error `CASS_ERROR_LIB_NO_PAGING_STATE`: "No paging state".
        public static func noPagingState(_ description: String) -> Error {
            .init(code: .noPagingState(description))
        }

        /// Driver error `CASS_ERROR_LIB_PARAMETER_UNSET`: "Parameter unset".
        public static func parameterUnset(_ description: String) -> Error {
            .init(code: .parameterUnset(description))
        }

        /// Driver error `CASS_ERROR_LIB_INVALID_ERROR_RESULT_TYPE`: "Invalid error result type".
        public static func invalidErrorResultType(_ description: String) -> Error {
            .init(code: .invalidErrorResultType(description))
        }

        /// Driver error `CASS_ERROR_LIB_INVALID_FUTURE_TYPE`: "Invalid future type".
        public static func invalidFutureType(_ description: String) -> Error {
            .init(code: .invalidFutureType(description))
        }

        /// Driver error `CASS_ERROR_LIB_INTERNAL_ERROR`: "Internal error".
        public static func internalError(_ description: String) -> Error {
            .init(code: .internalError(description))
        }

        /// Driver error `CASS_ERROR_LIB_INVALID_CUSTOM_TYPE`: "Invalid custom type".
        public static func invalidCustomType(_ description: String) -> Error {
            .init(code: .invalidCustomType(description))
        }

        /// Driver error `CASS_ERROR_LIB_INVALID_DATA`: "Invalid data".
        public static func invalidData(_ description: String) -> Error {
            .init(code: .invalidData(description))
        }

        /// Driver error `CASS_ERROR_LIB_NOT_ENOUGH_DATA`: "Not enough data".
        public static func notEnoughData(_ description: String) -> Error {
            .init(code: .notEnoughData(description))
        }

        /// Driver error `CASS_ERROR_LIB_INVALID_STATE`: "Invalid state".
        public static func invalidState(_ description: String) -> Error {
            .init(code: .invalidState(description))
        }

        /// Driver error `CASS_ERROR_LIB_NO_CUSTOM_PAYLOAD`: "No custom payload".
        public static func noCustomPayload(_ description: String) -> Error {
            .init(code: .noCustomPayload(description))
        }

        // server errors
        /// Driver error `CASS_ERROR_SERVER_SERVER_ERROR`: "Server error".
        public static func serverError(_ description: String) -> Error {
            .init(code: .serverError(description))
        }

        /// Driver error `CASS_ERROR_SERVER_PROTOCOL_ERROR`: "Protocol error".
        public static func protocolError(_ description: String) -> Error {
            .init(code: .protocolError(description))
        }

        /// Driver error `CASS_ERROR_SERVER_BAD_CREDENTIALS`: "Bad credentials".
        public static func badCredentials(_ description: String) -> Error {
            .init(code: .badCredentials(description))
        }

        /// Driver error `CASS_ERROR_SERVER_UNAVAILABLE`: "Unavailable".
        public static func serverUnavailable(_ description: String) -> Error {
            .init(code: .serverUnavailable(description))
        }

        /// Driver error `CASS_ERROR_SERVER_OVERLOADED`: "Overloaded".
        public static func serverOverloaded(_ description: String) -> Error {
            .init(code: .serverOverloaded(description))
        }

        /// Driver error `CASS_ERROR_SERVER_IS_BOOTSTRAPPING`: "Is bootstrapping".
        public static func serverBootstrapping(_ description: String) -> Error {
            .init(code: .serverBootstrapping(description))
        }

        /// Driver error `CASS_ERROR_SERVER_TRUNCATE_ERROR`: "Truncate error".
        public static func truncateError(_ description: String) -> Error {
            .init(code: .truncateError(description))
        }

        /// Driver error `CASS_ERROR_SERVER_WRITE_TIMEOUT`: "Write timeout".
        public static func writeTimeout(_ description: String) -> Error {
            .init(code: .writeTimeout(description))
        }

        /// Driver error `CASS_ERROR_SERVER_READ_TIMEOUT`: "Read timeout".
        public static func readTimeout(_ description: String) -> Error {
            .init(code: .readTimeout(description))
        }

        /// Driver error `CASS_ERROR_SERVER_READ_FAILURE`: "Read failure".
        public static func readFailure(_ description: String) -> Error {
            .init(code: .readFailure(description))
        }

        /// Driver error `CASS_ERROR_SERVER_FUNCTION_FAILURE`: "Function failure".
        public static func functionFailure(_ description: String) -> Error {
            .init(code: .functionFailure(description))
        }

        /// Driver error `CASS_ERROR_SERVER_WRITE_FAILURE`: "Write failure".
        public static func writeFailure(_ description: String) -> Error {
            .init(code: .writeFailure(description))
        }

        /// Driver error `CASS_ERROR_SERVER_SYNTAX_ERROR`: "Syntax error".
        public static func syntaxError(_ description: String) -> Error {
            .init(code: .syntaxError(description))
        }

        /// Driver error `CASS_ERROR_SERVER_UNAUTHORIZED`: "Unauthorized".
        public static func unauthorized(_ description: String) -> Error {
            .init(code: .unauthorized(description))
        }

        /// Driver error `CASS_ERROR_SERVER_INVALID_QUERY`: "Invalid query".
        public static func invalidQuery(_ description: String) -> Error {
            .init(code: .invalidQuery(description))
        }

        /// Driver error `CASS_ERROR_SERVER_CONFIG_ERROR`: "Configuration error".
        public static func serverConfigError(_ description: String) -> Error {
            .init(code: .serverConfigError(description))
        }

        /// Driver error `CASS_ERROR_SERVER_ALREADY_EXISTS`: "Already exists".
        public static func alreadyExists(_ description: String) -> Error {
            .init(code: .alreadyExists(description))
        }

        /// Driver error `CASS_ERROR_SERVER_UNPREPARED`: "Unprepared".
        public static func unprepared(_ description: String) -> Error {
            .init(code: .unprepared(description))
        }

        // tls errors
        /// Driver error `CASS_ERROR_SSL_INVALID_CERT`: "Unable to load certificate".
        public static func tlsInvalidCert(_ description: String) -> Error {
            .init(code: .tlsInvalidCert(description))
        }

        /// Driver error `CASS_ERROR_SSL_INVALID_PRIVATE_KEY`: "Unable to load private key".
        public static func tlsInvalidPrivateKey(_ description: String) -> Error {
            .init(code: .tlsInvalidPrivateKey(description))
        }

        /// Driver error `CASS_ERROR_SSL_NO_PEER_CERT`: "No peer certificate".
        public static func tlsNoPeerCert(_ description: String) -> Error {
            .init(code: .tlsNoPeerCert(description))
        }

        /// Driver error `CASS_ERROR_SSL_INVALID_PEER_CERT`: "Invalid peer certificate".
        public static func tlsInvalidPeerCert(_ description: String) -> Error {
            .init(code: .tlsInvalidPeerCert(description))
        }

        /// Driver error `CASS_ERROR_SSL_IDENTITY_MISMATCH`: "Certificate does not match host or IP address".
        public static func tlsIdentityMismatch(_ description: String) -> Error {
            .init(code: .tlsIdentityMismatch(description))
        }

        /// Driver error `CASS_ERROR_SSL_PROTOCOL_ERROR`: "Protocol error".
        public static func tlsProtocolError(_ description: String) -> Error {
            .init(code: .tlsProtocolError(description))
        }

        /// Driver error `CASS_ERROR_SSL_CLOSED`: "Connection closed".
        public static func tlsClosed(_ description: String) -> Error {
            .init(code: .tlsClosed(description))
        }

        @available(*, unavailable, renamed: "tlsInvalidCert")
        public static func sslInvalidCert(_ description: String) -> Error {
            fatalError("unavailable")
        }

        @available(*, unavailable, renamed: "tlsInvalidPrivateKey")
        public static func sslInvalidPrivateKey(_ description: String) -> Error {
            fatalError("unavailable")
        }

        @available(*, unavailable, renamed: "tlsNoPeerCert")
        public static func sslNoPeerCert(_ description: String) -> Error {
            fatalError("unavailable")
        }

        @available(*, unavailable, renamed: "tlsInvalidPeerCert")
        public static func sslInvalidPeerCert(_ description: String) -> Error {
            fatalError("unavailable")
        }

        @available(*, unavailable, renamed: "tlsIdentityMismatch")
        public static func sslIdentityMismatch(_ description: String) -> Error {
            fatalError("unavailable")
        }

        @available(*, unavailable, renamed: "tlsProtocolError")
        public static func sslProtocolError(_ description: String) -> Error {
            fatalError("unavailable")
        }

        @available(*, unavailable, renamed: "tlsClosed")
        public static func sslClosed(_ description: String) -> Error {
            fatalError("unavailable")
        }

        // encryption errors
        /// Encrypting a value failed.
        public static func encryptionError(_ description: String) -> Error {
            .init(code: .encryptionError(description))
        }

        /// Decrypting a value failed, or the decrypted bytes do not have the size or encoding the read expects.
        public static func decryptionError(_ description: String) -> Error {
            .init(code: .decryptionError(description))
        }

        /// The encryption setup is invalid, for example a malformed key, an invalid
        /// ``CassandraClient/EncryptionSchema``, or a value with no encryption context.
        public static func encryptionConfigError(_ description: String) -> Error {
            .init(code: .encryptionConfigError(description))
        }

        /// A key name is not in the ``CassandraClient/Encryptor`` key map.
        public static func keyNotFound(_ description: String) -> Error {
            .init(code: .keyNotFound(description))
        }

        /// A driver error with no dedicated factory, holding the raw `CassError` `code` and its message.
        /// ``description`` shows `unknown` when the message is `nil`.
        public static func other(code: UInt32, description: String?) -> Error {
            .init(code: .other(code: code, description: description))
        }
    }
}

extension CassandraClient.Error: LocalizedError {
    /// Backs `localizedDescription`, which otherwise reports a generic Foundation message.
    public var errorDescription: String? { self.description }
}

extension CassandraClient.Error {
    /// The coordinator rejected the request before execution began, so the statement had no
    /// effect and is always safe to retry on another coordinator — even when the statement is
    /// not idempotent.
    ///
    /// This is true for a bootstrapping node (which never processes the request), for
    /// `UNAVAILABLE` (the coordinator found too few replicas before contacting any of them), and
    /// for the `OVERLOADED` response a node sends while shutting down (server message
    /// "Server is shutting down"). A genuinely overloaded server is not covered here, since the
    /// request may have been applied before the overload response.
    public var wasRequestUnexecuted: Bool {
        switch self.code {
        case .serverBootstrapping, .serverUnavailable:
            return true
        case .serverOverloaded(let message):
            return message.contains(Self.serverShuttingDownMessage)
        default:
            return false
        }
    }

    private static let serverShuttingDownMessage = "Server is shutting down"
}

extension CassandraClient {
    /// An invalid ``CassandraClient/Configuration`` value, such as an empty contact point list or an
    /// out-of-range port.
    public struct ConfigurationError: Swift.Error, CustomStringConvertible {
        /// What is wrong with the configuration.
        public let message: String

        public var description: String {
            "Configuration error: \(self.message)"
        }
    }
}

extension CassandraClient.ConfigurationError: LocalizedError {
    /// Backs `localizedDescription`, which otherwise reports a generic Foundation message.
    public var errorDescription: String? { self.description }
}

extension CassandraClient {
    /// Coarse failure category for a ``CassandraClient/Error``. Consumed by the log level and (later) a
    /// metric tag, so the two can never disagree about a failure's kind.
    internal enum ErrorCategory: String {
        /// Routine / retryable (timeouts, overloaded, bootstrapping). Logged at `.debug`.
        case transient
        /// Exhausted availability — can't reach the cluster. Logged at `.warning`.
        case unavailable
        /// Programming / bad-input error (syntax, bad params, encryption config). Logged at `.warning`.
        case callerFault
        /// Server / unexpected (the default bucket). Logged at `.warning`.
        case server
        /// Wrapper invariant ("shouldn't happen"). Logged at `.error`. Raw value is `"internal"`.
        case wrapperInternal = "internal"
    }
}
