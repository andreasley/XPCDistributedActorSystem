import Foundation

/// An error thrown by a distributed actor on the other side of the connection.
///
/// If the original error type is `Codable` and known to the caller (i.e. the distributed function
/// declares a typed `throws`), the original error is reconstructed and thrown instead of this wrapper.
public struct RemoteError: Error, Codable, Sendable, LocalizedError
{
    /// The mangled name of the original error type (if available).
    public let typeName: String?
    
    /// `String(describing:)` of the original error.
    public let description: String
    
    /// The JSON-encoded original error, if it was `Encodable`.
    public let encoded: Data?
    
    public var errorDescription: String? {
        "Remote: \(description)"
    }
    
    init(_ error: any Error)
    {
        self.typeName = _mangledTypeName(type(of: error))
        self.description = String(describing: error)
        
        if let encodable = error as? any Encodable {
            self.encoded = try? JSONEncoder().encode(encodable)
        } else {
            self.encoded = nil
        }
    }
    
    /// Attempts to reconstruct the original error as `type`. Returns `nil` if the type doesn't match or can't be decoded.
    public func reconstructed<Err: Error>(as type: Err.Type) -> Err?
    {
        guard typeName == _mangledTypeName(type) else { return nil }
        return reconstructed() as? Err
    }
    
    /// Attempts to reconstruct the original error from the type name sent by the remote side.
    /// Works for any `Codable` error type that exists in this process. Returns `nil` otherwise.
    ///
    /// The distributed thunks currently pass `any Error` to `remoteCall` even for functions with typed throws,
    /// so the type name from the wire is the only way to find out what to decode.
    public func reconstructed() -> (any Error)?
    {
        guard
            let encoded,
            let typeName,
            let type = _typeByName(typeName) as? any (Decodable & Error).Type,
            let decoded = try? JSONDecoder().decode(type, from: encoded)
        else {
            return nil
        }
        return decoded
    }
}
